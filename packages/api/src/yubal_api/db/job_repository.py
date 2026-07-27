"""Database repository for persisted download jobs."""

from uuid import UUID

from sqlalchemy import Engine
from sqlmodel import Session, col, func, select

from yubal_api.db.job import JobFifoSequence, JobRecord
from yubal_api.domain.enums import JobStatus
from yubal_api.domain.job import Job

INTERRUPTED = {
    JobStatus.FETCHING_INFO,
    JobStatus.DOWNLOADING,
    JobStatus.IMPORTING,
}
TERMINAL = {
    JobStatus.COMPLETED,
    JobStatus.FAILED,
    JobStatus.CANCELLED,
}


class JobRepository:
    """Repository for durable FIFO job queue storage."""

    def __init__(self, engine: Engine) -> None:
        """Initialize the repository with a database engine."""
        self._engine = engine

    def create(self, job: Job) -> Job:
        """Persist a job at the end of the FIFO queue."""
        with Session(self._engine) as session, session.begin():
            allocation = JobFifoSequence()
            session.add(allocation)
            session.flush()
            if allocation.id is None:
                raise RuntimeError("FIFO sequence allocation failed")
            sequence = allocation.id
            session.add(JobRecord.from_domain(job, fifo_sequence=sequence))
        created = job.model_copy()
        object.__setattr__(created, "fifo_sequence", sequence)
        return created

    def get(self, job_id: str) -> Job | None:
        """Get a job by its identifier."""
        with Session(self._engine) as session:
            record = session.get(JobRecord, job_id)
            return record.to_domain() if record is not None else None

    def list_ordered(self) -> list[Job]:
        """List every job in FIFO order."""
        with Session(self._engine) as session:
            records = session.exec(
                select(JobRecord).order_by(col(JobRecord.fifo_sequence))
            ).all()
            return [record.to_domain() for record in records]

    def save(self, job: Job) -> Job:
        """Persist an updated job state."""
        with Session(self._engine) as session, session.begin():
            record = session.get(JobRecord, job.id)
            if record is None:
                raise KeyError(job.id)
            record.update_from_domain(job)
        return job

    def delete(self, job_id: str) -> bool:
        """Delete a job, returning whether it existed."""
        with Session(self._engine) as session, session.begin():
            record = session.get(JobRecord, job_id)
            if record is None:
                return False
            session.delete(record)
        return True

    def recover_interrupted(self) -> list[Job]:
        """Return interrupted jobs to pending state after a process restart."""
        with Session(self._engine) as session, session.begin():
            records = session.exec(
                select(JobRecord).order_by(col(JobRecord.fifo_sequence))
            ).all()
            for record in records:
                if JobStatus(record.status) in INTERRUPTED:
                    record.status = JobStatus.PENDING.value
                    record.progress = 0.0
                    record.completed_at = None
        return self.list_ordered()

    def find_nonterminal_subscription(self, subscription_id: UUID) -> Job | None:
        """Find the oldest nonterminal job for a subscription."""
        terminal_statuses = [status.value for status in TERMINAL]
        with Session(self._engine) as session:
            record = session.exec(
                select(JobRecord)
                .where(JobRecord.subscription_id == subscription_id)
                .where(col(JobRecord.status).not_in(terminal_statuses))
                .order_by(col(JobRecord.fifo_sequence))
            ).first()
            return record.to_domain() if record is not None else None

    def prune_oldest_terminal(self, target_count: int) -> int:
        """Prune oldest terminal jobs until no more than target_count remain."""
        if target_count < 0:
            raise ValueError("target_count must be non-negative")

        terminal_statuses = [status.value for status in TERMINAL]
        with Session(self._engine) as session, session.begin():
            total = session.exec(select(func.count()).select_from(JobRecord)).one()
            to_prune = max(total - target_count, 0)
            records = session.exec(
                select(JobRecord)
                .where(col(JobRecord.status).in_(terminal_statuses))
                .order_by(col(JobRecord.fifo_sequence))
                .limit(to_prune)
            ).all()
            for record in records:
                session.delete(record)
            return len(records)

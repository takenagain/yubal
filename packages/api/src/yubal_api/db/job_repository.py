"""Database repository for persisted download jobs."""

from uuid import UUID

from sqlalchemy import Engine
from sqlmodel import Session, col, func, select

from yubal_api.db.job import JobFifoSequence, JobRecord
from yubal_api.domain.enums import JobMode, JobStatus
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

    def create_or_reuse(
        self,
        job: Job,
        *,
        max_jobs: int,
        protected_job_id: str | None,
    ) -> tuple[Job, bool, list[str]] | None:
        """Atomically deduplicate, prune capacity, and append a queue job.

        ``protected_job_id`` is the worker still completing cleanup.  A terminal
        status alone is not enough to make that job safe to prune because its
        executor may still own files and the serial worker slot.
        """
        terminal_statuses = [status.value for status in TERMINAL]
        with Session(self._engine) as session, session.begin():
            if job.track_video_id is not None:
                track_records = session.exec(
                    select(JobRecord)
                    .where(JobRecord.track_video_id == job.track_video_id)
                    .where(col(JobRecord.status).not_in(terminal_statuses))
                    .order_by(col(JobRecord.fifo_sequence))
                ).all()
                if job.replace_existing:
                    replacement = next(
                        (record for record in track_records if record.replace_existing),
                        None,
                    )
                    if replacement is not None:
                        return replacement.to_domain(), False, []

                    promotable = next(
                        (
                            record
                            for record in track_records
                            if record.status == JobStatus.PENDING.value
                            and record.id != protected_job_id
                        ),
                        None,
                    )
                    if promotable is not None:
                        promotable.replace_existing = True
                        return promotable.to_domain(), False, []
                elif track_records:
                    return track_records[0].to_domain(), False, []

            elif job.subscription_id is not None:
                existing_records = session.exec(
                    select(JobRecord)
                    .where(JobRecord.subscription_id == job.subscription_id)
                    .where(col(JobRecord.track_video_id).is_(None))
                    .where(col(JobRecord.status).not_in(terminal_statuses))
                    .order_by(col(JobRecord.fifo_sequence))
                ).all()
                downloads = [
                    record
                    for record in existing_records
                    if JobMode(record.mode) is JobMode.DOWNLOAD
                ]
                catalogs = [
                    record
                    for record in existing_records
                    if JobMode(record.mode) is JobMode.CATALOG
                ]

                if job.mode is JobMode.CATALOG:
                    existing = next(iter(downloads or catalogs), None)
                    if existing is not None:
                        return existing.to_domain(), False, []
                else:
                    satisfying_download = next(
                        (
                            record
                            for record in downloads
                            if not job.no_cache or record.no_cache
                        ),
                        None,
                    )
                    if satisfying_download is not None:
                        return satisfying_download.to_domain(), False, []

                    promotable_download = next(
                        (
                            record
                            for record in downloads
                            if record.status == JobStatus.PENDING.value
                            and record.id != protected_job_id
                        ),
                        None,
                    )
                    if promotable_download is not None:
                        promotable_download.no_cache = True
                        return promotable_download.to_domain(), False, []

                    promotable_catalog = next(
                        (
                            record
                            for record in catalogs
                            if record.status == JobStatus.PENDING.value
                            and record.id != protected_job_id
                        ),
                        None,
                    )
                    if promotable_catalog is not None:
                        promotable_catalog.mode = JobMode.DOWNLOAD.value
                        promotable_catalog.no_cache = (
                            promotable_catalog.no_cache or job.no_cache
                        )
                        return promotable_catalog.to_domain(), False, []

            total = session.exec(select(func.count()).select_from(JobRecord)).one()
            pruned_job_ids: list[str] = []
            if total >= max_jobs:
                required_prunes = total - max_jobs + 1
                oldest_terminal = select(JobRecord).where(
                    col(JobRecord.status).in_(terminal_statuses)
                )
                if protected_job_id is not None:
                    oldest_terminal = oldest_terminal.where(
                        JobRecord.id != protected_job_id
                    )
                oldest_terminal = oldest_terminal.order_by(col(JobRecord.fifo_sequence))
                records = session.exec(oldest_terminal.limit(required_prunes)).all()
                if len(records) != required_prunes:
                    return None
                pruned_job_ids = [record.id for record in records]
                for record in records:
                    session.delete(record)

            allocation = JobFifoSequence()
            session.add(allocation)
            session.flush()
            if allocation.id is None:
                raise RuntimeError("FIFO sequence allocation failed")
            sequence = allocation.id
            session.add(JobRecord.from_domain(job, fifo_sequence=sequence))

        created = job.model_copy()
        object.__setattr__(created, "fifo_sequence", sequence)
        return created, True, pruned_job_ids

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

    def delete_finished(self, *, protected_job_id: str | None = None) -> list[str]:
        """Delete terminal jobs except an optionally active cleanup job."""
        terminal_statuses = [status.value for status in TERMINAL]
        with Session(self._engine) as session, session.begin():
            statement = select(JobRecord).where(
                col(JobRecord.status).in_(terminal_statuses)
            )
            if protected_job_id is not None:
                statement = statement.where(JobRecord.id != protected_job_id)
            records = session.exec(
                statement.order_by(col(JobRecord.fifo_sequence))
            ).all()
            ids = [record.id for record in records]
            for record in records:
                session.delete(record)
        return ids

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
                .where(col(JobRecord.track_video_id).is_(None))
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

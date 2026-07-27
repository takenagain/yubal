"""Persist durable job execution mode.

Revision ID: f4a8b1c9d2e3
Revises: e7b14a90d2ce
Create Date: 2026-07-27 00:00:00.000000

"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

# revision identifiers, used by Alembic.
revision: str = "f4a8b1c9d2e3"
down_revision: str | Sequence[str] | None = "e7b14a90d2ce"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    """Default all existing and direct rows to normal download execution."""
    op.add_column(
        "jobs",
        sa.Column(
            "mode",
            sa.String(),
            nullable=False,
            server_default="download",
        ),
    )


def downgrade() -> None:
    """Remove the execution-mode column when returning to the catalog head."""
    op.drop_column("jobs", "mode")

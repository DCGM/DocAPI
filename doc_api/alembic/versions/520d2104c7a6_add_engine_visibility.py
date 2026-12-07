"""Add public visibility to engines.

Revision ID: 520d2104c7a6
Revises: f73a9c20b514
"""
from alembic import op
import sqlalchemy as sa

revision = "520d2104c7a6"
down_revision = "f73a9c20b514"
branch_labels = None
depends_on = None


def upgrade():
    op.add_column("engines", sa.Column("public", sa.Boolean(), server_default=sa.true(), nullable=False))
    op.alter_column("engines", "public", server_default=None)


def downgrade():
    op.drop_column("engines", "public")

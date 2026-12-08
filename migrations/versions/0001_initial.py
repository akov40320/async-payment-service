"""Initial payment, outbox and webhook delivery tables."""
from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects.postgresql import JSONB

revision = "0001_initial"
down_revision = None
branch_labels = None
depends_on = None


def upgrade():
    op.create_table(
        "payments",
        sa.Column("id", sa.Uuid(), primary_key=True),
        sa.Column("amount", sa.Numeric(18, 2), nullable=False),
        sa.Column("currency", sa.String(3), nullable=False),
        sa.Column("description", sa.String(500), nullable=False),
        sa.Column("metadata", JSONB(), nullable=False),
        sa.Column("status", sa.String(10), nullable=False, server_default="pending"),
        sa.Column("idempotency_key", sa.String(255), nullable=False),
        sa.Column("request_hash", sa.String(64), nullable=False),
        sa.Column("webhook_url", sa.String(2048), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()),
        sa.Column("processed_at", sa.DateTime(timezone=True)),
        sa.Column("processing_attempts", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("processing_token", sa.Uuid()),
        sa.Column("processing_until", sa.DateTime(timezone=True)),
        sa.CheckConstraint("amount > 0", name="ck_payment_amount"),
        sa.CheckConstraint("currency IN ('RUB', 'USD', 'EUR')", name="ck_payment_currency"),
        sa.CheckConstraint("status IN ('pending', 'succeeded', 'failed')", name="ck_payment_status"),
        sa.UniqueConstraint("idempotency_key", name="uq_payment_idempotency"),
        sa.CheckConstraint("processing_attempts BETWEEN 0 AND 3", name="ck_payment_attempts"),
        sa.CheckConstraint("(processing_token IS NULL) = (processing_until IS NULL)", name="ck_payment_lease"),
        sa.CheckConstraint("(status = 'pending') = (processed_at IS NULL)", name="ck_payment_processed"),
    )
    op.create_index("ix_payment_expired", "payments", ["processing_until", "id"],
                    postgresql_where=sa.text("status = 'pending' AND processing_until IS NOT NULL"))
    op.create_table(
        "outbox",
        sa.Column("id", sa.Uuid(), primary_key=True),
        sa.Column("payment_id", sa.Uuid(), sa.ForeignKey("payments.id", ondelete="CASCADE"), nullable=False),
        sa.Column("queue", sa.String(32), nullable=False),
        sa.Column("payload", JSONB(), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()),
        sa.Column("available_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()),
        sa.Column("published_at", sa.DateTime(timezone=True)),
        sa.Column("lease_token", sa.Uuid()),
        sa.Column("lease_until", sa.DateTime(timezone=True)),
        sa.Column("attempts", sa.Integer(), nullable=False, server_default="0"),
        sa.UniqueConstraint("payment_id", "queue", name="uq_outbox_payment_queue"),
    )
    op.create_index("ix_outbox_due", "outbox", ["available_at", "id"],
                    postgresql_where=sa.text("published_at IS NULL"))
    op.create_table(
        "webhook_deliveries",
        sa.Column("id", sa.Uuid(), primary_key=True),
        sa.Column("payment_id", sa.Uuid(), sa.ForeignKey("payments.id", ondelete="CASCADE"), nullable=False),
        sa.Column("url", sa.String(2048), nullable=False),
        sa.Column("payload", JSONB(), nullable=False),
        sa.Column("available_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()),
        sa.Column("delivered_at", sa.DateTime(timezone=True)),
        sa.Column("dead_at", sa.DateTime(timezone=True)),
        sa.Column("lease_token", sa.Uuid()),
        sa.Column("lease_until", sa.DateTime(timezone=True)),
        sa.Column("attempts", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("last_error", sa.Text()),
        sa.UniqueConstraint("payment_id", name="uq_webhook_payment"),
        sa.CheckConstraint("attempts BETWEEN 0 AND 3", name="ck_webhook_attempts"),
        sa.CheckConstraint("delivered_at IS NULL OR dead_at IS NULL", name="ck_webhook_terminal"),
        sa.CheckConstraint("(lease_token IS NULL) = (lease_until IS NULL)", name="ck_webhook_lease"),
    )
    op.create_index("ix_webhook_expired", "webhook_deliveries", ["lease_until", "id"],
                    postgresql_where=sa.text("delivered_at IS NULL AND dead_at IS NULL AND attempts = 3"))
    op.create_index("ix_webhook_due", "webhook_deliveries", ["available_at", "id"],
                    postgresql_where=sa.text("delivered_at IS NULL AND dead_at IS NULL"))


def downgrade():
    op.drop_table("webhook_deliveries")
    op.drop_table("outbox")
    op.drop_table("payments")

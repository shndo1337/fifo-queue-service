CREATE TABLE grants (
	token      UUID PRIMARY KEY DEFAULT gen_random_uuid(),
	ticket_id  BIGINT      NOT NULL REFERENCES queue_tickets (id) ON DELETE CASCADE,
	slot_id    BIGINT      NOT NULL REFERENCES product_slots (id) ON DELETE CASCADE,
	user_id    TEXT        NOT NULL,
	product_id TEXT        NOT NULL REFERENCES products (id) ON DELETE CASCADE,
	status     TEXT        NOT NULL DEFAULT 'active' CHECK (
		status IN ('active', 'consumed', 'expired', 'released')
	),
	expires_at TIMESTAMPTZ NOT NULL,
	created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE UNIQUE INDEX grants_one_active_per_slot_idx ON grants (slot_id) WHERE status = 'active';

CREATE INDEX grants_active_expiry_idx ON grants (expires_at) WHERE status = 'active';

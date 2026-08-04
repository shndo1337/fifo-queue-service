CREATE TABLE product_slots (
	id         BIGSERIAL PRIMARY KEY,
	product_id TEXT NOT NULL REFERENCES products (id) ON DELETE CASCADE,
	status     TEXT NOT NULL DEFAULT 'free' CHECK (status IN ('free', 'held', 'sold'))
);

CREATE INDEX product_slots_free_idx ON product_slots (product_id) WHERE status = 'free';

CREATE TABLE queue_tickets (
	id         BIGSERIAL PRIMARY KEY,
	product_id TEXT        NOT NULL REFERENCES products (id) ON DELETE CASCADE,
	user_id    TEXT        NOT NULL,
	status     TEXT        NOT NULL DEFAULT 'waiting' CHECK (
		status IN ('waiting', 'granted', 'consumed', 'expired', 'released', 'sold_out')
	),
	created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
	updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE UNIQUE INDEX queue_tickets_one_active_idx
	ON queue_tickets (user_id, product_id)
	WHERE status IN ('waiting', 'granted');

CREATE INDEX queue_tickets_fifo_idx
	ON queue_tickets (product_id, created_at, id)
	WHERE status = 'waiting';

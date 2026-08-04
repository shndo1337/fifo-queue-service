CREATE TABLE orders (
	id          UUID PRIMARY KEY DEFAULT gen_random_uuid(),
	grant_token UUID        NOT NULL REFERENCES grants (token),
	user_id     TEXT        NOT NULL,
	product_id  TEXT        NOT NULL REFERENCES products (id),
	status      TEXT        NOT NULL DEFAULT 'created' CHECK (status IN ('created')),
	created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE UNIQUE INDEX orders_one_per_grant_idx ON orders (grant_token);

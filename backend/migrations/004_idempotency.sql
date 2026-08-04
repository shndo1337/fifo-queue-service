CREATE TABLE idempotency_keys (
	key         UUID PRIMARY KEY,
	user_id     TEXT        NOT NULL,
	endpoint    TEXT        NOT NULL,
	status_code INTEGER,
	response    JSONB,
	created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE UNIQUE INDEX idempotency_keys_scope_idx ON idempotency_keys (key, user_id, endpoint);

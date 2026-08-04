CREATE TABLE products (
	id               TEXT PRIMARY KEY,
	title            TEXT        NOT NULL,
	price            INTEGER     NOT NULL CHECK (price >= 0),
	seller           TEXT        NOT NULL DEFAULT '',
	image_url        TEXT        NOT NULL DEFAULT '',
	description      TEXT        NOT NULL DEFAULT '',
	is_queue_enabled BOOLEAN     NOT NULL DEFAULT TRUE,
	created_at       TIMESTAMPTZ NOT NULL DEFAULT now()
);

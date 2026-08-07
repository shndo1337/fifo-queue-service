CREATE INDEX queue_tickets_history_idx
	ON queue_tickets (user_id, product_id, updated_at DESC, id DESC)
	WHERE status NOT IN ('waiting', 'granted');

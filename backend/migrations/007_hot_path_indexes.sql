CREATE INDEX grants_ticket_active_idx ON grants (ticket_id) WHERE status = 'active';

CREATE INDEX product_slots_product_status_idx ON product_slots (product_id, status);

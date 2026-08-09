package queue

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

const (
	grantActive   = "active"
	grantConsumed = "consumed"
	grantExpired  = "expired"
	grantReleased = "released"
)

type querier interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

type ticketRow struct {
	ID     int64
	Status State

	CreatedAt time.Time
}

type grantRow struct {
	Token     uuid.UUID
	TicketID  int64
	SlotID    int64
	UserID    string
	ProductID string
	Status    string
	ExpiresAt time.Time
}

type releasedGrant struct {
	SlotID    int64
	TicketID  int64
	ProductID string
}

type slotCounts struct {
	Free int
	Held int
	Sold int
}

func (c slotCounts) Sellable() bool { return c.Free > 0 || c.Held > 0 }

func (c slotCounts) Total() int { return c.Free + c.Held + c.Sold }

func productQueueEnabled(ctx context.Context, q querier, productID string) (bool, error) {
	var enabled bool
	err := q.QueryRow(ctx, `SELECT is_queue_enabled FROM products WHERE id = $1`, productID).Scan(&enabled)
	return enabled, err
}

func insertTicket(ctx context.Context, q querier, productID, userID string) (int64, error) {
	var id int64
	err := q.QueryRow(ctx, `
		INSERT INTO queue_tickets (product_id, user_id)
		VALUES ($1, $2)
		ON CONFLICT DO NOTHING
		RETURNING id`, productID, userID).Scan(&id)
	return id, err
}

func activeTicket(ctx context.Context, q querier, userID, productID string) (ticketRow, error) {
	var t ticketRow
	err := q.QueryRow(ctx, `
		SELECT id, status, created_at FROM queue_tickets
		WHERE user_id = $1 AND product_id = $2 AND status IN ('waiting', 'granted')`,
		userID, productID).Scan(&t.ID, &t.Status, &t.CreatedAt)
	return t, err
}

func lastFinishedTicket(ctx context.Context, q querier, userID, productID string) (ticketRow, error) {
	var t ticketRow
	err := q.QueryRow(ctx, `
		SELECT id, status, created_at FROM queue_tickets
		WHERE user_id = $1 AND product_id = $2 AND status NOT IN ('waiting', 'granted')
		ORDER BY updated_at DESC, id DESC
		LIMIT 1`, userID, productID).Scan(&t.ID, &t.Status, &t.CreatedAt)
	return t, err
}

func claimFreeSlot(ctx context.Context, q querier, productID string) (int64, error) {
	var id int64
	err := q.QueryRow(ctx, `
		UPDATE product_slots SET status = 'held'
		WHERE id = (
			SELECT id FROM product_slots
			WHERE product_id = $1 AND status = 'free'
			ORDER BY id
			LIMIT 1
			FOR UPDATE SKIP LOCKED
		)
		RETURNING id`, productID).Scan(&id)
	return id, err
}

func headWaitingTicket(ctx context.Context, q querier, productID string) (int64, string, error) {
	var (
		id     int64
		userID string
	)
	err := q.QueryRow(ctx, `
		SELECT id, user_id FROM queue_tickets
		WHERE product_id = $1 AND status = 'waiting'
		ORDER BY created_at, id
		LIMIT 1
		FOR UPDATE SKIP LOCKED`, productID).Scan(&id, &userID)
	return id, userID, err
}

func createGrant(
	ctx context.Context, q querier,
	ticketID, slotID int64, userID, productID string, ttl time.Duration,
) (grantRow, error) {
	var g grantRow
	err := q.QueryRow(ctx, `
		INSERT INTO grants (ticket_id, slot_id, user_id, product_id, expires_at)
		VALUES ($1, $2, $3, $4, now() + make_interval(secs => $5::double precision))
		RETURNING token, ticket_id, slot_id, user_id, product_id, status, expires_at`,
		ticketID, slotID, userID, productID, ttl.Seconds(),
	).Scan(&g.Token, &g.TicketID, &g.SlotID, &g.UserID, &g.ProductID, &g.Status, &g.ExpiresAt)
	return g, err
}

func setTicketStatus(ctx context.Context, q querier, ticketID int64, status State) error {
	_, err := q.Exec(ctx, `
		UPDATE queue_tickets SET status = $2, updated_at = now()
		WHERE id = $1 AND status IN ('waiting', 'granted')`,
		ticketID, string(status))
	return err
}

func setSlotStatus(ctx context.Context, q querier, slotID int64, status string) error {
	tag, err := q.Exec(ctx, `UPDATE product_slots SET status = $2 WHERE id = $1`, slotID, status)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("экземпляр %d не найден", slotID)
	}
	return nil
}

func activeGrantByTicket(ctx context.Context, q querier, ticketID int64) (grantRow, error) {
	var g grantRow
	err := q.QueryRow(ctx, `
		SELECT token, ticket_id, slot_id, user_id, product_id, status, expires_at
		FROM grants WHERE ticket_id = $1 AND status = 'active'`, ticketID,
	).Scan(&g.Token, &g.TicketID, &g.SlotID, &g.UserID, &g.ProductID, &g.Status, &g.ExpiresAt)
	return g, err
}

func grantByToken(ctx context.Context, q querier, token uuid.UUID) (grantRow, error) {
	var g grantRow
	err := q.QueryRow(ctx, `
		SELECT token, ticket_id, slot_id, user_id, product_id, status, expires_at
		FROM grants WHERE token = $1`, token,
	).Scan(&g.Token, &g.TicketID, &g.SlotID, &g.UserID, &g.ProductID, &g.Status, &g.ExpiresAt)
	return g, err
}

func consumeGrant(
	ctx context.Context, q querier, token uuid.UUID, userID, productID string,
) (slotID, ticketID int64, err error) {
	err = q.QueryRow(ctx, `
		UPDATE grants SET status = 'consumed'
		WHERE token = $1 AND user_id = $2 AND product_id = $3
		  AND status = 'active' AND expires_at > now()
		RETURNING slot_id, ticket_id`, token, userID, productID).Scan(&slotID, &ticketID)
	return slotID, ticketID, err
}

func releaseGrantByTicket(ctx context.Context, q querier, ticketID int64) (int64, error) {
	var slotID int64
	err := q.QueryRow(ctx, `
		UPDATE grants SET status = 'released'
		WHERE ticket_id = $1 AND status = 'active'
		RETURNING slot_id`, ticketID).Scan(&slotID)
	return slotID, err
}

func expireDueGrants(ctx context.Context, q querier, productID string) ([]releasedGrant, error) {
	rows, err := q.Query(ctx, `
		UPDATE grants SET status = 'expired'
		WHERE status = 'active' AND expires_at <= now()
		  AND ($1::text = '' OR product_id = $1::text)
		RETURNING slot_id, ticket_id, product_id`, productID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []releasedGrant
	for rows.Next() {
		var g releasedGrant
		if err := rows.Scan(&g.SlotID, &g.TicketID, &g.ProductID); err != nil {
			return nil, err
		}
		out = append(out, g)
	}
	return out, rows.Err()
}

func markSoldOutWaiters(ctx context.Context, q querier, productID string) error {
	_, err := q.Exec(ctx, `
		UPDATE queue_tickets SET status = 'sold_out', updated_at = now()
		WHERE product_id = $1 AND status = 'waiting'
		  AND NOT EXISTS (
			SELECT 1 FROM product_slots
			WHERE product_id = $1 AND status IN ('free', 'held')
		  )`, productID)
	return err
}

func ticketPosition(ctx context.Context, q querier, productID string, t ticketRow) (int, error) {
	var pos int
	err := q.QueryRow(ctx, `
		SELECT count(*) + 1 FROM queue_tickets
		WHERE product_id = $1 AND status = 'waiting'
		  AND (created_at, id) < ($2, $3)`,
		productID, t.CreatedAt, t.ID).Scan(&pos)
	return pos, err
}

func queueLength(ctx context.Context, q querier, productID string) (int, error) {
	var n int
	err := q.QueryRow(ctx, `
		SELECT count(*) FROM queue_tickets
		WHERE product_id = $1 AND status = 'waiting'`, productID).Scan(&n)
	return n, err
}

func countSlots(ctx context.Context, q querier, productID string) (slotCounts, error) {
	var c slotCounts
	err := q.QueryRow(ctx, `
		SELECT
			count(*) FILTER (WHERE status = 'free') AS free,
			count(*) FILTER (WHERE status = 'held') AS held,
			count(*) FILTER (WHERE status = 'sold') AS sold
		FROM product_slots WHERE product_id = $1`, productID).Scan(&c.Free, &c.Held, &c.Sold)
	return c, err
}

func needsMaintenance(ctx context.Context, q querier, productID string) (bool, error) {
	var need bool
	err := q.QueryRow(ctx, `
		SELECT
			EXISTS (
				SELECT 1 FROM grants
				WHERE product_id = $1 AND status = 'active' AND expires_at <= now()
			)
			OR (
				EXISTS (SELECT 1 FROM product_slots WHERE product_id = $1 AND status = 'free')
				AND EXISTS (SELECT 1 FROM queue_tickets WHERE product_id = $1 AND status = 'waiting')
			)
			OR (
				EXISTS (SELECT 1 FROM queue_tickets WHERE product_id = $1 AND status = 'waiting')
				AND NOT EXISTS (
					SELECT 1 FROM product_slots
					WHERE product_id = $1 AND status IN ('free', 'held')
				)
			)`, productID).Scan(&need)
	return need, err
}

func productsNeedingPromotion(ctx context.Context, q querier) ([]string, error) {
	rows, err := q.Query(ctx, `
		SELECT DISTINCT t.product_id FROM queue_tickets t
		WHERE t.status = 'waiting'
		  AND EXISTS (
			SELECT 1 FROM product_slots s
			WHERE s.product_id = t.product_id AND s.status = 'free'
		  )`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		out = append(out, id)
	}
	return out, rows.Err()
}

func createOrder(ctx context.Context, q querier, token uuid.UUID, userID, productID string) (string, error) {
	var id uuid.UUID
	err := q.QueryRow(ctx, `
		INSERT INTO orders (grant_token, user_id, product_id)
		VALUES ($1, $2, $3)
		RETURNING id`, token, userID, productID).Scan(&id)
	return id.String(), err
}

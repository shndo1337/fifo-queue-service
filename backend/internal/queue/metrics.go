package queue

import (
	"context"
	"fmt"
)

type Metrics struct {
	Waiting      int `json:"waiting"`
	ActiveGrants int `json:"active_grants"`

	GrantsIssued   int `json:"grants_issued"`
	GrantsConsumed int `json:"grants_consumed"`
	GrantsExpired  int `json:"grants_expired"`
	GrantsReleased int `json:"grants_released"`

	ConversionRate float64 `json:"conversion_rate"`

	ExpiredRate float64 `json:"expired_rate"`

	AbandonRate float64 `json:"abandon_rate"`

	WaitP50Seconds float64 `json:"wait_p50_seconds"`
	WaitP95Seconds float64 `json:"wait_p95_seconds"`

	Oversells int `json:"oversells"`
}

func (s *Service) Metrics(ctx context.Context) (Metrics, error) {
	var m Metrics

	if err := s.pool.QueryRow(ctx, `
		SELECT
			(SELECT count(*) FROM queue_tickets WHERE status = 'waiting'),
			(SELECT count(*) FROM grants WHERE status = 'active'),
			(SELECT count(*) FROM grants),
			(SELECT count(*) FROM grants WHERE status = 'consumed'),
			(SELECT count(*) FROM grants WHERE status = 'expired'),
			(SELECT count(*) FROM grants WHERE status = 'released')`,
	).Scan(&m.Waiting, &m.ActiveGrants, &m.GrantsIssued,
		&m.GrantsConsumed, &m.GrantsExpired, &m.GrantsReleased); err != nil {
		return Metrics{}, fmt.Errorf("count grants: %w", err)
	}

	if err := s.pool.QueryRow(ctx, `
		SELECT
			coalesce(percentile_cont(0.5) WITHIN GROUP (
				ORDER BY extract(epoch FROM updated_at - created_at)), 0),
			coalesce(percentile_cont(0.95) WITHIN GROUP (
				ORDER BY extract(epoch FROM updated_at - created_at)), 0)
		FROM queue_tickets
		WHERE status IN ('consumed', 'expired', 'released', 'sold_out')`,
	).Scan(&m.WaitP50Seconds, &m.WaitP95Seconds); err != nil {
		return Metrics{}, fmt.Errorf("wait percentiles: %w", err)
	}

	if err := s.pool.QueryRow(ctx, `
		SELECT count(*)
		FROM (
			SELECT product_id, count(*) AS orders_count
			FROM orders GROUP BY product_id
		) o
		JOIN (
			SELECT product_id, count(*) AS slots_count
			FROM product_slots GROUP BY product_id
		) s ON s.product_id = o.product_id
		WHERE o.orders_count > s.slots_count`,
	).Scan(&m.Oversells); err != nil {
		return Metrics{}, fmt.Errorf("check oversell: %w", err)
	}

	if m.GrantsIssued > 0 {
		issued := float64(m.GrantsIssued)
		m.ConversionRate = float64(m.GrantsConsumed) / issued
		m.ExpiredRate = float64(m.GrantsExpired) / issued
		m.AbandonRate = float64(m.GrantsReleased) / issued
	}
	return m, nil
}

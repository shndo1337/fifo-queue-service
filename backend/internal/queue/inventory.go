package queue

import (
	"context"
	"fmt"
)

func (s *Service) AvailableCounts(ctx context.Context, productIDs ...string) (map[string]int, error) {
	if productIDs == nil {
		productIDs = []string{}
	}

	rows, err := s.pool.Query(ctx, `
		SELECT product_id, count(*) FILTER (WHERE status = 'free')
		FROM product_slots
		WHERE cardinality($1::text[]) = 0 OR product_id = ANY($1::text[])
		GROUP BY product_id`, productIDs)
	if err != nil {
		return nil, fmt.Errorf("count available: %w", err)
	}
	defer rows.Close()

	out := make(map[string]int)
	for rows.Next() {
		var (
			id    string
			count int
		)
		if err := rows.Scan(&id, &count); err != nil {
			return nil, fmt.Errorf("scan available: %w", err)
		}
		out[id] = count
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read available: %w", err)
	}
	return out, nil
}

func (s *Service) Available(ctx context.Context, productID string) (int, error) {
	counts, err := s.AvailableCounts(ctx, productID)
	if err != nil {
		return 0, err
	}
	return counts[productID], nil
}

func (s *Service) AddSlots(ctx context.Context, productID string, count int) error {
	if count <= 0 {
		return fmt.Errorf("количество экземпляров должно быть положительным, получено %d", count)
	}
	_, err := s.pool.Exec(ctx, `
		INSERT INTO product_slots (product_id, status)
		SELECT $1, 'free' FROM generate_series(1, $2)`, productID, count)
	if err != nil {
		return fmt.Errorf("add slots: %w", err)
	}
	return nil
}

package queue

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

var (
	ErrNoActiveGrant  = errors.New("no active grant")
	ErrGrantExpired   = errors.New("grant expired")
	ErrGrantConsumed  = errors.New("grant already consumed")
	ErrGrantForbidden = errors.New("grant belongs to another user")
)

var (
	ErrProductNotFound = errors.New("product not found")
	ErrQueueDisabled   = errors.New("queue is disabled for this product")
)

const DefaultTTL = 2 * time.Minute

const etaSafetyFactor = 1.3

type Service struct {
	pool *pgxpool.Pool
	ttl  time.Duration
}

func NewService(pool *pgxpool.Pool, ttl time.Duration) *Service {
	if ttl <= 0 {
		ttl = DefaultTTL
	}
	return &Service{pool: pool, ttl: ttl}
}

func (s *Service) inTx(ctx context.Context, fn func(pgx.Tx) error) (err error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin tx: %w", err)
	}
	defer func() {
		if err == nil {
			return
		}
		if rbErr := tx.Rollback(ctx); rbErr != nil && !errors.Is(rbErr, pgx.ErrTxClosed) {
			err = errors.Join(err, fmt.Errorf("rollback: %w", rbErr))
		}
	}()

	if txErr := fn(tx); txErr != nil {
		return txErr
	}
	if txErr := tx.Commit(ctx); txErr != nil {
		return fmt.Errorf("commit tx: %w", txErr)
	}
	return nil
}

func (s *Service) Join(ctx context.Context, userID, productID string) (Status, error) {
	var st Status
	err := s.inTx(ctx, func(tx pgx.Tx) error {
		enabled, err := productQueueEnabled(ctx, tx, productID)
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return ErrProductNotFound
			}
			return fmt.Errorf("read product: %w", err)
		}
		if !enabled {
			return ErrQueueDisabled
		}

		if err := reclaimExpired(ctx, tx, productID); err != nil {
			return err
		}

		counts, err := countSlots(ctx, tx, productID)
		if err != nil {
			return fmt.Errorf("count slots: %w", err)
		}
		if counts.Sellable() {
			if _, err := insertTicket(ctx, tx, productID, userID); err != nil &&
				!errors.Is(err, pgx.ErrNoRows) {
				return fmt.Errorf("insert ticket: %w", err)
			}

			if err := promote(ctx, tx, productID, s.ttl); err != nil {
				return err
			}
		}

		st, err = s.buildStatus(ctx, tx, userID, productID)
		return err
	})
	return st, err
}

func (s *Service) Status(ctx context.Context, userID, productID string) (Status, error) {
	need, err := needsMaintenance(ctx, s.pool, productID)
	if err != nil {
		return Status{}, fmt.Errorf("check maintenance: %w", err)
	}
	if need {
		if err := s.inTx(ctx, func(tx pgx.Tx) error {
			return maintain(ctx, tx, productID, s.ttl)
		}); err != nil {
			return Status{}, err
		}
	}
	return s.buildStatus(ctx, s.pool, userID, productID)
}

func (s *Service) Leave(ctx context.Context, userID, productID string) (Status, error) {
	var st Status
	err := s.inTx(ctx, func(tx pgx.Tx) error {
		t, err := activeTicket(ctx, tx, userID, productID)
		switch {
		case err == nil:
			if t.Status == StateGranted {
				slotID, relErr := releaseGrantByTicket(ctx, tx, t.ID)
				switch {
				case relErr == nil:
					if err := setSlotStatus(ctx, tx, slotID, "free"); err != nil {
						return fmt.Errorf("free slot: %w", err)
					}
				case errors.Is(relErr, pgx.ErrNoRows):

				default:
					return fmt.Errorf("release grant: %w", relErr)
				}
			}
			if err := setTicketStatus(ctx, tx, t.ID, StateReleased); err != nil {
				return fmt.Errorf("release ticket: %w", err)
			}
		case errors.Is(err, pgx.ErrNoRows):

		default:
			return fmt.Errorf("read ticket: %w", err)
		}

		if err := maintain(ctx, tx, productID, s.ttl); err != nil {
			return err
		}
		st, err = s.buildStatus(ctx, tx, userID, productID)
		return err
	})
	return st, err
}

func (s *Service) ConsumeGrant(ctx context.Context, userID, productID, token string) (string, error) {
	tok, err := uuid.Parse(token)
	if err != nil {

		return "", ErrNoActiveGrant
	}

	var orderID string
	err = s.inTx(ctx, func(tx pgx.Tx) error {

		if err := maintain(ctx, tx, productID, s.ttl); err != nil {
			return err
		}

		slotID, ticketID, err := consumeGrant(ctx, tx, tok, userID, productID)
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return classifyGrantFailure(ctx, tx, tok, userID, productID)
			}
			return fmt.Errorf("consume grant: %w", err)
		}

		if err := setSlotStatus(ctx, tx, slotID, "sold"); err != nil {
			return fmt.Errorf("sell slot: %w", err)
		}
		if err := setTicketStatus(ctx, tx, ticketID, StateConsumed); err != nil {
			return fmt.Errorf("consume ticket: %w", err)
		}

		if err := markSoldOutWaiters(ctx, tx, productID); err != nil {
			return fmt.Errorf("mark sold out: %w", err)
		}

		orderID, err = createOrder(ctx, tx, tok, userID, productID)
		if err != nil {
			return fmt.Errorf("create order: %w", err)
		}
		return nil
	})
	return orderID, err
}

func (s *Service) ExpireAndPromote(ctx context.Context) (int, error) {
	var (
		n       int
		touched = make(map[string]struct{})
	)

	if err := s.inTx(ctx, func(tx pgx.Tx) error {
		expired, err := expireDueGrants(ctx, tx, "")
		if err != nil {
			return fmt.Errorf("expire grants: %w", err)
		}
		n = len(expired)

		for _, g := range expired {
			if err := setSlotStatus(ctx, tx, g.SlotID, "free"); err != nil {
				return fmt.Errorf("free slot: %w", err)
			}
			if err := setTicketStatus(ctx, tx, g.TicketID, StateExpired); err != nil {
				return fmt.Errorf("expire ticket: %w", err)
			}
			touched[g.ProductID] = struct{}{}
		}

		stalled, err := productsNeedingPromotion(ctx, tx)
		if err != nil {
			return fmt.Errorf("find stalled products: %w", err)
		}
		for _, id := range stalled {
			touched[id] = struct{}{}
		}
		return nil
	}); err != nil {
		return 0, err
	}

	var errs []error
	for productID := range touched {
		if err := s.inTx(ctx, func(tx pgx.Tx) error {
			if err := markSoldOutWaiters(ctx, tx, productID); err != nil {
				return fmt.Errorf("mark sold out: %w", err)
			}
			return promote(ctx, tx, productID, s.ttl)
		}); err != nil {
			errs = append(errs, fmt.Errorf("товар %s: %w", productID, err))
		}
	}
	return n, errors.Join(errs...)
}

func maintain(ctx context.Context, tx pgx.Tx, productID string, ttl time.Duration) error {
	if err := reclaimExpired(ctx, tx, productID); err != nil {
		return err
	}
	return promote(ctx, tx, productID, ttl)
}

func reclaimExpired(ctx context.Context, tx pgx.Tx, productID string) error {
	expired, err := expireDueGrants(ctx, tx, productID)
	if err != nil {
		return fmt.Errorf("expire grants: %w", err)
	}
	for _, g := range expired {
		if err := setSlotStatus(ctx, tx, g.SlotID, "free"); err != nil {
			return fmt.Errorf("free slot: %w", err)
		}
		if err := setTicketStatus(ctx, tx, g.TicketID, StateExpired); err != nil {
			return fmt.Errorf("expire ticket: %w", err)
		}
	}
	if err := markSoldOutWaiters(ctx, tx, productID); err != nil {
		return fmt.Errorf("mark sold out: %w", err)
	}
	return nil
}

func promote(ctx context.Context, tx pgx.Tx, productID string, ttl time.Duration) error {
	for {
		slotID, err := claimFreeSlot(ctx, tx, productID)
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return nil
			}
			return fmt.Errorf("claim slot: %w", err)
		}

		ticketID, userID, err := headWaitingTicket(ctx, tx, productID)
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {

				if err := setSlotStatus(ctx, tx, slotID, "free"); err != nil {
					return fmt.Errorf("return slot: %w", err)
				}
				return nil
			}
			return fmt.Errorf("read queue head: %w", err)
		}

		if _, err := createGrant(ctx, tx, ticketID, slotID, userID, productID, ttl); err != nil {
			return fmt.Errorf("create grant: %w", err)
		}
		if err := setTicketStatus(ctx, tx, ticketID, StateGranted); err != nil {
			return fmt.Errorf("grant ticket: %w", err)
		}
	}
}

func classifyGrantFailure(ctx context.Context, q querier, token uuid.UUID, userID, productID string) error {
	g, err := grantByToken(ctx, q, token)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrNoActiveGrant
		}
		return fmt.Errorf("read grant: %w", err)
	}

	switch {
	case g.UserID != userID:
		return ErrGrantForbidden
	case g.ProductID != productID:

		return ErrNoActiveGrant
	case g.Status == grantConsumed:
		return ErrGrantConsumed
	case g.Status == grantExpired:
		return ErrGrantExpired
	case g.Status == grantReleased:
		return ErrNoActiveGrant
	case g.Status == grantActive && !g.ExpiresAt.After(time.Now()):
		return ErrGrantExpired
	default:
		return ErrNoActiveGrant
	}
}

func (s *Service) buildStatus(ctx context.Context, q querier, userID, productID string) (Status, error) {
	counts, err := countSlots(ctx, q, productID)
	if err != nil {
		return Status{}, fmt.Errorf("count slots: %w", err)
	}

	if counts.Total() == 0 {
		if _, err := productQueueEnabled(ctx, q, productID); err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return Status{}, ErrProductNotFound
			}
			return Status{}, fmt.Errorf("read product: %w", err)
		}
	}

	qlen, err := queueLength(ctx, q, productID)
	if err != nil {
		return Status{}, fmt.Errorf("queue length: %w", err)
	}

	t, err := activeTicket(ctx, q, userID, productID)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return s.finishedStatus(ctx, q, userID, productID, counts, qlen)
		}
		return Status{}, fmt.Errorf("read ticket: %w", err)
	}

	if t.Status == StateGranted {
		g, err := activeGrantByTicket(ctx, q, t.ID)
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {

				return Status{
					State:       StateExpired,
					QueueLength: qlen,
					Message:     "Время на оформление истекло, право перешло следующему",
					NextAction:  rejoinOrLeave(counts),
				}, nil
			}
			return Status{}, fmt.Errorf("read grant: %w", err)
		}

		left := max(int(time.Until(g.ExpiresAt).Seconds()), 0)
		return Status{
			State:       StateGranted,
			QueueLength: qlen,
			Grant: &Grant{
				Token:      g.Token.String(),
				ExpiresAt:  g.ExpiresAt,
				TTLSeconds: left,
			},
			Message:    "Товар зарезервирован за вами. Успейте оформить заказ",
			NextAction: ActionCheckout,
		}, nil
	}

	pos, err := ticketPosition(ctx, q, productID, t)
	if err != nil {
		return Status{}, fmt.Errorf("read position: %w", err)
	}
	eta := s.etaSeconds(pos, counts.Free+counts.Held)

	return Status{
		State:       StateWaiting,
		Position:    &pos,
		QueueLength: qlen,
		ETASeconds:  &eta,
		Message:     fmt.Sprintf("Вы %d-й в очереди. Держим место за вами", pos),
		NextAction:  ActionWait,
	}, nil
}

func (s *Service) finishedStatus(
	ctx context.Context, q querier, userID, productID string, counts slotCounts, qlen int,
) (Status, error) {
	t, err := lastFinishedTicket(ctx, q, userID, productID)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return freshStatus(counts, qlen), nil
		}
		return Status{}, fmt.Errorf("read finished ticket: %w", err)
	}

	st := Status{State: t.Status, QueueLength: qlen}
	switch t.Status {
	case StateConsumed:
		st.Message = "Заказ оформлен. Товар ваш"
		st.NextAction = ActionBrowseSimilar
	case StateExpired:
		st.Message = "Время на оформление истекло, право перешло следующему"
		st.NextAction = rejoinOrLeave(counts)
	case StateReleased:
		st.Message = "Вы вышли из очереди"
		st.NextAction = rejoinOrLeave(counts)
	case StateSoldOut:
		st.Message = "Товар разобрали, пока вы ждали. Посмотрите похожие лоты"
		st.NextAction = ActionBrowseSimilar
	default:
		return freshStatus(counts, qlen), nil
	}
	return st, nil
}

func freshStatus(counts slotCounts, qlen int) Status {
	if !counts.Sellable() {
		return Status{
			State:       StateSoldOut,
			QueueLength: qlen,
			Message:     "Товар разобрали. Посмотрите похожие лоты",
			NextAction:  ActionBrowseSimilar,
		}
	}
	msg := "Товар доступен"
	if counts.Free == 0 {

		msg = "Сейчас товар оформляет другой покупатель. Встаньте в очередь"
	}
	return Status{
		State:       StateNotInQueue,
		QueueLength: qlen,
		Message:     msg,
		NextAction:  ActionJoin,
	}
}

func rejoinOrLeave(counts slotCounts) NextAction {
	if counts.Sellable() {
		return ActionRejoin
	}
	return ActionBrowseSimilar
}

func (s *Service) etaSeconds(position, slots int) int {
	if slots < 1 {
		slots = 1
	}
	rounds := (position + slots - 1) / slots
	return int(float64(rounds) * s.ttl.Seconds() * etaSafetyFactor)
}

package queue

import (
"context"
"errors"
)

var (
ErrNoActiveGrant = errors.New("no active grant")
ErrGrantExpired  = errors.New("grant expired")
ErrGrantConsumed = errors.New("grant already consumed")
)

// Service — ядро очереди. Сейчас заглушки, логика в работе.
type Service struct {
db any // TODO: *pgxpool.Pool
}

func NewService(db any) *Service {
return &Service{db: db}
}

// Join ставит пользователя в очередь на товар.
func (s *Service) Join(ctx context.Context, userID, productID string) (Status, error) {
pos := 1
return Status{
State:       StateWaiting,
Position:    &pos,
QueueLength: 1,
Message:     "Вы в очереди",
NextAction:  ActionWait,
}, nil // TODO
}

// Status возвращает текущее состояние пользователя по товару.
// Побочный эффект: ленивая экспирация истёкших прав.
func (s *Service) Status(ctx context.Context, userID, productID string) (Status, error) {
return Status{
State:       StateNotInQueue,
QueueLength: 0,
Message:     "Товар доступен",
NextAction:  ActionJoin,
}, nil // TODO
}

// Leave — выход из очереди или отказ от права.
func (s *Service) Leave(ctx context.Context, userID, productID string) error {
return nil // TODO
}

// ConsumeGrant гасит право на покупку. Одноразово и непередаваемо.
func (s *Service) ConsumeGrant(ctx context.Context, userID, token string) (string, error) {
return "order-stub", nil // TODO
}

// PromoteNext выдаёт право следующему в очереди. Зовётся воркером экспирации.
func (s *Service) PromoteNext(ctx context.Context, productID string) error {
return nil // TODO
}
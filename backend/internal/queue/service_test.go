package queue

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
)

// Главный тест кейса: сто человек разом жмут «Купить» на единственном
// экземпляре. Право получает ровно один, остальные встают в очередь.
//
// -race ловит гонки в памяти Go, но не в базе — гонку в базе ловит вот этот
// инвариант. Нужны оба.
func TestOnlyOneWinner(t *testing.T) {
	const contenders = 100

	svc, productID := newService(t, 1, DefaultTTL)
	ctx := context.Background()

	var (
		wg      sync.WaitGroup
		start   = make(chan struct{})
		results = make([]Status, contenders)
		errs    = make([]error, contenders)
	)
	for i := range contenders {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start // барьер: все стартуют разом, а не по мере создания горутин
			results[i], errs[i] = svc.Join(ctx, fmt.Sprintf("user-%03d", i), productID)
		}()
	}
	close(start)
	wg.Wait()

	winners, waiting := 0, 0
	for i, err := range errs {
		if err != nil {
			t.Errorf("Join(%d) вернул ошибку: %v", i, err)
			continue
		}
		switch results[i].State {
		case StateGranted:
			winners++
			if results[i].Grant == nil {
				t.Errorf("состояние granted без токена у %d", i)
			}
		case StateWaiting:
			waiting++
		default:
			t.Errorf("неожиданное состояние у %d: %s", i, results[i].State)
		}
	}

	if winners != 1 {
		t.Fatalf("право получил не один пользователь, а %d", winners)
	}
	if waiting != contenders-1 {
		t.Fatalf("в очередь встали %d из %d", waiting, contenders-1)
	}
	// Тот же инвариант напрямую в базе, мимо логики сервиса.
	if n := countActiveGrants(t, productID); n != 1 {
		t.Fatalf("активных прав в базе: %d, ожидалось 1", n)
	}
}

// Та же гонка, но экземпляров три. Без LIMIT 1 в подзапросе первый же UPDATE
// забрал бы все свободные разом.
//
// Сразу после наплыва раздано может быть и меньше трёх — транзакция не видит
// незакоммиченных чужих тикетов и может вернуть захваченный слот обратно.
// Больше, чем есть, не раздаётся никогда, а недостачу закрывает обслуживание.
func TestNeverMoreWinnersThanSlots(t *testing.T) {
	const (
		contenders = 60
		slots      = 3
	)

	svc, productID := newService(t, slots, DefaultTTL)
	ctx := context.Background()

	var (
		wg      sync.WaitGroup
		start   = make(chan struct{})
		granted = make([]bool, contenders)
		errs    = make([]error, contenders)
	)
	for i := range contenders {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			st, err := svc.Join(ctx, fmt.Sprintf("user-%03d", i), productID)
			granted[i], errs[i] = err == nil && st.State == StateGranted, err
		}()
	}
	close(start)
	wg.Wait()

	for i, err := range errs {
		if err != nil {
			t.Errorf("Join(%d) вернул ошибку: %v", i, err)
		}
	}

	winners := 0
	for _, ok := range granted {
		if ok {
			winners++
		}
	}
	// Единственный жёсткий инвариант на этом шаге.
	if winners > slots {
		t.Fatalf("право получили %d пользователей при %d экземплярах", winners, slots)
	}
	if n := countActiveGrants(t, productID); n > slots {
		t.Fatalf("активных прав в базе: %d при %d экземплярах", n, slots)
	}

	// Один тик воркера — и недостача закрыта.
	if _, err := svc.ExpireAndPromote(ctx); err != nil {
		t.Fatalf("ExpireAndPromote: %v", err)
	}
	if n := countActiveGrants(t, productID); n != slots {
		t.Fatalf("после обслуживания активных прав: %d, ожидалось %d", n, slots)
	}
}

// TestJoinIsIdempotent — двойной клик по «Купить» не должен занимать два места.
func TestJoinIsIdempotent(t *testing.T) {
	svc, productID := newService(t, 1, DefaultTTL)

	first := mustJoin(t, svc, "user-a", productID)
	for range 4 {
		again := mustJoin(t, svc, "user-a", productID)
		if again.State != first.State {
			t.Fatalf("повторный Join сменил состояние: %s -> %s", first.State, again.State)
		}
	}

	// Второй пользователь должен оказаться первым в очереди, а не пятым.
	second := mustJoin(t, svc, "user-b", productID)
	if second.State != StateWaiting {
		t.Fatalf("второй пользователь в состоянии %s, ожидалось waiting", second.State)
	}
	if second.Position == nil || *second.Position != 1 {
		t.Fatalf("позиция второго: %v, ожидалась 1", second.Position)
	}
	if second.QueueLength != 1 {
		t.Fatalf("длина очереди %d, ожидалась 1", second.QueueLength)
	}
}

// TestFIFOOrder — порядок выдачи строго по времени постановки.
func TestFIFOOrder(t *testing.T) {
	svc, productID := newService(t, 1, DefaultTTL)

	users := []string{"user-a", "user-b", "user-c", "user-d"}
	for _, u := range users {
		mustJoin(t, svc, u, productID)
	}

	// Первый получил право, остальные стоят по порядку прихода.
	if st := mustStatus(t, svc, users[0], productID); st.State != StateGranted {
		t.Fatalf("первый пришедший в состоянии %s, ожидалось granted", st.State)
	}
	for i, u := range users[1:] {
		st := mustStatus(t, svc, u, productID)
		want := i + 1
		if st.Position == nil || *st.Position != want {
			t.Fatalf("позиция %s: %v, ожидалась %d", u, st.Position, want)
		}
		if st.ETASeconds == nil || *st.ETASeconds <= 0 {
			t.Fatalf("нет оценки ожидания у %s", u)
		}
	}
}

func TestETAAccountsForSlotCount(t *testing.T) {
	const (
		slots = 3
		ttl   = time.Minute
	)

	svc, productID := newService(t, slots, ttl)

	for _, u := range []string{"user-a", "user-b", "user-c"} {
		if st := mustJoin(t, svc, u, productID); st.State != StateGranted {
			t.Fatalf("%s в состоянии %s, ожидалось granted", u, st.State)
		}
	}

	rounds := map[string]int{"user-d": 1, "user-e": 1, "user-f": 1, "user-g": 2}
	for _, u := range []string{"user-d", "user-e", "user-f", "user-g"} {
		st := mustJoin(t, svc, u, productID)
		if st.ETASeconds == nil {
			t.Fatalf("нет оценки ожидания у %s", u)
		}
		want := int(float64(rounds[u]) * ttl.Seconds() * etaSafetyFactor)
		if *st.ETASeconds != want {
			t.Errorf("оценка для %s: %d, ожидалось %d (кругов раздачи: %d)",
				u, *st.ETASeconds, want, rounds[u])
		}
	}
}

func TestTerminalTicketStateIsFinal(t *testing.T) {
	svc, productID := newService(t, 1, DefaultTTL)
	ctx := context.Background()
	pool := requirePool(t)

	st := mustJoin(t, svc, "user-a", productID)
	if st.Grant == nil {
		t.Fatal("право не выдано")
	}
	if _, err := svc.ConsumeGrant(ctx, "user-a", productID, st.Grant.Token); err != nil {
		t.Fatalf("оформление заказа: %v", err)
	}

	var ticketID int64
	if err := pool.QueryRow(ctx,
		`SELECT id FROM queue_tickets WHERE user_id = $1 AND product_id = $2`,
		"user-a", productID).Scan(&ticketID); err != nil {
		t.Fatalf("чтение тикета: %v", err)
	}

	if err := setTicketStatus(ctx, pool, ticketID, StateReleased); err != nil {
		t.Fatalf("setTicketStatus: %v", err)
	}

	var got State
	if err := pool.QueryRow(ctx,
		`SELECT status FROM queue_tickets WHERE id = $1`, ticketID).Scan(&got); err != nil {
		t.Fatalf("перечитывание тикета: %v", err)
	}
	if got != StateConsumed {
		t.Fatalf("статус тикета: %s, ожидалось consumed", got)
	}
}

// TestGrantIsNotTransferable — утёкший токен в чужих руках бесполезен.
func TestGrantIsNotTransferable(t *testing.T) {
	svc, productID := newService(t, 1, DefaultTTL)
	ctx := context.Background()

	owner := mustJoin(t, svc, "user-a", productID)
	if owner.Grant == nil {
		t.Fatal("первый пользователь не получил права")
	}
	mustJoin(t, svc, "user-b", productID)

	_, err := svc.ConsumeGrant(ctx, "user-b", productID, owner.Grant.Token)
	if !errors.Is(err, ErrGrantForbidden) {
		t.Fatalf("чужой токен принят: %v, ожидалось ErrGrantForbidden", err)
	}
	// Владелец после чужой попытки по-прежнему может оформить заказ.
	if _, err := svc.ConsumeGrant(ctx, "user-a", productID, owner.Grant.Token); err != nil {
		t.Fatalf("владелец не смог оформить заказ: %v", err)
	}
}

// TestGrantIsSingleUse — право одноразовое.
func TestGrantIsSingleUse(t *testing.T) {
	svc, productID := newService(t, 1, DefaultTTL)
	ctx := context.Background()

	st := mustJoin(t, svc, "user-a", productID)
	if st.Grant == nil {
		t.Fatal("право не выдано")
	}

	orderID, err := svc.ConsumeGrant(ctx, "user-a", productID, st.Grant.Token)
	if err != nil {
		t.Fatalf("первое погашение: %v", err)
	}
	if orderID == "" {
		t.Fatal("заказ создан без идентификатора")
	}

	if _, err := svc.ConsumeGrant(ctx, "user-a", productID, st.Grant.Token); !errors.Is(err, ErrGrantConsumed) {
		t.Fatalf("повторное погашение: %v, ожидалось ErrGrantConsumed", err)
	}
}

// Двойной клик по «Оформить» не даст два заказа даже без ключа идемпотентности:
// переход active -> consumed атомарен.
func TestConcurrentConsumeCreatesOneOrder(t *testing.T) {
	const attempts = 20

	svc, productID := newService(t, 1, DefaultTTL)
	ctx := context.Background()

	st := mustJoin(t, svc, "user-a", productID)
	if st.Grant == nil {
		t.Fatal("право не выдано")
	}

	var (
		wg    sync.WaitGroup
		start = make(chan struct{})
		mu    sync.Mutex
		ok    int
	)
	for range attempts {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			if _, err := svc.ConsumeGrant(ctx, "user-a", productID, st.Grant.Token); err == nil {
				mu.Lock()
				ok++
				mu.Unlock()
			}
		}()
	}
	close(start)
	wg.Wait()

	if ok != 1 {
		t.Fatalf("успешных погашений: %d, ожидалось 1", ok)
	}
}

// Защита от обхода: знание URL чекаута не помогает.
func TestCannotBypassQueue(t *testing.T) {
	svc, productID := newService(t, 1, DefaultTTL)
	ctx := context.Background()

	// Держатель права есть, но это другой пользователь.
	mustJoin(t, svc, "user-a", productID)

	t.Run("никогда не был в очереди", func(t *testing.T) {
		_, err := svc.ConsumeGrant(ctx, "user-stranger", productID, uuid.NewString())
		if !errors.Is(err, ErrNoActiveGrant) {
			t.Fatalf("получено %v, ожидалось ErrNoActiveGrant", err)
		}
	})

	t.Run("стоит в очереди, но права ещё нет", func(t *testing.T) {
		mustJoin(t, svc, "user-b", productID)
		_, err := svc.ConsumeGrant(ctx, "user-b", productID, uuid.NewString())
		if !errors.Is(err, ErrNoActiveGrant) {
			t.Fatalf("получено %v, ожидалось ErrNoActiveGrant", err)
		}
	})

	t.Run("токен-мусор", func(t *testing.T) {
		_, err := svc.ConsumeGrant(ctx, "user-b", productID, "not-a-uuid")
		if !errors.Is(err, ErrNoActiveGrant) {
			t.Fatalf("получено %v, ожидалось ErrNoActiveGrant", err)
		}
	})
}

// TTL истёк, право ушло следующему. Воркер намеренно не запущен: корректность
// держится на ленивой экспирации, его падение её не ломает.
func TestGrantExpiresAndPassesToNext(t *testing.T) {
	const ttl = 700 * time.Millisecond

	svc, productID := newService(t, 1, ttl)
	ctx := context.Background()

	first := mustJoin(t, svc, "user-a", productID)
	if first.State != StateGranted {
		t.Fatalf("первый в состоянии %s, ожидалось granted", first.State)
	}
	mustJoin(t, svc, "user-b", productID)

	time.Sleep(ttl + 300*time.Millisecond)

	// Читает второй — и сам же, самим фактом чтения, забирает освободившееся право.
	second := mustStatus(t, svc, "user-b", productID)
	if second.State != StateGranted {
		t.Fatalf("второй в состоянии %s, ожидалось granted", second.State)
	}

	firstAfter := mustStatus(t, svc, "user-a", productID)
	if firstAfter.State != StateExpired {
		t.Fatalf("первый в состоянии %s, ожидалось expired", firstAfter.State)
	}
	if firstAfter.NextAction != ActionRejoin {
		t.Fatalf("следующий шаг для истёкшего: %s, ожидался rejoin", firstAfter.NextAction)
	}

	// Просроченным токеном воспользоваться нельзя.
	if _, err := svc.ConsumeGrant(ctx, "user-a", productID, first.Grant.Token); !errors.Is(err, ErrGrantExpired) {
		t.Fatalf("просроченное право принято: %v, ожидалось ErrGrantExpired", err)
	}
	if n := countActiveGrants(t, productID); n != 1 {
		t.Fatalf("активных прав: %d, ожидалось 1", n)
	}
}

// TestLeaveReleasesGrantImmediately — отказ отдаёт экземпляр следующему,
// не дожидаясь TTL.
func TestLeaveReleasesGrantImmediately(t *testing.T) {
	svc, productID := newService(t, 1, DefaultTTL)
	ctx := context.Background()

	mustJoin(t, svc, "user-a", productID)
	mustJoin(t, svc, "user-b", productID)

	left, err := svc.Leave(ctx, "user-a", productID)
	if err != nil {
		t.Fatalf("Leave: %v", err)
	}
	if left.State != StateReleased {
		t.Fatalf("отказавшийся в состоянии %s, ожидалось released", left.State)
	}

	second := mustStatus(t, svc, "user-b", productID)
	if second.State != StateGranted {
		t.Fatalf("следующий в состоянии %s, ожидалось granted", second.State)
	}
}

// TestLeaveFromQueueKeepsOrder — выход из середины очереди подтягивает хвост.
func TestLeaveFromQueueKeepsOrder(t *testing.T) {
	svc, productID := newService(t, 1, DefaultTTL)

	for _, u := range []string{"user-a", "user-b", "user-c"} {
		mustJoin(t, svc, u, productID)
	}
	if _, err := svc.Leave(context.Background(), "user-b", productID); err != nil {
		t.Fatalf("Leave: %v", err)
	}

	third := mustStatus(t, svc, "user-c", productID)
	if third.Position == nil || *third.Position != 1 {
		t.Fatalf("позиция после выхода соседа: %v, ожидалась 1", third.Position)
	}
}

// Товар разобрали, пока пользователь ждал. Тупика быть не должно.
func TestWaitersSeeSoldOut(t *testing.T) {
	svc, productID := newService(t, 1, DefaultTTL)
	ctx := context.Background()

	winner := mustJoin(t, svc, "user-a", productID)
	mustJoin(t, svc, "user-b", productID)

	if _, err := svc.ConsumeGrant(ctx, "user-a", productID, winner.Grant.Token); err != nil {
		t.Fatalf("оформление заказа: %v", err)
	}

	waiter := mustStatus(t, svc, "user-b", productID)
	if waiter.State != StateSoldOut {
		t.Fatalf("ждавший в состоянии %s, ожидалось sold_out", waiter.State)
	}
	if waiter.NextAction != ActionBrowseSimilar {
		t.Fatalf("следующий шаг: %s, ожидался browse_similar", waiter.NextAction)
	}
	if waiter.Message == "" {
		t.Fatal("состояние без сообщения — пользователь увидит серую зону")
	}

	// Покупатель видит терминальное consumed, а не «товар доступен».
	buyer := mustStatus(t, svc, "user-a", productID)
	if buyer.State != StateConsumed {
		t.Fatalf("покупатель в состоянии %s, ожидалось consumed", buyer.State)
	}

	// Новый пользователь на распроданный товар в очередь не встаёт.
	latecomer := mustJoin(t, svc, "user-c", productID)
	if latecomer.State != StateSoldOut {
		t.Fatalf("опоздавший в состоянии %s, ожидалось sold_out", latecomer.State)
	}
}

// «Серой зоны» быть не должно: у каждого состояния есть текст и следующий шаг.
func TestEveryStateHasMessageAndAction(t *testing.T) {
	svc, productID := newService(t, 1, DefaultTTL)
	ctx := context.Background()

	seen := map[State]Status{}
	record := func(st Status) { seen[st.State] = st }

	record(mustStatus(t, svc, "user-fresh", productID)) // not_in_queue
	granted := mustJoin(t, svc, "user-a", productID)
	record(granted) // granted
	record(mustJoin(t, svc, "user-b", productID))
	record(mustStatus(t, svc, "user-b", productID)) // waiting

	if _, err := svc.Leave(ctx, "user-b", productID); err != nil {
		t.Fatalf("Leave: %v", err)
	}
	record(mustStatus(t, svc, "user-b", productID)) // released

	if _, err := svc.ConsumeGrant(ctx, "user-a", productID, granted.Grant.Token); err != nil {
		t.Fatalf("оформление заказа: %v", err)
	}
	record(mustStatus(t, svc, "user-a", productID))     // consumed
	record(mustStatus(t, svc, "user-fresh", productID)) // sold_out

	want := []State{StateNotInQueue, StateWaiting, StateGranted, StateConsumed, StateReleased, StateSoldOut}
	for _, state := range want {
		st, ok := seen[state]
		if !ok {
			t.Errorf("состояние %s не встретилось в сценарии", state)
			continue
		}
		if st.Message == "" {
			t.Errorf("состояние %s без сообщения", state)
		}
		if st.NextAction == "" {
			t.Errorf("состояние %s без следующего шага", state)
		}
	}
}

// TestQueueDisabled — товар продаётся без очереди.
func TestQueueDisabled(t *testing.T) {
	svc, productID := newService(t, 1, DefaultTTL)
	ctx := context.Background()

	if _, err := requirePool(t).Exec(ctx,
		`UPDATE products SET is_queue_enabled = FALSE WHERE id = $1`, productID); err != nil {
		t.Fatalf("выключение очереди: %v", err)
	}

	if _, err := svc.Join(ctx, "user-a", productID); !errors.Is(err, ErrQueueDisabled) {
		t.Fatalf("получено %v, ожидалось ErrQueueDisabled", err)
	}
}

// Опечатка в id не должна выглядеть как «товар разобрали».
func TestUnknownProduct(t *testing.T) {
	requirePool(t)
	svc := NewService(sharedPool, DefaultTTL)
	ctx := context.Background()

	if _, err := svc.Join(ctx, "user-a", "no-such-product"); !errors.Is(err, ErrProductNotFound) {
		t.Fatalf("Join: получено %v, ожидалось ErrProductNotFound", err)
	}
	if _, err := svc.Status(ctx, "user-a", "no-such-product"); !errors.Is(err, ErrProductNotFound) {
		t.Fatalf("Status: получено %v, ожидалось ErrProductNotFound", err)
	}
}

// Воркер отвечает за своевременность: право уходит дальше, даже если статус
// никто не запрашивает.
func TestWorkerPromotesWithoutReaders(t *testing.T) {
	const ttl = 700 * time.Millisecond

	svc, productID := newService(t, 1, ttl)
	ctx := context.Background()

	mustJoin(t, svc, "user-a", productID)
	mustJoin(t, svc, "user-b", productID)

	time.Sleep(ttl + 300*time.Millisecond)

	n, err := svc.ExpireAndPromote(ctx)
	if err != nil {
		t.Fatalf("ExpireAndPromote: %v", err)
	}
	if n != 1 {
		t.Fatalf("схлопнуто прав: %d, ожидалось 1", n)
	}

	// Проверяем состояние в базе: чтение статуса могло бы починить всё само,
	// а нам нужно убедиться, что это сделал именно воркер.
	if got := countActiveGrants(t, productID); got != 1 {
		t.Fatalf("активных прав: %d, ожидалось 1", got)
	}
	second := mustStatus(t, svc, "user-b", productID)
	if second.State != StateGranted {
		t.Fatalf("второй в состоянии %s, ожидалось granted", second.State)
	}
}

// Воркер и ленивая экспирация работают параллельно, повторный проход ничего
// ломать не должен.
func TestExpireAndPromoteIsIdempotent(t *testing.T) {
	svc, productID := newService(t, 2, DefaultTTL)
	ctx := context.Background()

	mustJoin(t, svc, "user-a", productID)
	mustJoin(t, svc, "user-b", productID)

	for range 3 {
		if _, err := svc.ExpireAndPromote(ctx); err != nil {
			t.Fatalf("ExpireAndPromote: %v", err)
		}
	}
	if n := countActiveGrants(t, productID); n != 2 {
		t.Fatalf("активных прав: %d, ожидалось 2", n)
	}
}

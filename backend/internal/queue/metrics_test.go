package queue

import (
	"context"
	"fmt"
	"sync"
	"testing"
)

// available_count меняется вместе с жизнью экземпляра, а не хранится
// отдельным счётчиком.
func TestAvailableCountFollowsSlots(t *testing.T) {
	svc, productID := newService(t, 2, DefaultTTL)
	ctx := context.Background()

	if n := mustAvailable(t, svc, productID); n != 2 {
		t.Fatalf("свободных экземпляров: %d, ожидалось 2", n)
	}

	// Удерживаемый экземпляр занят: чужой отсчёт TTL ещё идёт.
	mustJoin(t, svc, "user-a", productID)
	if n := mustAvailable(t, svc, productID); n != 1 {
		t.Fatalf("после выдачи права свободно %d, ожидалось 1", n)
	}

	// Отказ возвращает экземпляр в оборот немедленно.
	if _, err := svc.Leave(ctx, "user-a", productID); err != nil {
		t.Fatalf("Leave: %v", err)
	}
	if n := mustAvailable(t, svc, productID); n != 2 {
		t.Fatalf("после отказа свободно %d, ожидалось 2", n)
	}

	// Проданный экземпляр не возвращается.
	granted := mustJoin(t, svc, "user-b", productID)
	if _, err := svc.ConsumeGrant(ctx, "user-b", productID, granted.Grant.Token); err != nil {
		t.Fatalf("оформление заказа: %v", err)
	}
	if n := mustAvailable(t, svc, productID); n != 1 {
		t.Fatalf("после покупки свободно %d, ожидалось 1", n)
	}
}

// Каталог берёт срез по списку одним вызовом, а не запросом на карточку.
func TestAvailableCountsBatch(t *testing.T) {
	svc, productID := newService(t, 3, DefaultTTL)
	other := productID + "-other"
	seedProduct(t, requirePool(t), other, 1)
	ctx := context.Background()

	counts, err := svc.AvailableCounts(ctx, productID, other, "no-such-product")
	if err != nil {
		t.Fatalf("AvailableCounts: %v", err)
	}
	if counts[productID] != 3 {
		t.Errorf("%s: %d, ожидалось 3", productID, counts[productID])
	}
	if counts[other] != 1 {
		t.Errorf("%s: %d, ожидалось 1", other, counts[other])
	}
	// Товара без экземпляров в ответе нет вовсе — вызывающий читает это как ноль.
	if _, ok := counts["no-such-product"]; ok {
		t.Error("товар без экземпляров попал в ответ")
	}
}

func TestAvailableCountsWithoutArguments(t *testing.T) {
	svc, productID := newService(t, 3, DefaultTTL)
	other := productID + "-other"
	seedProduct(t, requirePool(t), other, 2)

	counts, err := svc.AvailableCounts(context.Background())
	if err != nil {
		t.Fatalf("AvailableCounts: %v", err)
	}
	if len(counts) == 0 {
		t.Fatal("срез по всем товарам пуст")
	}
	if counts[productID] != 3 {
		t.Errorf("%s: %d, ожидалось 3", productID, counts[productID])
	}
	if counts[other] != 2 {
		t.Errorf("%s: %d, ожидалось 2", other, counts[other])
	}
}

func TestAddSlots(t *testing.T) {
	svc, productID := newService(t, 0, DefaultTTL)
	ctx := context.Background()

	if n := mustAvailable(t, svc, productID); n != 0 {
		t.Fatalf("у нового товара %d экземпляров, ожидалось 0", n)
	}
	if err := svc.AddSlots(ctx, productID, 5); err != nil {
		t.Fatalf("AddSlots: %v", err)
	}
	if n := mustAvailable(t, svc, productID); n != 5 {
		t.Fatalf("после AddSlots свободно %d, ожидалось 5", n)
	}
	if err := svc.AddSlots(ctx, productID, 0); err == nil {
		t.Error("AddSlots(0) не вернул ошибку")
	}
}

// Инвариант всего кейса под нагрузкой: сто претендентов, один экземпляр,
// все параллельно оформляют заказ любым токеном, что у них оказался.
func TestNoOversellUnderRace(t *testing.T) {
	const contenders = 100

	svc, productID := newService(t, 1, DefaultTTL)
	ctx := context.Background()

	var (
		wg      sync.WaitGroup
		start   = make(chan struct{})
		tokens  = make([]string, contenders)
		mu      sync.Mutex
		bought  int
		userFor = func(i int) string { return fmt.Sprintf("user-%03d", i) }
	)

	for i := range contenders {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			st, err := svc.Join(ctx, userFor(i), productID)
			if err == nil && st.Grant != nil {
				tokens[i] = st.Grant.Token
			}
		}()
	}
	close(start)
	wg.Wait()

	// У большинства своего токена нет, подставляют единственный выданный.
	winnerToken := ""
	for _, tok := range tokens {
		if tok != "" {
			winnerToken = tok
			break
		}
	}
	if winnerToken == "" {
		t.Fatal("право не выдал никто")
	}

	start = make(chan struct{})
	for i := range contenders {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			token := tokens[i]
			if token == "" {
				token = winnerToken // пробуем пройти по чужому праву
			}
			if _, err := svc.ConsumeGrant(ctx, userFor(i), productID, token); err == nil {
				mu.Lock()
				bought++
				mu.Unlock()
			}
		}()
	}
	close(start)
	wg.Wait()

	if bought != 1 {
		t.Fatalf("оформлено заказов: %d, ожидался 1", bought)
	}

	m, err := svc.Metrics(ctx)
	if err != nil {
		t.Fatalf("Metrics: %v", err)
	}
	if m.Oversells != 0 {
		t.Fatalf("оверселл: %d товаров, допустимо только 0", m.Oversells)
	}
}

// Показатели не должны противоречить сами себе. Абсолютные значения не
// проверяем: база общая на пакет.
func TestMetricsAreConsistent(t *testing.T) {
	requirePool(t)
	svc := NewService(sharedPool, DefaultTTL)

	m, err := svc.Metrics(context.Background())
	if err != nil {
		t.Fatalf("Metrics: %v", err)
	}

	if m.Oversells != 0 {
		t.Errorf("оверселл: %d товаров, допустимо только 0", m.Oversells)
	}
	finished := m.GrantsConsumed + m.GrantsExpired + m.GrantsReleased
	if finished+m.ActiveGrants != m.GrantsIssued {
		t.Errorf("права не сходятся: выдано %d, завершено %d, активно %d",
			m.GrantsIssued, finished, m.ActiveGrants)
	}
	for name, rate := range map[string]float64{
		"conversion": m.ConversionRate,
		"expired":    m.ExpiredRate,
		"abandon":    m.AbandonRate,
	} {
		if rate < 0 || rate > 1 {
			t.Errorf("доля %s вне диапазона: %f", name, rate)
		}
	}
	if m.WaitP50Seconds > m.WaitP95Seconds {
		t.Errorf("p50 (%f) больше p95 (%f)", m.WaitP50Seconds, m.WaitP95Seconds)
	}
}

func mustAvailable(t *testing.T, svc *Service, productID string) int {
	t.Helper()

	n, err := svc.Available(context.Background(), productID)
	if err != nil {
		t.Fatalf("Available: %v", err)
	}
	return n
}

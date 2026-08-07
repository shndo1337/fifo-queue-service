package queue

import (
	"context"
	"fmt"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// Нагрузка на горячий ключ: дефицитный товар — это одна строка в product_slots,
// за которую дерутся все. Тесты корректности показывают, что двойной продажи
// не будет; здесь измеряется, где эта строка перестаёт справляться.
//
// Настройки:
//
//	QUEUE_LOAD_DURATION=5s QUEUE_LOAD_LEVELS=1,8,32,64,128 go test -run TestLoad -v ./internal/queue/

const (
	defaultLoadDuration = time.Second
	defaultLoadLevels   = "1,8,32,64"
)

type loadResult struct {
	workers int
	ops     int64
	failed  int64
	elapsed time.Duration
	lat     []time.Duration
	// Сам сбой, а не только счётчик: «была одна ошибка» без подробностей
	// разбирать невозможно.
	firstErr error
}

func (r loadResult) rps() float64 {
	if r.elapsed == 0 {
		return 0
	}
	return float64(r.ops) / r.elapsed.Seconds()
}

func (r loadResult) percentile(p float64) time.Duration {
	if len(r.lat) == 0 {
		return 0
	}
	i := int(float64(len(r.lat)-1) * p)
	return r.lat[i]
}

// Предохранитель, а не окно замера: столько не должен занимать ни один запрос
// ни при какой конкуренции.
const opTimeout = 30 * time.Second

// runLoad крутит op в несколько потоков заданное время и собирает задержки.
// Окно ограничивает цикл, а не операцию: оборванный на полпути запрос даёт
// сетевой таймаут pgx, который не разворачивается в context.DeadlineExceeded
// и неотличим от настоящего сбоя. Начатое доводим до конца, новое не начинаем.
func runLoad(workers int, d time.Duration, op func(ctx context.Context, worker, iter int) error) loadResult {
	var (
		wg     sync.WaitGroup
		ops    atomic.Int64
		failed atomic.Int64
		mu     sync.Mutex
		all    []time.Duration
		first  atomic.Pointer[error]
	)

	done := make(chan struct{})
	started := time.Now()
	timer := time.AfterFunc(d, func() { close(done) })
	defer timer.Stop()

	for w := range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			local := make([]time.Duration, 0, 1024)
			for iter := 0; ; iter++ {
				select {
				case <-done:
					mu.Lock()
					all = append(all, local...)
					mu.Unlock()
					return
				default:
				}

				ctx, cancel := context.WithTimeout(context.Background(), opTimeout)
				begin := time.Now()
				err := op(ctx, w, iter)
				took := time.Since(begin)
				cancel()

				if err != nil {
					failed.Add(1)
					first.CompareAndSwap(nil, &err)
					continue
				}
				ops.Add(1)
				local = append(local, took)
			}
		}()
	}
	wg.Wait()
	elapsed := time.Since(started)

	slices.Sort(all)
	return loadResult{
		workers:  workers,
		ops:      ops.Load(),
		failed:   failed.Load(),
		elapsed:  elapsed,
		lat:      all,
		firstErr: derefErr(first.Load()),
	}
}

func derefErr(p *error) error {
	if p == nil {
		return nil
	}
	return *p
}

func reportLoad(t testing.TB, title string, results []loadResult) {
	t.Helper()

	t.Logf("%s", title)
	t.Logf("%8s %10s %10s %10s %10s %8s", "потоков", "оп/с", "p50", "p95", "p99", "сбоев")
	for _, r := range results {
		t.Logf("%8d %10.0f %10s %10s %10s %8d",
			r.workers, r.rps(),
			r.percentile(0.50).Round(time.Microsecond*100),
			r.percentile(0.95).Round(time.Microsecond*100),
			r.percentile(0.99).Round(time.Microsecond*100),
			r.failed)
	}
}

func loadDuration(t testing.TB) time.Duration {
	t.Helper()

	raw := os.Getenv("QUEUE_LOAD_DURATION")
	if raw == "" {
		return defaultLoadDuration
	}
	d, err := time.ParseDuration(raw)
	if err != nil {
		t.Fatalf("QUEUE_LOAD_DURATION=%q: %v", raw, err)
	}
	return d
}

func loadLevels(t testing.TB) []int {
	t.Helper()

	raw := os.Getenv("QUEUE_LOAD_LEVELS")
	if raw == "" {
		raw = defaultLoadLevels
	}
	var out []int
	for _, field := range strings.Split(raw, ",") {
		n, err := strconv.Atoi(field)
		if err != nil || n <= 0 {
			t.Fatalf("QUEUE_LOAD_LEVELS=%q: не разобрал %q", raw, field)
		}
		out = append(out, n)
	}
	return out
}

func skipUnderRace(t testing.TB) {
	t.Helper()
	if raceEnabled {
		t.Skip("под детектором гонок замеры производительности не имеют смысла")
	}
}

// Основная нагрузка в проде: сотня ждущих при опросе раз в две секунды даёт
// полсотни запросов в секунду на один товар, и все читают одни и те же строки.
func TestLoadStatusPolling(t *testing.T) {
	skipUnderRace(t)

	const waiters = 200
	svc, productID := newService(t, 1, DefaultTTL)
	ctx := context.Background()

	for i := range waiters {
		if _, err := svc.Join(ctx, fmt.Sprintf("waiter-%04d", i), productID); err != nil {
			t.Fatalf("подготовка очереди: %v", err)
		}
	}

	var results []loadResult
	for _, workers := range loadLevels(t) {
		results = append(results, runLoad(workers, loadDuration(t),
			func(ctx context.Context, worker, iter int) error {
				// Каждый поток изображает своего ждущего: позиции разные,
				// поэтому и стоимость расчёта позиции разная.
				user := fmt.Sprintf("waiter-%04d", (worker*7+iter)%waiters)
				_, err := svc.Status(ctx, user, productID)
				return err
			}))
	}
	reportLoad(t, fmt.Sprintf("опрос статуса, %d ждущих на одном товаре", waiters), results)

	for _, r := range results {
		if r.failed > 0 {
			t.Errorf("%d потоков: %d сбоев, первый: %v", r.workers, r.failed, r.firstErr)
		}
	}
}

// Момент дропа: все ломятся в очередь разом за одним экземпляром. Очередь
// растёт на глазах, так что падение пропускной способности здесь ожидаемо.
func TestLoadJoinHerd(t *testing.T) {
	skipUnderRace(t)

	svc, productID := newService(t, 1, DefaultTTL)

	var results []loadResult
	for _, workers := range loadLevels(t) {
		results = append(results, runLoad(workers, loadDuration(t),
			func(ctx context.Context, worker, iter int) error {
				user := fmt.Sprintf("herd-%d-%d-%d", len(results), worker, iter)
				_, err := svc.Join(ctx, user, productID)
				return err
			}))
	}
	reportLoad(t, "постановка в очередь, один экземпляр на всех", results)

	for _, r := range results {
		if r.failed > 0 {
			t.Errorf("%d потоков: %d сбоев, первый: %v", r.workers, r.failed, r.firstErr)
		}
	}

	// Главное: под какой бы нагрузкой ни шла постановка, экземпляр остался один.
	if n := countActiveGrants(t, productID); n > 1 {
		t.Fatalf("активных прав: %d при одном экземпляре", n)
	}
	m, err := svc.Metrics(context.Background())
	if err != nil {
		t.Fatalf("Metrics: %v", err)
	}
	if m.Oversells != 0 {
		t.Fatalf("оверселл: %d товаров", m.Oversells)
	}
	t.Logf("итог: выдано прав %d, в очереди %d, оверселл %d",
		m.GrantsIssued, m.Waiting, m.Oversells)
}

// Полный цикл под нагрузкой: право выдаётся, протухает, уходит следующему.
// Ленивая экспирация и воркер работают одновременно — как раз то место, где
// они могут столкнуться.
func TestLoadChurn(t *testing.T) {
	skipUnderRace(t)

	const (
		ttl     = 150 * time.Millisecond
		waiters = 100
	)
	svc, productID := newService(t, 3, ttl)
	ctx := context.Background()

	for i := range waiters {
		if _, err := svc.Join(ctx, fmt.Sprintf("churn-%04d", i), productID); err != nil {
			t.Fatalf("подготовка очереди: %v", err)
		}
	}

	// Воркер тикает параллельно с читателями — как в проде.
	stop := make(chan struct{})
	var workerErr atomic.Pointer[error]
	go func() {
		ticker := time.NewTicker(20 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-stop:
				return
			case <-ticker.C:
				if _, err := svc.ExpireAndPromote(ctx); err != nil {
					workerErr.Store(&err)
				}
			}
		}
	}()

	result := runLoad(16, loadDuration(t), func(ctx context.Context, worker, iter int) error {
		user := fmt.Sprintf("churn-%04d", (worker*13+iter)%waiters)
		_, err := svc.Status(ctx, user, productID)
		return err
	})
	close(stop)

	reportLoad(t, "оборот прав: TTL 150мс, воркер каждые 20мс, 3 экземпляра", []loadResult{result})
	if err := workerErr.Load(); err != nil {
		t.Errorf("воркер: %v", *err)
	}
	if result.failed > 0 {
		t.Errorf("сбоев при чтении статуса: %d, первый: %v", result.failed, result.firstErr)
	}
	if n := countActiveGrants(t, productID); n > 3 {
		t.Fatalf("активных прав: %d при трёх экземплярах", n)
	}
}

func BenchmarkJoinHotProduct(b *testing.B) {
	svc, productID := newService(b, 1, DefaultTTL)
	var seq atomic.Int64

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		ctx := context.Background()
		for pb.Next() {
			user := "bench-" + strconv.FormatInt(seq.Add(1), 10)
			if _, err := svc.Join(ctx, user, productID); err != nil {
				b.Error(err)
				return
			}
		}
	})
}

func BenchmarkStatusHotProduct(b *testing.B) {
	const waiters = 200
	svc, productID := newService(b, 1, DefaultTTL)
	ctx := context.Background()
	for i := range waiters {
		if _, err := svc.Join(ctx, fmt.Sprintf("bench-w-%04d", i), productID); err != nil {
			b.Fatalf("подготовка: %v", err)
		}
	}
	var seq atomic.Int64

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			user := fmt.Sprintf("bench-w-%04d", seq.Add(1)%waiters)
			if _, err := svc.Status(ctx, user, productID); err != nil {
				b.Error(err)
				return
			}
		}
	})
}

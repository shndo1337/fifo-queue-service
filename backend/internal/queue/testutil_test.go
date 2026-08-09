package queue

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/testcontainers/testcontainers-go"
	tcpostgres "github.com/testcontainers/testcontainers-go/modules/postgres"
	"github.com/testcontainers/testcontainers-go/wait"
)

// Гонки проверяем только на настоящем Postgres: мок не воспроизводит MVCC,
// а корректность захвата держится именно на нём. База поднимается один раз
// на пакет, контейнер на каждый тест превратил бы прогон в минуты.
var (
	sharedPool *pgxpool.Pool
	skipReason string
)

// Postgres берём из TEST_DATABASE_URL, если он уже поднят (compose, сервис
// в CI), иначе поднимаем контейнер сами. Если нет ни того ни другого, тесты
// не притворяются пройденными, а скипаются.
func TestMain(m *testing.M) {
	os.Exit(run(m))
}

func run(m *testing.M) int {
	dsn := os.Getenv("TEST_DATABASE_URL")
	if dsn == "" {
		container, err := tcpostgres.Run(context.Background(), "postgres:16-alpine",
			tcpostgres.WithDatabase("queue_test"),
			tcpostgres.WithUsername("test"),
			tcpostgres.WithPassword("test"),
			testcontainers.WithWaitStrategy(
				wait.ForListeningPort("5432/tcp").WithStartupTimeout(90*time.Second),
			),
		)
		if err != nil {
			skipReason = fmt.Sprintf(
				"нужен Postgres: запусти Docker или задай TEST_DATABASE_URL (%v)", err)
			return m.Run()
		}
		defer func() {
			if err := testcontainers.TerminateContainer(container); err != nil {
				fmt.Fprintf(os.Stderr, "остановка контейнера: %v\n", err)
			}
		}()

		dsn, err = container.ConnectionString(context.Background(), "sslmode=disable")
		if err != nil {
			skipReason = fmt.Sprintf("строка подключения: %v", err)
			return m.Run()
		}
	}

	pool, err := openPool(dsn)
	if err != nil {
		skipReason = err.Error()
		return m.Run()
	}
	defer pool.Close()

	if err := applyMigrations(pool); err != nil {
		skipReason = err.Error()
		return m.Run()
	}
	sharedPool = pool
	return m.Run()
}

func openPool(dsn string) (*pgxpool.Pool, error) {
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, fmt.Errorf("разбор DSN: %w", err)
	}
	// Сотня горутин на маленьком пуле выстроится в очередь за соединением,
	// и никакой конкуренции не выйдет.
	cfg.MaxConns = 30

	pool, err := pgxpool.NewWithConfig(context.Background(), cfg)
	if err != nil {
		return nil, fmt.Errorf("подключение: %w", err)
	}
	if err := pool.Ping(context.Background()); err != nil {
		pool.Close()
		return nil, fmt.Errorf("Postgres недоступен по %s: %w", dsn, err)
	}
	return pool, nil
}

// Накатываем реальные файлы миграций, а не дубль схемы в коде: проверять надо
// ту же схему, что поедет в прод, вместе с индексами.
func applyMigrations(pool *pgxpool.Pool) error {
	ctx := context.Background()
	if _, err := pool.Exec(ctx, `
		DO $$
		DECLARE name text;
		BEGIN
			FOR name IN SELECT tablename FROM pg_tables WHERE schemaname = 'public'
			LOOP
				EXECUTE format('DROP TABLE IF EXISTS public.%I CASCADE', name);
			END LOOP;
		END $$`); err != nil {
		return fmt.Errorf("очистка схемы: %w", err)
	}

	files, err := filepath.Glob(filepath.Join("..", "..", "migrations", "*.sql"))
	if err != nil {
		return fmt.Errorf("поиск миграций: %w", err)
	}
	if len(files) == 0 {
		return fmt.Errorf("миграции не найдены")
	}
	sort.Strings(files)

	for _, path := range files {
		body, err := os.ReadFile(path) //nolint:gosec // путь из глоба по каталогу репозитория
		if err != nil {
			return fmt.Errorf("чтение %s: %w", path, err)
		}
		if _, err := pool.Exec(ctx, string(body)); err != nil {
			return fmt.Errorf("применение %s: %w", filepath.Base(path), err)
		}
	}
	return nil
}

func requirePool(t testing.TB) *pgxpool.Pool {
	t.Helper()
	if skipReason != "" {
		t.Skip(skipReason)
	}
	return sharedPool
}

// Перед каждым тестом чистим базу. Иначе они подтекают друг в друга: тест
// экспирации оставляет живое право с коротким TTL, оно протухает уже во время
// следующего, и глобальный проход воркера засчитывает чужое.
func newService(t testing.TB, slots int, ttl time.Duration) (*Service, string) {
	t.Helper()

	pool := requirePool(t)
	if _, err := pool.Exec(context.Background(), `
		TRUNCATE orders, grants, queue_tickets, product_slots, products
		RESTART IDENTITY CASCADE`); err != nil {
		t.Fatalf("очистка данных: %v", err)
	}

	productID := "p-" + t.Name()
	seedProduct(t, pool, productID, slots)
	return NewService(pool, ttl), productID
}

func seedProduct(t testing.TB, pool *pgxpool.Pool, productID string, slots int) {
	t.Helper()

	ctx := context.Background()
	if _, err := pool.Exec(ctx,
		`INSERT INTO products (id, title, price) VALUES ($1, $2, 100)`,
		productID, "Тестовый лот "+productID,
	); err != nil {
		t.Fatalf("сид товара: %v", err)
	}
	if slots > 0 {
		if _, err := pool.Exec(ctx, `
			INSERT INTO product_slots (product_id, status)
			SELECT $1, 'free' FROM generate_series(1, $2)`, productID, slots,
		); err != nil {
			t.Fatalf("сид экземпляров: %v", err)
		}
	}
}

// Замер инварианта в обход сервиса, прямо в БД.
func countActiveGrants(t testing.TB, productID string) int {
	t.Helper()

	var n int
	if err := requirePool(t).QueryRow(context.Background(),
		`SELECT count(*) FROM grants WHERE product_id = $1 AND status = 'active'`,
		productID).Scan(&n); err != nil {
		t.Fatalf("подсчёт прав: %v", err)
	}
	return n
}

func mustJoin(t testing.TB, svc *Service, userID, productID string) Status {
	t.Helper()

	st, err := svc.Join(context.Background(), userID, productID)
	if err != nil {
		t.Fatalf("Join(%s): %v", userID, err)
	}
	return st
}

func mustStatus(t testing.TB, svc *Service, userID, productID string) Status {
	t.Helper()

	st, err := svc.Status(context.Background(), userID, productID)
	if err != nil {
		t.Fatalf("Status(%s): %v", userID, err)
	}
	return st
}

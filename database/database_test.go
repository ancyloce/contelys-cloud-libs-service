package database_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"

	"github.com/ancyloce/contelys-cloud-libs-service/database"
	"github.com/ancyloce/contelys-cloud-libs-service/internal/pgtest"
	"github.com/ancyloce/contelys-cloud-libs-service/internal/waittest"
	"github.com/ancyloce/contelys-cloud-libs-service/jobqueue"
)

func TestMain(m *testing.M) { pgtest.Main(m) }

// job is a job of River's default queue, which the instance works.
type job struct{}

func (job) Kind() string { return "job" }

func TestAnInstanceThatRunsRiverHoldsAtMostTheBudgetOfConnections(t *testing.T) {
	ctx := context.Background()
	address := pgtest.URL(t)
	config, err := database.PoolConfig(address, database.WithRiver)
	if err != nil {
		t.Fatalf("PoolConfig: %v", err)
	}
	pool, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	if err := jobqueue.Migrate(ctx, pool); err != nil {
		t.Fatalf("Migrate: %v", err)
	}
	workers := river.NewWorkers()
	river.AddWorker(workers, river.WorkFunc(func(context.Context, *river.Job[job]) error { return nil }))
	client, err := jobqueue.New(pool, jobqueue.Options{
		Workers: workers,
		Queues:  map[string]jobqueue.Queue{river.QueueDefault: {Concurrency: 1}},
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := client.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(func() {
		stop, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := client.Stop(stop); err != nil {
			t.Errorf("Stop: %v", err)
		}
	})
	// River's listening connection is open once the database holds a connection that the pool no
	// longer counts.
	waittest.Eventually(t, 20*time.Second, func() bool {
		return pgtest.Connections(t, address) > int(pool.Stat().TotalConns())
	}, "River did not take its listening connection out of the pool")

	// The instance takes every connection that its pool gives, as under its heaviest load.
	var held []*pgxpool.Conn
	defer func() {
		for _, conn := range held {
			conn.Release()
		}
	}()
	for range config.MaxConns {
		acquire, cancel := context.WithTimeout(ctx, 10*time.Second)
		conn, err := pool.Acquire(acquire)
		cancel()
		if err != nil {
			t.Fatalf("Acquire connection %d of %d: %v", len(held)+1, config.MaxConns, err)
		}
		held = append(held, conn)
	}
	acquire, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
	defer cancel()
	if conn, err := pool.Acquire(acquire); !errors.Is(err, context.DeadlineExceeded) {
		if conn != nil {
			conn.Release()
		}
		t.Fatalf("Acquire beyond the pool = %v, want it to wait for a connection until its deadline", err)
	}
	got := pgtest.Connections(t, address)
	if got > database.Budget {
		t.Fatalf("the instance holds %d connections to its database, want at most %d (ADR 0036)", got, database.Budget)
	}
	if got < database.Budget {
		t.Fatalf("the instance holds %d connections with its pool exhausted, want River's listening connection and the pool's to fill the budget of %d",
			got, database.Budget)
	}
}

func TestThePoolHoldsTheWholeBudgetWithoutRiverAndOneConnectionFewerWithIt(t *testing.T) {
	for river, want := range map[database.River]int32{database.WithoutRiver: database.Budget, database.WithRiver: database.Budget - 1} {
		config, err := database.PoolConfig("postgres://identity@db.internal:5432/identity?sslmode=verify-full", river)
		if err != nil {
			t.Fatalf("PoolConfig(river=%t): %v", river, err)
		}
		if config.MaxConns != want {
			t.Errorf("PoolConfig(river=%t).MaxConns = %d, want %d", river, config.MaxConns, want)
		}
	}
}

func TestAnAddressThatSetsThePoolSizeIsRefusedWithoutRepeatingIt(t *testing.T) {
	for _, address := range []string{
		"postgres://identity:s3cret@db.internal:5432/identity?sslmode=verify-full&pool_max_conns=20",
		"host=db.internal user=identity password=s3cret dbname=identity pool_max_conns=20",
	} {
		_, err := database.PoolConfig(address, database.WithRiver)
		if err == nil {
			t.Fatalf("PoolConfig accepted an address that sets pool_max_conns: %s", address)
		}
		if !strings.Contains(err.Error(), "pool_max_conns") {
			t.Errorf("the error %q does not name pool_max_conns", err)
		}
		for _, part := range []string{"db.internal", "s3cret"} {
			if strings.Contains(err.Error(), part) {
				t.Errorf("the error %q repeats the address", err)
			}
		}
	}
	if _, err := database.PoolConfig("postgres://identity:s3cret@db.internal:port/identity", database.WithoutRiver); err == nil ||
		strings.Contains(err.Error(), "s3cret") || strings.Contains(err.Error(), "db.internal") {
		t.Errorf("PoolConfig of an address that cannot be parsed = %v, want an error that does not repeat it", err)
	}
}

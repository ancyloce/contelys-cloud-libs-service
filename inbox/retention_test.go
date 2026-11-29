package inbox_test

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"

	"github.com/ancyloce/contelys-cloud-libs-service/inbox"
	"github.com/ancyloce/contelys-cloud-libs-service/internal/waittest"
	"github.com/ancyloce/contelys-cloud-libs-service/jobqueue"
)

func TestTheInboxForgetsAnEventIdentifierOnlyOnceItsRetentionHasPassed(t *testing.T) {
	if inbox.Retention != 8*24*time.Hour {
		t.Errorf("Retention = %s, want the 8 days of ADR 0029", inbox.Retention)
	}
	pool := newDatabase(t)
	k := newKafka(t, 1)
	ctx := context.Background()
	issued, second, third := newEvent(invitation, "issued"), newEvent(invitation, "second"), newEvent(invitation, "third")
	var got handled
	run(t, pool, k.options(), func(_ context.Context, e inbox.Event) (inbox.Effect, error) {
		got.add(e)
		return record(e), nil
	})
	k.publish(t, issued.record())
	waittest.Eventually(t, 10*time.Second, func() bool { return len(effects(t, pool)) == 1 }, "the effect never committed")

	// The removal of the identifiers older than the retention leaves a younger one.
	if err := inbox.Purge(ctx, pool, inbox.Retention); err != nil {
		t.Fatalf("Purge: %v", err)
	}
	k.publish(t, issued.record(), second.record())
	waittest.Eventually(t, 10*time.Second, func() bool { return len(effects(t, pool)) == 2 }, "the next effect never committed")
	if ids := got.ids(); !slices.Equal(ids, []string{issued.id, second.id}) {
		t.Fatalf("handed over = %v, want the repeat recognized while its identifier is kept", ids)
	}

	// Once the retention has passed, the identifier is removed and the event is new again.
	if err := inbox.Purge(ctx, pool, 0); err != nil {
		t.Fatalf("Purge: %v", err)
	}
	k.publish(t, issued.record(), third.record())
	waittest.Eventually(t, 10*time.Second, func() bool { return len(effects(t, pool)) == 4 }, "the effects after the removal never committed")
	if ids := got.ids(); !slices.Equal(ids, []string{issued.id, second.id, issued.id, third.id}) {
		t.Errorf("handed over = %v, want the event handed over again once its identifier was removed", ids)
	}
}

func TestThePeriodicJobRemovesTheIdentifiersOlderThanTheRetention(t *testing.T) {
	pool := newDatabase(t)
	k := newKafka(t, 1)
	ctx := context.Background()
	run(t, pool, k.options(), func(_ context.Context, e inbox.Event) (inbox.Effect, error) {
		return record(e), nil
	})
	k.publish(t, newEvent(invitation, "issued").record())
	waittest.Eventually(t, 10*time.Second, func() bool { return identifiers(t, pool) == 1 }, "the event identifier never committed")

	if err := jobqueue.Migrate(ctx, pool); err != nil {
		t.Fatalf("jobqueue.Migrate: %v", err)
	}
	workers := river.NewWorkers()
	// The job removes the identifiers of any age, so that the identifier need not wait 8 days.
	purging := inbox.PurgingAfter(workers, pool, 0)
	client, err := jobqueue.New(pool, jobqueue.Options{
		Workers:  workers,
		Queues:   map[string]jobqueue.Queue{river.QueueDefault: {Concurrency: 1}},
		Periodic: []jobqueue.Periodic{purging},
	})
	if err != nil {
		t.Fatalf("jobqueue.New: %v", err)
	}
	if err := client.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(func() { _ = client.Stop(context.Background()) })

	waittest.Eventually(t, 15*time.Second, func() bool { return identifiers(t, pool) == 0 }, "the periodic job never removed the identifier")
}

// identifiers counts the inbox's event identifiers.
func identifiers(t *testing.T, pool *pgxpool.Pool) int {
	t.Helper()
	var n int
	if err := pool.QueryRow(context.Background(), "SELECT count(*) FROM inbox").Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

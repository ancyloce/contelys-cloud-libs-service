package inbox

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"

	"github.com/ancyloce/contelys-cloud-libs-service/jobqueue"
)

const (
	// Retention is how long the inbox keeps an event identifier: 8 days, longer than a replay of
	// a topic with the default retention of 7 days (ADR 0029). The job of Purging removes an
	// identifier within purgeEvery after.
	Retention = 8 * 24 * time.Hour
	// purgeEvery is the time between two runs of the job of Purging.
	purgeEvery = time.Hour
)

// Purge removes from the inbox every event identifier received more than age ago, of every
// subscription, by the database's clock, which also dates each identifier. After it, a replayed
// event with a removed identifier is handed over again.
func Purge(ctx context.Context, pool *pgxpool.Pool, age time.Duration) error {
	_, err := pool.Exec(ctx, "DELETE FROM inbox WHERE received_at < now() - make_interval(secs => $1)", age.Seconds())
	if err != nil {
		return fmt.Errorf("inbox: %w", err)
	}
	return nil
}

// purgeArgs is the job that removes the identifiers older than Retention.
type purgeArgs struct{}

func (purgeArgs) Kind() string { return "inbox_purge" }

// Purging adds the worker of the job that removes the identifiers older than Retention to
// workers, and returns the job as a periodic job of every purgeEvery, which the domain service
// lists in jobqueue.Options.Periodic, so that one instance at a time removes them. It runs in
// River's default queue, which the domain service lists in jobqueue.Options.Queues, as
// jobqueue.New requires. A domain service calls it once, whatever its number of subscriptions,
// since the job removes the identifiers of every subscription and River refuses a second worker
// of its kind. Without it, the inbox keeps every identifier.
func Purging(workers *river.Workers, pool *pgxpool.Pool) jobqueue.Periodic {
	return purging(workers, pool, Retention)
}

// purging is Purging for the identifiers older than age.
func purging(workers *river.Workers, pool *pgxpool.Pool, age time.Duration) jobqueue.Periodic {
	river.AddWorker(workers, river.WorkFunc(func(ctx context.Context, _ *river.Job[purgeArgs]) error {
		return Purge(ctx, pool, age)
	}))
	return jobqueue.Periodic{Every: purgeEvery, Args: purgeArgs{}}
}

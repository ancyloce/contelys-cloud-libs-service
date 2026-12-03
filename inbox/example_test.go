package inbox_test

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"

	"github.com/ancyloce/contelys-cloud-libs-service/inbox"
	"github.com/ancyloce/contelys-cloud-libs-service/jobqueue"
)

// sendJob is the job that sends one notification, in a queue of its own.
type sendJob struct {
	Notification string `json:"notification"`
}

func (sendJob) Kind() string { return "send" }

func (sendJob) InsertOpts() river.InsertOpts { return river.InsertOpts{Queue: "send"} }

// A domain service that consumes an event family, as Notifications consumes Organization Access's
// to email an invited person (its ticket 06). The handler skips the family's other events, decodes
// InvitationIssued and asks a neighbour, outside any transaction. Its effect commits the
// notification and its send job with the inbox marker. The composition root migrates the inbox and
// River's tables, runs the job that removes old event identifiers, and runs one consumer for each
// subscription.
func ExampleNew() {
	var (
		pool    *pgxpool.Pool
		brokers []string
		ctx     = context.Background()
	)
	_ = inbox.Migrate(ctx, pool) // with the domain service's other migrations
	_ = jobqueue.Migrate(ctx, pool)

	workers := river.NewWorkers() // with the worker of sendJob
	jobs, _ := jobqueue.New(pool, jobqueue.Options{
		Workers:  workers,
		Queues:   map[string]jobqueue.Queue{river.QueueDefault: {Concurrency: 1}, "send": {Concurrency: 4}},
		Periodic: []jobqueue.Periodic{inbox.Purging(workers, pool)},
	})

	invitations, _ := inbox.New(pool, inbox.Options{
		Subscriber: "notifications", Subscription: "invitations", Topic: "organization-access.organization",
		Brokers: brokers, Backoff: time.Second,
	}, func(ctx context.Context, e inbox.Event) (inbox.Effect, error) {
		if e.Type != "contelys.organization_access.v1.InvitationIssued" {
			return nil, nil // the family's other events, skipped with their inbox marker
		}
		// … proto.Unmarshal of e.Value as InvitationIssued, whose failure wraps ErrUndecodable.
		if len(e.Value) == 0 {
			return nil, fmt.Errorf("%w: an empty InvitationIssued", inbox.ErrUndecodable)
		}
		// … lookUpInvitation through Organization Access's client, with a workload token.
		return func(ctx context.Context, tx pgx.Tx) error {
			// … the notification and its notification delivery, in tx; then its send job.
			_, err := jobs.InsertTx(ctx, tx, sendJob{Notification: "…"}, nil)
			return err
		}, nil
	})

	_ = jobs.Start(ctx)
	go invitations.Run(ctx)
}

// A handler that says that it accepted an event only once the event's effect has committed, as
// Notifications logs an accepted notification (its ticket 17). Of two consumers that race for one
// event, only the one that commits its marker logs it; a failed effect or commit logs nothing.
func ExampleAfterCommit() {
	var logger *slog.Logger
	handle := func(ctx context.Context, e inbox.Event) (inbox.Effect, error) {
		inbox.AfterCommit(ctx, func(ctx context.Context) {
			logger.InfoContext(ctx, "a notification was accepted", "event", e.ID)
		})
		return func(ctx context.Context, tx pgx.Tx) error {
			// … the notification and its send job, in tx.
			return nil
		}, nil
	}
	_ = inbox.Handler(handle)
}

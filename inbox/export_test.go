package inbox

import (
	"testing"
	"time"
)

// PurgingAfter is Purging for the identifiers older than an age of the test's, so that an
// identifier is old enough without waiting 8 days.
var PurgingAfter = purging

// AfterCommitWithin gives the functions that AfterCommit registers the time d instead of 5 s until
// the test ends, so that a test sees a function overrun its time without waiting 5 s. A consumer
// reads it when it starts a function, so the test sets it before it runs one.
func AfterCommitWithin(t *testing.T, d time.Duration) {
	previous := afterCommitTimeout
	afterCommitTimeout = d
	t.Cleanup(func() { afterCommitTimeout = previous })
}

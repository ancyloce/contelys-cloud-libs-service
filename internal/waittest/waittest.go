// Package waittest waits in the tests of a library package for what happens in the background, such
// as a record that a consumer commits or a token that a holder renews. Only tests import it.
package waittest

import (
	"testing"
	"time"
)

// poll is the time between two checks.
const poll = 5 * time.Millisecond

// Eventually waits until done holds, for at most timeout, and fails the test with what otherwise.
func Eventually(t testing.TB, timeout time.Duration, done func() bool, what string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for !done() {
		if time.Now().After(deadline) {
			t.Fatal(what)
		}
		time.Sleep(poll)
	}
}

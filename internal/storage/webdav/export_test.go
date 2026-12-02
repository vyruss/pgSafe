package webdav

import "time"

// Attempts is how many times a request is sent before its failure is
// returned.
const Attempts = attempts

// RetryLimit is the largest upload Put holds in memory to send again.
const RetryLimit = retryLimit

// SetTimings replaces b's stall timeout and first retry delay, so tests of
// stalls and retries run in milliseconds.
func SetTimings(b *Backend, stall, retryDelay time.Duration) {
	b.client = newClient(stall)
	b.retryDelay = retryDelay
}

package v0

import "time"

// zeroTime returns the Go zero time, used to fabricate a non-nil default
// timestamp getter that mirrors generated protobuf semantics.
func zeroTime() time.Time { return time.Time{} }

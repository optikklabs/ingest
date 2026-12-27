package otlp

import "math"

// ValidTimestamp requires a present OTLP timestamp representable as signed Unix nanoseconds.
func ValidTimestamp(ns uint64) bool { return ns > 0 && ns <= math.MaxInt64 }

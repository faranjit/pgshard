package audit

import (
	"time"

	"go.opentelemetry.io/otel/trace"
)

const (
	DecisionAllow  = "allow"
	DecisionDeny   = "deny"
	DecisionReject = "reject"

	RouteNone    = "none"
	RouteKeyed   = "keyed"
	RouteScatter = "scatter"
)

// Record is one decision.
type Record struct {
	Conn        uint64
	Agent       string
	Op          string
	Tables      []string
	Shards      []string
	Route       string
	Decision    string
	Reason      string
	SQLState    string
	Timestamp   time.Time
	Duration    time.Duration
	Rows        int
	SQL         string
	Fingerprint string
	// SpanContext is the query's parent span.
	SpanContext trace.SpanContext
}

// Outcome is what handleQuery cannot see in the error executeOn returns.
// An empty SQLState means the shard accepted the query.
type Outcome struct {
	SQLState string
	Reason   string
	Rows     int
}

func orEmpty(s []string) []string {
	if s == nil {
		return []string{}
	}
	return s
}

package scatter

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"os"
	"sort"
	"sync"
	"time"

	"github.com/faranjit/pgshard/internal/audit"
	"github.com/faranjit/pgshard/internal/config"
	"github.com/faranjit/pgshard/internal/protocol"
	"github.com/faranjit/pgshard/internal/query"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
)

type shardResultKind string

const (
	ok           shardResultKind = "ok"
	unavailable  shardResultKind = "unavailable"
	timeout      shardResultKind = "timeout"
	canceled     shardResultKind = "canceled"
	backendError shardResultKind = "backend_error"
)

type Request struct {
	ConnID  uint64
	Shards  []config.ShardConfig
	Startup []byte
	Query   *protocol.Message
	Client  io.Writer
	Sort    []query.SortKey
	Limit   int64
}

type shardResult struct {
	name   string
	msgs   []*protocol.Message
	err    error
	errMsg *protocol.Message
	kind   shardResultKind
}

type merged struct {
	desc *protocol.Message
	rows []*protocol.Message
	tag  string
}

// Execute runs the same query on every shard, buffers each response, then
// writes one merged result. Buffering means a shard ErrorResponse can fail
// the whole query before any row reaches the client. Streaming is 3.2 / 3.3.
func Execute(ctx context.Context, req Request) (audit.Outcome, error) {
	results := gather(ctx, req)
	_, span := otel.Tracer("pgshard").Start(ctx, "merge")
	merged, err := merge(results, req.Sort, req.Limit)
	if err != nil {
		spanEnd(span, "", "error")
		return outcomeFrom(err), writeFail(req.Client, err)
	}
	spanEnd(span, "", "ok")

	n, err := protocol.RowCount(merged.tag)
	if err != nil {
		return audit.Outcome{
			SQLState: protocol.SQLStateFeatureNotSupported,
			Reason:   err.Error(),
		}, writeFail(req.Client, err)
	}
	return audit.Outcome{Rows: int(n)}, writeMerged(req.Client, merged)
}

func gather(parent context.Context, req Request) []shardResult {
	ctx, cancel := context.WithCancel(parent)
	defer cancel()
	limit := timeoutOf(ctx)

	results := make([]shardResult, len(req.Shards))
	var wg sync.WaitGroup
	for i, shard := range req.Shards {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r := queryShard(ctx, req, shard, limit)
			results[i] = r
			if r.err != nil || r.errMsg != nil {
				cancel()
			}
		}()
	}
	wg.Wait()
	return results
}

func queryShard(ctx context.Context, req Request, shard config.ShardConfig, limit time.Duration) shardResult {
	out := shardResult{name: shard.Name}
	tracer := otel.Tracer("pgshard")

	dialCtx, span := tracer.Start(ctx, "dial")
	backend, err := (&net.Dialer{}).DialContext(dialCtx, "tcp", shard.Addr)
	if err != nil {
		spanEnd(span, shard.Name, endReason(ctx))
		return failIO(ctx, req, shard, err, limit)
	}
	spanEnd(span, shard.Name, "ok")
	defer backend.Close()

	// Closing the conn is what unblocks ReadMessage when a sibling fails
	// or the query timeout fires. net.Conn reads do not watch ctx.
	stop := context.AfterFunc(ctx, func() {
		backend.Close()
	})
	defer stop()

	if deadline, ok := ctx.Deadline(); ok {
		backend.SetDeadline(deadline)
	}

	_, span = tracer.Start(ctx, "startup")
	if _, err := backend.Write(req.Startup); err != nil {
		spanEnd(span, shard.Name, endReason(ctx))
		return failIO(ctx, req, shard, err, limit)
	}
	rejection, err := protocol.DrainUntilReady(backend)
	if err != nil {
		spanEnd(span, shard.Name, endReason(ctx))
		return failIO(ctx, req, shard, err, limit)
	}
	if rejection != nil {
		spanEnd(span, shard.Name, "error")
		debugf("conn=%d shard=%s rejected startup", req.ConnID, shard.Name)
		return shardResult{name: shard.Name, errMsg: rejection, kind: backendError}
	}
	spanEnd(span, shard.Name, "ok")

	_, span = tracer.Start(ctx, "query")
	if err := protocol.WriteMessage(backend, req.Query); err != nil {
		spanEnd(span, shard.Name, endReason(ctx))
		return failIO(ctx, req, shard, err, limit)
	}

	for {
		msg, err := protocol.ReadMessage(backend)
		if err != nil {
			spanEnd(span, shard.Name, endReason(ctx))
			return failIO(ctx, req, shard, err, limit)
		}
		switch msg.Type {
		case protocol.MsgReadyForQuery:
			spanEnd(span, shard.Name, "ok")
			out.kind = ok
			return out
		case protocol.MsgErrorResponse:
			spanEnd(span, shard.Name, "error")
			out.errMsg = msg
			out.kind = backendError
			return out
		case protocol.MsgNoticeResponse:
			continue
		default:
			out.msgs = append(out.msgs, msg)
		}
	}
}

func failIO(ctx context.Context, req Request, shard config.ShardConfig, err error, limit time.Duration) shardResult {
	debugf("conn=%d shard=%s error=%v", req.ConnID, shard.Name, err)
	kind, wrapped := classifyIO(ctx, shard.Name, err, limit)
	return shardResult{name: shard.Name, kind: kind, err: wrapped}
}

func timeoutOf(ctx context.Context) time.Duration {
	deadline, ok := ctx.Deadline()
	if !ok {
		return 0
	}
	d := time.Until(deadline)
	if d < 0 {
		return 0
	}
	return d.Round(time.Millisecond)
}

func classifyIO(ctx context.Context, name string, err error, d time.Duration) (shardResultKind, error) {
	timedOut := errors.Is(ctx.Err(), context.DeadlineExceeded)
	if !timedOut {
		// SetDeadline can unblock the read before the context timer fires.
		var ne net.Error
		timedOut = errors.As(err, &ne) && ne.Timeout()
	}
	if timedOut {
		return timeout, fmt.Errorf("shard %s timed out after %s", name, d)
	}
	if errors.Is(ctx.Err(), context.Canceled) {
		return canceled, fmt.Errorf("shard %s was canceled", name)
	}
	return unavailable, fmt.Errorf("shard %s is unavailable", name)
}

func merge(results []shardResult, sortKeys []query.SortKey, limit int64) (*merged, error) {
	if err := mergeCause(results); err != nil {
		return nil, err
	}

	out := &merged{}
	var fields []protocol.Field
	var rows int64

	for _, r := range results {
		var sawDesc, sawComplete bool
		for _, msg := range r.msgs {
			switch msg.Type {
			case protocol.MsgRowDescription:
				got, err := protocol.ParseFields(msg)
				if err != nil {
					return nil, failError{code: protocol.SQLStateFeatureNotSupported, message: err.Error()}
				}
				if fields == nil {
					fields = got
					out.desc = msg
				} else if !protocol.SameSchema(fields, got) {
					return nil, failError{
						code:    protocol.SQLStateFeatureNotSupported,
						message: fmt.Sprintf("shard %s returned a different schema", r.name),
					}
				}
				sawDesc = true
			case protocol.MsgDataRow:
				out.rows = append(out.rows, msg)
			case protocol.MsgCommandComplete:
				n, err := protocol.RowCount(protocol.CommandTag(msg))
				if err != nil {
					return nil, failError{code: protocol.SQLStateFeatureNotSupported, message: err.Error()}
				}
				rows += n
				sawComplete = true
			}
		}
		if !sawDesc || !sawComplete {
			return nil, failError{
				code:    protocol.SQLStateFeatureNotSupported,
				message: fmt.Sprintf("shard %s returned an incomplete result", r.name),
			}
		}
	}

	if len(sortKeys) > 0 {
		ordered, err := orderRows(out.rows, fields, sortKeys)
		if err != nil {
			return nil, err
		}
		out.rows = ordered
	}

	out.tag = fmt.Sprintf("SELECT %d", rows)
	if limit >= 0 && int64(len(out.rows)) > limit {
		out.rows = out.rows[:limit]
		out.tag = fmt.Sprintf("SELECT %d", len(out.rows))
	}
	return out, nil
}

func mergeCause(results []shardResult) error {
	var backend, connFail, onlyCanceled *shardResult
	for i := range results {
		r := &results[i]
		switch r.kind {
		case backendError:
			if backend == nil {
				backend = r
			}
		case unavailable, timeout:
			if connFail == nil {
				connFail = r
			}
		case canceled:
			if onlyCanceled == nil {
				onlyCanceled = r
			}
		}
	}

	if backend != nil {
		if backend.errMsg != nil {
			return failError{backend: backend.errMsg}
		}
		return failError{code: protocol.SQLStateConnectionFailure, message: backend.err.Error()}
	}
	if connFail != nil {
		code := protocol.SQLStateConnectionFailure
		if connFail.kind == timeout {
			code = protocol.SQLStateQueryCanceled
		}
		return failError{code: code, message: connFail.err.Error()}
	}
	if onlyCanceled != nil {
		return failError{code: protocol.SQLStateQueryCanceled, message: onlyCanceled.err.Error()}
	}
	return nil
}

func orderRows(rows []*protocol.Message, fields []protocol.Field, keys []query.SortKey) ([]*protocol.Message, error) {
	indexes := make([]int, len(keys))
	for i, key := range keys {
		found := -1
		for j, field := range fields {
			if field.Name == key.Column {
				found = j
				break
			}
		}

		if found == -1 {
			return nil, failError{
				code:    protocol.SQLStateFeatureNotSupported,
				message: fmt.Sprintf("ORDER BY %s must be in the select list", key.Column),
			}
		}

		indexes[i] = found
	}

	type keyed struct {
		msg  *protocol.Message
		vals []sortValue
	}

	decoded := make([]keyed, len(rows))
	for i, row := range rows {
		cols, err := protocol.ParseDataRow(row)
		if err != nil {
			return nil, failError{code: protocol.SQLStateFeatureNotSupported, message: err.Error()}
		}

		vals := make([]sortValue, len(keys))
		for k, idx := range indexes {
			if idx >= len(cols) {
				return nil, failError{code: protocol.SQLStateFeatureNotSupported, message: "sort column is missing from the row"}
			}

			val, err := decodeSortValue(cols[idx], fields[idx].TypeOID)
			if err != nil {
				return nil, failError{code: protocol.SQLStateFeatureNotSupported, message: err.Error()}
			}

			vals[k] = val
		}

		decoded[i] = keyed{msg: row, vals: vals}
	}

	sort.SliceStable(decoded, func(i, j int) bool {
		return lessKeys(decoded[i].vals, decoded[j].vals, keys)
	})

	out := make([]*protocol.Message, len(decoded))
	for i := range decoded {
		out[i] = decoded[i].msg
	}

	return out, nil
}

// lessKeys reports whether a comes before b. Equal keys return false so
// SliceStable keeps the earlier shard's row.
func lessKeys(a, b []sortValue, keys []query.SortKey) bool {
	for i := range keys {
		cmp := compareSortValues(a[i], b[i], keys[i].Desc, keys[i].NullsFirst)
		if cmp != 0 {
			return cmp < 0
		}
	}
	return false
}

type failError struct {
	code    string
	message string
	backend *protocol.Message
}

func (e failError) Error() string {
	if e.message != "" {
		return e.message
	}
	return "shard query failed"
}

func writeFail(client io.Writer, err error) error {
	var fe failError
	if !errors.As(err, &fe) {
		fe = failError{code: protocol.SQLStateFeatureNotSupported, message: err.Error()}
	}

	msg := fe.backend
	if msg == nil {
		msg = protocol.ErrorResponse(fe.code, fe.message)
	}
	if err := protocol.WriteMessage(client, msg); err != nil {
		return err
	}
	return protocol.WriteMessage(client, protocol.ReadyForQuery(protocol.TxIdle))
}

func writeMerged(client io.Writer, m *merged) error {
	if err := protocol.WriteMessage(client, m.desc); err != nil {
		return err
	}
	for _, row := range m.rows {
		if err := protocol.WriteMessage(client, row); err != nil {
			return err
		}
	}
	if err := protocol.WriteMessage(client, protocol.CommandComplete(m.tag)); err != nil {
		return err
	}
	return protocol.WriteMessage(client, protocol.ReadyForQuery(protocol.TxIdle))
}

func outcomeFrom(err error) audit.Outcome {
	var fe failError
	if !errors.As(err, &fe) {
		return audit.Outcome{
			SQLState: protocol.SQLStateFeatureNotSupported,
			Reason:   err.Error(),
		}
	}

	if fe.message == "" {
		// The backend message can carry literals, so only its SQLSTATE is
		// recorded. The reason stays fixed text.
		out := audit.Outcome{Reason: fe.Error()}
		if fe.backend != nil {
			out.SQLState = protocol.ErrorCode(fe.backend)
		}
		return out
	}

	return audit.Outcome{SQLState: fe.code, Reason: fe.message}
}

func spanEnd(span trace.Span, shard, end string) {
	if shard != "" {
		span.SetAttributes(attribute.String("shard", shard))
	}
	span.SetAttributes(attribute.String("end", end))
	// A canceled sibling did not fail: the proxy canceled it, so it stays Unset and the
	// trace points at the shard that broke. The description is the fixed `end` value, never
	// backend text.
	switch end {
	case "ok":
		span.SetStatus(codes.Ok, "")
	case "error", "timeout":
		span.SetStatus(codes.Error, end)
	}
	span.End()
}

func endReason(ctx context.Context) string {
	switch ctx.Err() {
	case context.DeadlineExceeded:
		return "timeout"
	case context.Canceled:
		return "canceled"
	default:
		return "error"
	}
}

// debugf is the local text log. It stays off the audit channel.
// PGSHARD_DEBUG=1 turns it on. Anything else, including unset, stays quiet.
func debugf(format string, args ...any) {
	if os.Getenv("PGSHARD_DEBUG") != "1" {
		return
	}
	log.Printf(format, args...)
}

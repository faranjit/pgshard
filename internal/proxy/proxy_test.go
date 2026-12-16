package proxy

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/faranjit/pgshard/internal/agent"
	"github.com/faranjit/pgshard/internal/audit"
	"github.com/faranjit/pgshard/internal/config"
	"github.com/faranjit/pgshard/internal/policy"
	"github.com/faranjit/pgshard/internal/protocol"
	"github.com/faranjit/pgshard/internal/query"
	"github.com/faranjit/pgshard/internal/router"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/log/noop"
	sdklog "go.opentelemetry.io/otel/sdk/log"
	"go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

// startSession runs a proxy session against shardAddr and returns the client end.
func startSession(t *testing.T, shardAddr string) net.Conn {
	return startSessionTimeout(t, shardAddr, 5*time.Second)
}

func startSessionTimeout(t *testing.T, shardAddr string, timeout time.Duration) net.Conn {
	t.Helper()

	cfg := &config.Config{
		ShardKey:     "id",
		QueryTimeout: timeout,
		Shards:       []config.ShardConfig{{Name: "shard0", Addr: shardAddr}},
	}
	p := New(cfg, router.New("id", 1), policy.New(nil), audit.New(noop.NewLoggerProvider()))
	return startSessionWith(t, p)
}

// startSessionWith runs a session on p and returns the client end, after startup.
func startSessionWith(t *testing.T, p *Proxy) net.Conn {
	t.Helper()

	client, server := net.Pipe()
	t.Cleanup(func() { client.Close() })
	go p.handleClient(server)

	clientStartup(t, client)
	return client
}

// clientStartup sends a StartupMessage for user=test on c and reads the
// reply up to ReadyForQuery.
func clientStartup(t *testing.T, c net.Conn) {
	t.Helper()

	c.SetDeadline(time.Now().Add(5 * time.Second))

	// StartupMessage: length, version 3.0, user=test, terminator.
	var body bytes.Buffer
	binary.Write(&body, binary.BigEndian, int32(protocol.ProtocolV30))
	body.WriteString("user\x00test\x00\x00")
	startup := make([]byte, 4, 4+body.Len())
	binary.BigEndian.PutUint32(startup, uint32(4+body.Len()))

	if _, err := c.Write(append(startup, body.Bytes()...)); err != nil {
		t.Fatal(err)
	}

	expectTypes(t, c, protocol.MsgAuthentication, protocol.MsgReadyForQuery)
}

// serveProxy runs p.Serve on 127.0.0.1:0. It returns the address, a cancel
// func that starts shutdown, and a channel that gets Serve's result.
// Cleanup cancels too and waits for Serve, so no test leaves it running.
func serveProxy(t *testing.T, p *Proxy) (string, context.CancelFunc, <-chan error) {
	t.Helper()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		done <- p.Serve(ctx, ln)
	}()

	t.Cleanup(func() {
		cancel()
		select {
		case <-stopped:
		case <-time.After(5 * time.Second):
			t.Error("Serve did not return after cancel")
		}
	})

	return ln.Addr().String(), cancel, done
}

// testProxy builds a proxy with one shard at shardAddr, no policy and no audit export.
func testProxy(shardAddr string, timeout time.Duration) *Proxy {
	cfg := &config.Config{
		ShardKey:     "id",
		QueryTimeout: timeout,
		Shards:       []config.ShardConfig{{Name: "shard0", Addr: shardAddr}},
	}
	return New(cfg, router.New("id", 1), policy.New(nil), audit.New(noop.NewLoggerProvider()))
}

// dialProxy connects to addr over TCP and runs startup.
func dialProxy(t *testing.T, addr string) net.Conn {
	t.Helper()
	c, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	clientStartup(t, c)
	return c
}

// expectAdminShutdown reads a FATAL 57P01 and then the end of the stream.
// That is what Postgres sends on fast shutdown before it closes the socket.
func expectAdminShutdown(t *testing.T, c net.Conn) {
	t.Helper()
	msgs := expectTypes(t, c, protocol.MsgErrorResponse)
	if code := protocol.ErrorCode(msgs[0]); code != protocol.SQLStateAdminShutdown {
		t.Fatalf("sqlstate = %q, want %q", code, protocol.SQLStateAdminShutdown)
	}
	if !bytes.Contains(msgs[0].Payload, []byte("VFATAL\x00")) {
		t.Fatalf("severity is not FATAL: %q", msgs[0].Payload)
	}
	if msg, err := protocol.ReadMessage(c); !errors.Is(err, io.EOF) {
		t.Fatalf("after 57P01: got %v, err %v, want EOF", msg, err)
	}
}

// waitConns waits until p tracks n open client conns. net.Dial returns once the kernel has finished the handshake,
// which can be before Accept, so a test that cancels right after dialing would race the accept loop.
func waitConns(t *testing.T, p *Proxy, n int) {
	t.Helper()
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		p.mu.Lock()
		got := len(p.conns)
		p.mu.Unlock()
		if got == n {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("proxy never had %d open conns", n)
}

// slowShard accepts one connection, completes startup, and answers the first query after delay.
// arrived is closed when the query reaches the shard, so a test can start shutdown while that query is in flight.
func slowShard(t *testing.T, delay time.Duration) (string, <-chan struct{}) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })

	arrived := make(chan struct{})
	go func() {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		if _, err := protocol.ReadStartup(conn); err != nil {
			return
		}
		protocol.WriteMessage(conn, protocol.AuthenticationOk())
		protocol.WriteMessage(conn, protocol.ReadyForQuery(protocol.TxIdle))
		if _, err := protocol.ReadMessage(conn); err != nil {
			return
		}
		close(arrived)
		time.Sleep(delay)
		protocol.WriteMessage(conn, protocol.CommandComplete("SELECT 0"))
		protocol.WriteMessage(conn, protocol.ReadyForQuery(protocol.TxIdle))
	}()
	return ln.Addr().String(), arrived
}

// waitServe waits for Serve to return nil within d.
func waitServe(t *testing.T, done <-chan error, d time.Duration) {
	t.Helper()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Serve returned %v, want nil", err)
		}
	case <-time.After(d):
		t.Fatalf("Serve did not return within %s", d)
	}
}

func sendQuery(t *testing.T, c net.Conn, sql string) {
	t.Helper()
	msg := &protocol.Message{Type: protocol.MsgQuery, Payload: []byte(sql + "\x00")}
	if err := protocol.WriteMessage(c, msg); err != nil {
		t.Fatal(err)
	}
}

func expectTypes(t *testing.T, c net.Conn, want ...byte) []*protocol.Message {
	t.Helper()
	var got []*protocol.Message
	for _, w := range want {
		msg, err := protocol.ReadMessage(c)
		if err != nil {
			t.Fatalf("waiting for %q: %v", w, err)
		}
		if msg.Type != w {
			t.Fatalf("got %q, want %q", msg.Type, w)
		}
		got = append(got, msg)
	}
	return got
}

// waitRecord waits for audit record i. handleQuery sends the reply before it
// writes the record, so the record can lag the client a little.
func waitRecord(t *testing.T, exp *memExporter, i int) sdklog.Record {
	t.Helper()
	deadline := time.Now().Add(time.Second)

	for time.Now().Before(deadline) {
		if rec, ok := exp.record(i); ok {
			return rec
		}
		time.Sleep(10 * time.Millisecond)
	}

	t.Fatalf("no audit record %d exported", i)

	return sdklog.Record{}
}

// A dead shard must produce an error, and the session must stay usable.
func TestDeadShardKeepsSessionOpen(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	ln.Close() // nothing listens here now

	c := startSession(t, addr)

	for range 2 {
		sendQuery(t, c, "SELECT * FROM users WHERE id = 1")
		msgs := expectTypes(t, c, protocol.MsgErrorResponse, protocol.MsgReadyForQuery)
		if !bytes.Contains(msgs[0].Payload, []byte(protocol.SQLStateConnectionFailure)) {
			t.Errorf("error does not carry %s: %q", protocol.SQLStateConnectionFailure, msgs[0].Payload)
		}
	}
}

// Serve accepts a client on a real listener, and returns once ctx is canceled.
// The drain tests build on this path.
func TestServeReturnsOnCancel(t *testing.T) {
	cfg := &config.Config{
		ShardKey:     "id",
		QueryTimeout: 5 * time.Second,
		Shards: []config.ShardConfig{
			{
				Name: "shard0",
				Addr: "127.0.0.1:1",
			},
		},
	}
	p := New(cfg, router.New("id", 1), policy.New(nil), audit.New(noop.NewLoggerProvider()))
	addr, cancel, done := serveProxy(t, p)

	c, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		c.Close()
	})

	clientStartup(t, c)

	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Serve returned %v, want nil", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Serve did not return after cancel")
	}
}

// An idle session at shutdown gets FATAL 57P01, as from Postgres fast shutdown, so the client knows to reconnect.
// Before the drain, the socket just closed with no message.
func TestShutdownIdleSessionGetsAdminShutdown(t *testing.T) {
	p := testProxy("127.0.0.1:1", 5*time.Second)
	addr, cancel, done := serveProxy(t, p)
	c := dialProxy(t, addr)

	cancel()
	expectAdminShutdown(t, c)
	waitServe(t, done, time.Second)
}

// A query in flight at shutdown finishes: the client gets the result and ReadyForQuery, and only then FATAL 57P01.
// The shard's delay is well under query_timeout, so a timeout cannot be what ends the query.
func TestShutdownFinishesQueryInFlight(t *testing.T) {
	shard, arrived := slowShard(t, 300*time.Millisecond)
	p := testProxy(shard, 5*time.Second)
	addr, cancel, done := serveProxy(t, p)
	c := dialProxy(t, addr)

	sendQuery(t, c, "SELECT * FROM users WHERE id = 1")
	select {
	case <-arrived:
	case <-time.After(5 * time.Second):
		t.Fatal("query never reached the shard")
	}
	cancel()

	expectTypes(t, c, protocol.MsgCommandComplete, protocol.MsgReadyForQuery)
	expectAdminShutdown(t, c)
	waitServe(t, done, time.Second)
}

// A conn that never sent a startup message ends at shutdown and does not hold Serve open.
// A FATAL before the close is allowed; only the close is checked.
func TestShutdownConnWithoutStartupEnds(t *testing.T) {
	p := testProxy("127.0.0.1:1", 5*time.Second)
	addr, cancel, done := serveProxy(t, p)

	c, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	waitConns(t, p, 1)

	cancel()
	waitServe(t, done, time.Second)

	c.SetReadDeadline(time.Now().Add(5 * time.Second))
	if _, err := io.ReadAll(c); err != nil {
		t.Fatalf("reading until close: %v", err)
	}
}

// Shutdown with nothing open returns at once, not after the grace period.
func TestShutdownWithoutSessionsReturnsAtOnce(t *testing.T) {
	p := testProxy("127.0.0.1:1", 5*time.Second)
	_, cancel, done := serveProxy(t, p)

	cancel()
	waitServe(t, done, time.Second)
}

// A backend asking for a password must not hang the session.
func TestBackendAuthRequestIsReported(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()

	go func() {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		if _, err := protocol.ReadStartup(conn); err != nil {
			return
		}
		// AuthenticationSASL: code 10. Then wait, like a real server would.
		protocol.WriteMessage(conn, &protocol.Message{Type: protocol.MsgAuthentication, Payload: []byte{0, 0, 0, 10}})
		time.Sleep(10 * time.Second)
	}()

	c := startSession(t, ln.Addr().String())
	sendQuery(t, c, "SELECT * FROM users WHERE id = 1")
	expectTypes(t, c, protocol.MsgErrorResponse, protocol.MsgReadyForQuery)
}

// A shard that accepts then goes quiet fails with 57014, and the session
// stays usable. The hang is during startup drain, before the query is sent.
func TestSlowShardTimesOut(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })

	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go func() {
				defer conn.Close()
				if _, err := protocol.ReadStartup(conn); err != nil {
					return
				}
				io.Copy(io.Discard, conn)
			}()
		}
	}()

	c := startSessionTimeout(t, ln.Addr().String(), 200*time.Millisecond)

	for range 2 {
		start := time.Now()
		sendQuery(t, c, "SELECT * FROM users WHERE id = 1")
		msgs := expectTypes(t, c, protocol.MsgErrorResponse, protocol.MsgReadyForQuery)
		if elapsed := time.Since(start); elapsed >= time.Second {
			t.Fatalf("took %s, want well under 1s", elapsed)
		}
		if !bytes.Contains(msgs[0].Payload, []byte(protocol.SQLStateQueryCanceled)) {
			t.Fatalf("error does not carry %s: %q", protocol.SQLStateQueryCanceled, msgs[0].Payload)
		}
	}
}

func TestQuerySpanStatus(t *testing.T) {
	tests := []struct {
		name     string
		decision string
		sqlstate string
		reason   string
		queryErr error
		status   codes.Code
	}{
		{name: "clean allow", decision: audit.DecisionAllow, status: codes.Ok},
		{name: "deny", decision: audit.DecisionDeny, sqlstate: protocol.SQLStateInsufficientPriv, status: codes.Error},
		{name: "reject", decision: audit.DecisionReject, sqlstate: protocol.SQLStateFeatureNotSupported, status: codes.Error},
		{name: "shard unavailable", decision: audit.DecisionAllow, sqlstate: protocol.SQLStateConnectionFailure, status: codes.Error},
		{name: "backend startup rejected", decision: audit.DecisionAllow, reason: "backend rejected startup", status: codes.Error},
		{name: "query interrupted", decision: audit.DecisionAllow, queryErr: errors.New("EOF reading backend"), status: codes.Error},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			recorder := tracetest.NewSpanRecorder()
			provider := trace.NewTracerProvider(trace.WithSpanProcessor(recorder))
			_, span := provider.Tracer("pgshard").Start(context.Background(), "query")
			s := session{proxy: &Proxy{audit: audit.New(noop.NewLoggerProvider())}}
			s.recordQuery(span, time.Now().Add(-125*time.Microsecond), audit.Record{
				Agent: "test", Decision: tt.decision, Route: audit.RouteKeyed, SQLState: tt.sqlstate, Reason: tt.reason,
			}, tt.queryErr)
			span.End()
			recorded := recorder.Ended()[0]
			if got := recorded.Status().Code; got != tt.status {
				t.Fatalf("span status = %v, want %v", got, tt.status)
			}
		})
	}
}

// A shard step span reports what its `end` attribute says: a clean step is Ok, a failed
// or timed-out one is Error, and a canceled sibling stays Unset because the proxy, not
// the shard, canceled it.
func TestShardSpanEndStatus(t *testing.T) {
	tests := []struct {
		end  string
		want codes.Code
	}{
		{"ok", codes.Ok},
		{"error", codes.Error},
		{"timeout", codes.Error},
		{"canceled", codes.Unset},
	}
	for _, tt := range tests {
		t.Run(tt.end, func(t *testing.T) {
			recorder := tracetest.NewSpanRecorder()
			provider := trace.NewTracerProvider(trace.WithSpanProcessor(recorder))
			_, span := provider.Tracer("pgshard").Start(context.Background(), "dial")
			spanEnd(span, "shard0", tt.end)
			ended := recorder.Ended()
			if len(ended) != 1 {
				t.Fatalf("recorded %d spans, want 1", len(ended))
			}
			if got := ended[0].Status().Code; got != tt.want {
				t.Fatalf("span status = %v, want %v for end=%q", got, tt.want, tt.end)
			}
		})
	}
}

// A keyed backend error must carry the backend's SQLSTATE,
// so the audit record is not a clean allow and the span is Error.
func TestKeyedBackendErrorSQLState(t *testing.T) {
	tests := []struct {
		name      string
		reply     *protocol.Message
		atStartup bool
		want      string
	}{
		{"query error", protocol.ErrorResponse("42P01", "relation \"nope\" does not exist"), false, "42P01"},
		{"startup rejected", protocol.ErrorResponse("3D000", "database \"nope\" does not exist"), true, "3D000"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			previous := otel.GetTracerProvider()
			rec := tracetest.NewSpanRecorder()
			otel.SetTracerProvider(trace.NewTracerProvider(trace.WithSpanProcessor(rec)))
			t.Cleanup(func() { otel.SetTracerProvider(previous) })

			c := startSession(t, errorShard(t, tt.reply, tt.atStartup))
			sendQuery(t, c, "SELECT * FROM nope WHERE id = 1")
			expectTypes(t, c, protocol.MsgErrorResponse, protocol.MsgReadyForQuery)

			span := rootSpan(t, rec)
			if span.Status().Code != codes.Error {
				t.Errorf("status = %v, want Error", span.Status().Code)
			}

			var got string
			for _, attr := range span.Attributes() {
				if attr.Key == "sqlstate" {
					got = attr.Value.AsString()
				}
			}

			if got != tt.want {
				t.Errorf("sqlstate = %q, want %q", got, tt.want)
			}
		})
	}
}

// errorShard accepts one connection and answers with reply.
// With atStartup, reply replaces the handshake, like a backend refusing the database.
// Otherwise the handshake succeeds and reply answers the query.
func errorShard(t *testing.T, reply *protocol.Message, atStartup bool) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })

	go func() {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		defer conn.Close()

		if _, err := protocol.ReadStartup(conn); err != nil {
			return
		}

		if atStartup {
			protocol.WriteMessage(conn, reply)
			return
		}

		protocol.WriteMessage(conn, protocol.AuthenticationOk())
		protocol.WriteMessage(conn, protocol.ReadyForQuery(protocol.TxIdle))

		if _, err := protocol.ReadMessage(conn); err != nil {
			return
		}

		protocol.WriteMessage(conn, reply)
		protocol.WriteMessage(conn, protocol.ReadyForQuery(protocol.TxIdle))
	}()
	return ln.Addr().String()
}

// rootSpan waits for the query's root span. handleQuery ends it after the
// client already has ReadyForQuery, so it can lag the reply a little.
// The shard's child span is also named "query", hence the parent check.
func rootSpan(t *testing.T, rec *tracetest.SpanRecorder) trace.ReadOnlySpan {
	t.Helper()
	deadline := time.Now().Add(time.Second)

	for time.Now().Before(deadline) {
		for _, s := range rec.Ended() {
			if s.Name() == "query" && !s.Parent().IsValid() {
				return s
			}
		}
		time.Sleep(10 * time.Millisecond)
	}

	t.Fatal("no root query span recorded")

	return nil
}

// memExporter keeps exported audit records. It is a copy of the one in the
// audit tests, which this package cannot import.
type memExporter struct {
	mu      sync.Mutex
	records []sdklog.Record
}

func (e *memExporter) Export(_ context.Context, rs []sdklog.Record) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	for _, r := range rs {
		e.records = append(e.records, r.Clone())
	}
	return nil
}

func (e *memExporter) Shutdown(context.Context) error   { return nil }
func (e *memExporter) ForceFlush(context.Context) error { return nil }

func (e *memExporter) record(i int) (sdklog.Record, bool) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if len(e.records) <= i {
		return sdklog.Record{}, false
	}
	return e.records[i], true
}

// A deny used to log duration_ms 0, because it takes well under a millisecond.
func TestDenyDurationUs(t *testing.T) {
	exp := &memExporter{}
	logs := audit.New(sdklog.NewLoggerProvider(sdklog.WithProcessor(sdklog.NewSimpleProcessor(exp))))
	go logs.Run()

	cfg := &config.Config{
		ShardKey:     "id",
		QueryTimeout: 5 * time.Second,
		Shards:       []config.ShardConfig{{Name: "shard0", Addr: "127.0.0.1:1"}},
	}
	// The test session has no agent ID, so it is unknown to this policy and
	// every query is denied before a shard is dialled.
	pol := policy.New([]config.AgentConfig{{ID: "reporting-bot", Operations: []string{"*"}, Tables: []string{"*"}}})
	c := startSessionWith(t, New(cfg, router.New("id", 1), pol, logs))

	// The first query in the binary pays a one-time setup cost of a few ms
	// (measured 4.8ms), which would hide a millisecond regression. Check the
	// second deny, which takes a few hundred µs.
	for range 2 {
		sendQuery(t, c, "SELECT * FROM users WHERE id = 1")
		expectTypes(t, c, protocol.MsgErrorResponse, protocol.MsgReadyForQuery)
	}

	got := map[string]attribute.Value{}

	rec := waitRecord(t, exp, 1)
	rec.WalkAttributes(func(kv attribute.KeyValue) bool {
		got[string(kv.Key)] = kv.Value
		return true
	})
	if got["decision"].AsString() != audit.DecisionDeny {
		t.Fatalf("decision = %q, want deny", got["decision"].AsString())
	}
	if us := got["duration_us"].AsInt64(); us <= 0 {
		t.Errorf("duration_us = %d, want > 0", us)
	}
}

// A query that does not parse is a reject. The parser quotes the token it
// stopped at, which can be a literal, so its text goes to the client only.
func TestParseErrorAudit(t *testing.T) {
	tests := []struct {
		name    string
		sql     string
		client  string // part of the message the client gets
		reason  string // audit reason and span status
		literal string // must not reach the audit record or the span
		code    string // SQLSTATE in the reply, the span and the record
	}{
		{"literal is the bad token", "SELECT * FROM users WHERE ssn = '123-45-6789' '987-65-4321'",
			`syntax error at or near "'987-65-4321'"`, "cannot parse query", "987-65-4321", protocol.SQLStateSyntaxError},
		{"unterminated string", "SELECT * FROM users WHERE ssn = '123-45-6789",
			`unterminated quoted string at or near "'123-45-6789"`, "cannot parse query", "123-45-6789", protocol.SQLStateSyntaxError},
		// The parser stops at the end here, so its message holds no literal.
		// On its own this case would not catch a leak.
		{"end of input", "SELECT * FROM users WHERE ssn = '123-45-6789' AND",
			"syntax error at end of input", "cannot parse query", "123-45-6789", protocol.SQLStateSyntaxError},
		// Multiple statements stay a deliberate reject, so they keep 0A000.
		{"multiple statements", "SELECT * FROM users WHERE ssn = '123-45-6789'; SELECT 1",
			query.ErrMultiStatement.Error(), query.ErrMultiStatement.Error(), "123-45-6789", protocol.SQLStateFeatureNotSupported},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			previous := otel.GetTracerProvider()
			rec := tracetest.NewSpanRecorder()
			otel.SetTracerProvider(trace.NewTracerProvider(trace.WithSpanProcessor(rec)))
			t.Cleanup(func() { otel.SetTracerProvider(previous) })

			exp := &memExporter{}
			logs := audit.New(sdklog.NewLoggerProvider(sdklog.WithProcessor(sdklog.NewSimpleProcessor(exp))))
			go logs.Run()

			// The shard answers the second, valid query.
			cfg := &config.Config{
				ShardKey:     "id",
				QueryTimeout: 5 * time.Second,
				Shards:       []config.ShardConfig{{Name: "shard0", Addr: errorShard(t, protocol.CommandComplete("SELECT 0"), false)}},
			}
			c := startSessionWith(t, New(cfg, router.New("id", 1), policy.New(nil), logs))

			leaks := func(s string) bool { return tt.literal != "" && strings.Contains(s, tt.literal) }

			sendQuery(t, c, tt.sql)
			msgs := expectTypes(t, c, protocol.MsgErrorResponse, protocol.MsgReadyForQuery)
			if code := protocol.ErrorCode(msgs[0]); code != tt.code {
				t.Errorf("client sqlstate = %q, want %q", code, tt.code)
			}
			if !bytes.Contains(msgs[0].Payload, []byte(tt.client)) {
				t.Errorf("client message %q does not contain %q", msgs[0].Payload, tt.client)
			}

			// Before the second query, which ends a root span of its own.
			span := rootSpan(t, rec)
			if st := span.Status(); st.Code != codes.Error || st.Description != tt.reason {
				t.Errorf("span status = %v %q, want Error %q", st.Code, st.Description, tt.reason)
			}
			spanAttrs := map[string]string{}
			for _, kv := range span.Attributes() {
				spanAttrs[string(kv.Key)] = kv.Value.String()
				if leaks(kv.Value.String()) {
					t.Errorf("span attribute %s holds the literal: %s", kv.Key, kv.Value.String())
				}
			}
			for k, want := range map[string]string{
				"agent":    agent.Anonymous,
				"decision": audit.DecisionReject,
				"sqlstate": tt.code,
			} {
				if spanAttrs[k] != want {
					t.Errorf("span %s = %q, want %q", k, spanAttrs[k], want)
				}
			}
			if len(span.Events()) != 0 {
				t.Errorf("span has %d events, want none", len(span.Events()))
			}

			record := waitRecord(t, exp, 0)
			if record.TraceID() != span.SpanContext().TraceID() {
				t.Errorf("record trace ID = %s, want the span's %s", record.TraceID(), span.SpanContext().TraceID())
			}
			got := map[string]attribute.Value{}
			record.WalkAttributes(func(kv attribute.KeyValue) bool {
				got[string(kv.Key)] = kv.Value
				if leaks(kv.Value.String()) {
					t.Errorf("audit %s holds the literal: %s", kv.Key, kv.Value.String())
				}
				return true
			})
			for k, want := range map[string]string{
				"decision":    audit.DecisionReject,
				"sqlstate":    tt.code,
				"reason":      tt.reason,
				"route":       audit.RouteNone,
				"op":          "",
				"sql":         "",
				"fingerprint": "",
			} {
				if v, ok := got[k]; !ok || v.AsString() != want {
					t.Errorf("audit %s = %q (present %v), want %q", k, v.AsString(), ok, want)
				}
			}
			for _, k := range []string{"tables", "shards"} {
				if n := len(got[k].AsStringSlice()); n != 0 {
					t.Errorf("audit %s has %d entries, want none", k, n)
				}
			}

			// The session stays open.
			sendQuery(t, c, "SELECT * FROM users WHERE id = 1")
			expectTypes(t, c, protocol.MsgCommandComplete, protocol.MsgReadyForQuery)
		})
	}
}

// Postgres answers an empty query with EmptyQueryResponse and ReadyForQuery,
// not an error. The message is still audited, as an allow with no SQLSTATE.
func TestEmptyQueryReply(t *testing.T) {
	exp := &memExporter{}
	logs := audit.New(sdklog.NewLoggerProvider(sdklog.WithProcessor(sdklog.NewSimpleProcessor(exp))))
	go logs.Run()

	cfg := &config.Config{
		ShardKey:     "id",
		QueryTimeout: 5 * time.Second,
		Shards:       []config.ShardConfig{{Name: "shard0", Addr: errorShard(t, protocol.CommandComplete("SELECT 0"), false)}},
	}
	c := startSessionWith(t, New(cfg, router.New("id", 1), policy.New(nil), logs))

	empty := []string{"", "   ", "-- nothing to run\n"}
	for _, sql := range empty {
		sendQuery(t, c, sql)
		expectTypes(t, c, protocol.MsgEmptyQueryResponse, protocol.MsgReadyForQuery)
	}

	for i := range empty {
		record := waitRecord(t, exp, i)
		got := map[string]attribute.Value{}
		record.WalkAttributes(func(kv attribute.KeyValue) bool {
			got[string(kv.Key)] = kv.Value
			return true
		})
		for k, want := range map[string]string{
			"decision":    audit.DecisionAllow,
			"sqlstate":    "",
			"reason":      "",
			"route":       audit.RouteNone,
			"sql":         "",
			"fingerprint": "",
		} {
			if v, ok := got[k]; !ok || v.AsString() != want {
				t.Errorf("record %d: audit %s = %q (present %v), want %q", i, k, v.AsString(), ok, want)
			}
		}
	}

	// The session stays open after an empty query.
	sendQuery(t, c, "SELECT * FROM users WHERE id = 1")
	expectTypes(t, c, protocol.MsgCommandComplete, protocol.MsgReadyForQuery)
}

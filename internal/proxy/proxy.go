package proxy

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/faranjit/pgshard/internal/agent"
	"github.com/faranjit/pgshard/internal/audit"
	"github.com/faranjit/pgshard/internal/config"
	"github.com/faranjit/pgshard/internal/policy"
	"github.com/faranjit/pgshard/internal/protocol"
	"github.com/faranjit/pgshard/internal/query"
	"github.com/faranjit/pgshard/internal/router"
	"github.com/faranjit/pgshard/internal/scatter"
	pg_query "github.com/pganalyze/pg_query_go/v6"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
)

var connSeq atomic.Uint64

// session lifecycle, query loop, execution
type Proxy struct {
	cfg      *config.Config
	router   *router.Router
	policy   *policy.Policy
	audit    *audit.Logger
	sessions sync.WaitGroup

	// conns are the open clients. ReadMessage does not watch ctx, so an
	// idle psql stays in the session until its socket is closed.
	mu    sync.Mutex
	conns map[net.Conn]struct{}
}

func New(cfg *config.Config, router *router.Router, policy *policy.Policy, audit *audit.Logger) *Proxy {
	return &Proxy{
		cfg:    cfg,
		router: router,
		policy: policy,
		audit:  audit,
	}
}

// ListenAndServe listens on cfg.ListenAddr and serves until ctx is done.
func (p *Proxy) ListenAndServe(ctx context.Context) error {
	listener, err := net.Listen("tcp", p.cfg.ListenAddr)
	if err != nil {
		return err
	}

	return p.Serve(ctx, listener)
}

// Serve accepts clients on listener until ctx is done, then waits for every session to end.
// It takes ownership of listener and closes it.
func (p *Proxy) Serve(ctx context.Context, listener net.Listener) error {
	defer listener.Close()

	go func() {
		<-ctx.Done()
		listener.Close()
		p.closeConns()
	}()

	for {
		clientConn, err := listener.Accept()
		if err != nil {
			if ctx.Err() != nil {
				break
			}

			debugf("Failed to accept client connection: %v", err)
			continue
		}

		p.sessions.Add(1)
		go func() {
			defer p.sessions.Done()
			p.handleClient(clientConn)
		}()
	}

	p.sessions.Wait()
	return nil
}

func (p *Proxy) addConn(c net.Conn) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.conns == nil {
		p.conns = make(map[net.Conn]struct{})
	}
	p.conns[c] = struct{}{}
}

func (p *Proxy) removeConn(c net.Conn) {
	p.mu.Lock()
	defer p.mu.Unlock()
	delete(p.conns, c)
}

func (p *Proxy) closeConns() {
	p.mu.Lock()
	defer p.mu.Unlock()
	for c := range p.conns {
		c.Close()
	}
}

func (p *Proxy) handleClient(clientConn net.Conn) {
	p.addConn(clientConn)
	defer p.removeConn(clientConn)
	defer clientConn.Close()

	debugf("New client connected from: %s", clientConn.RemoteAddr())

	startup, err := protocol.ReadStartup(clientConn)
	if err != nil {
		debugf("startup from %s: %v", clientConn.RemoteAddr(), err)
		return
	}

	s := &session{
		proxy:   p,
		client:  clientConn,
		startup: startup,
		id:      connSeq.Add(1),
		agentID: agent.Identify(startup.Params),
	}
	debugf("conn=%d agent=%s client=%s connected", s.id, s.agentID, clientConn.RemoteAddr())

	if err := s.run(); err != nil {
		debugf("session %s: %v", clientConn.RemoteAddr(), err)
	}
}

type session struct {
	proxy   *Proxy
	client  net.Conn
	startup *protocol.StartupMessage // header + payload, for replay to backends
	id      uint64                   // correlates log lines from one connection
	agentID string                   // asserted, not verified
}

func (s *session) run() error {
	if s.startup.NeedsDowngrade {
		debugf("client requires downgrade with options: %v", s.startup.UnknownOptions)
		if err := s.send(protocol.NegotiateProtocolVersion(protocol.ProtocolV30, s.startup.UnknownOptions)); err != nil {
			return err
		}
	}

	// Pretend to be Postgres so the client goes idle and sends us a query.
	if err := s.send(protocol.AuthenticationOk()); err != nil {
		return err
	}

	if err := s.send(protocol.ReadyForQuery(protocol.TxIdle)); err != nil {
		return err
	}

	for {
		msg, err := protocol.ReadMessage(s.client)
		if err != nil {
			return err // includes client disconnect
		}

		switch msg.Type {
		case protocol.MsgTerminate:
			return nil

		case protocol.MsgQuery:
			if err := s.handleQuery(msg); err != nil {
				return err
			}

		default:
			if err := s.fail(protocol.SQLStateFeatureNotSupported,
				fmt.Sprintf("message type %q not supported", msg.Type)); err != nil {
				return err
			}
		}
	}
}

func (s *session) handleQuery(msg *protocol.Message) error {
	started := time.Now()
	queryCtx, span := otel.Tracer("pgshard").Start(context.Background(), "query")
	defer span.End()
	sc := span.SpanContext()

	sql := msg.QueryString()
	debugf("conn=%d raw=%q payload=%d", s.id, sql, len(msg.Payload))

	stmt, err := query.Parse(sql)
	if err != nil {
		// An empty query is not an error in Postgres: it answers with
		// EmptyQueryResponse, then ReadyForQuery. The record is still written,
		// so the trail shows the message arrived and no statement ran.
		if errors.Is(err, query.ErrEmptyQuery) {
			sendErr := s.send(protocol.EmptyQueryResponse())
			if sendErr == nil {
				sendErr = s.send(protocol.ReadyForQuery(protocol.TxIdle))
			}
			s.recordQuery(span, started, audit.Record{
				Conn:        s.id,
				Agent:       s.agentID,
				Route:       audit.RouteNone,
				Decision:    audit.DecisionAllow,
				SpanContext: sc,
			}, sendErr)
			return sendErr
		}

		// The parser quotes the token it stopped at, which can be a literal from the query.
		// The client sent that SQL, so it gets the full text. The record and span get fixed text.
		// There is no tree, so sql and fingerprint stay empty.
		// A statement the parser rejected is a syntax error and gets 42601.
		// Multiple statements stay a deliberate reject, so they keep 0A000.
		code := protocol.SQLStateFeatureNotSupported
		reason := "cannot parse query"
		var syntaxErr *query.SyntaxError
		if errors.As(err, &syntaxErr) {
			code = protocol.SQLStateSyntaxError
		} else if errors.Is(err, query.ErrMultiStatement) {
			reason = err.Error()
		}

		sendErr := s.fail(code, err.Error())
		s.recordQuery(span, started, audit.Record{
			Conn:        s.id,
			Agent:       s.agentID,
			Route:       audit.RouteNone,
			Decision:    audit.DecisionReject,
			Reason:      reason,
			SQLState:    code,
			SpanContext: sc,
		}, sendErr)
		return sendErr
	}

	norm, fp := queryShape(sql)

	if err := s.proxy.policy.Check(s.agentID, stmt); err != nil {
		debugf("conn=%d agent=%s decision=deny op=%s tables=%v query=%q reason=%v",
			s.id, s.agentID, stmt.Op, stmt.Tables, sql, err)
		sendErr := s.fail(protocol.SQLStateInsufficientPriv, err.Error())
		s.recordQuery(span, started, audit.Record{
			Conn:        s.id,
			Agent:       s.agentID,
			Op:          string(stmt.Op),
			Tables:      stmt.Tables,
			Route:       audit.RouteNone,
			Decision:    audit.DecisionDeny,
			Reason:      err.Error(),
			SQLState:    protocol.SQLStateInsufficientPriv,
			Rows:        0,
			SQL:         norm,
			Fingerprint: fp,
			SpanContext: sc,
		}, sendErr)
		return sendErr
	}

	ctx, cancel := context.WithTimeout(queryCtx, s.proxy.cfg.QueryTimeout)
	defer cancel()

	plan, err := s.proxy.router.Route(stmt)
	if err != nil {
		reason := fmt.Sprintf("cannot route query: %v", err)
		sendErr := s.fail(protocol.SQLStateFeatureNotSupported, reason)
		s.recordQuery(span, started, audit.Record{
			Conn:        s.id,
			Agent:       s.agentID,
			Op:          string(stmt.Op),
			Tables:      stmt.Tables,
			Route:       audit.RouteNone,
			Decision:    audit.DecisionReject,
			Reason:      reason,
			SQLState:    protocol.SQLStateFeatureNotSupported,
			Rows:        0,
			SQL:         norm,
			Fingerprint: fp,
			SpanContext: sc,
		}, sendErr)

		return sendErr
	}

	if len(plan.Shards) == 1 {
		shard := s.proxy.cfg.Shards[plan.Shards[0]]
		debugf("conn=%d agent=%s shard=%s query=%q", s.id, s.agentID, shard.Name, sql)
		out, err := s.executeOn(ctx, shard, msg)
		s.recordQuery(span, started, audit.Record{
			Conn:        s.id,
			Agent:       s.agentID,
			Op:          string(stmt.Op),
			Tables:      stmt.Tables,
			Shards:      []string{shard.Name},
			Route:       audit.RouteKeyed,
			Decision:    audit.DecisionAllow,
			Reason:      out.Reason,
			SQLState:    out.SQLState,
			Rows:        out.Rows,
			SQL:         norm,
			Fingerprint: fp,
			SpanContext: sc,
		}, err)
		return err
	}

	shards := make([]config.ShardConfig, len(plan.Shards))
	names := make([]string, len(plan.Shards))
	for i, idx := range plan.Shards {
		shards[i] = s.proxy.cfg.Shards[idx]
		names[i] = shards[i].Name
	}

	debugf("conn=%d agent=%s shards=%d mode=scatter query=%q", s.id, s.agentID, len(shards), sql)

	out, err := scatter.Execute(ctx, scatter.Request{
		ConnID:  s.id,
		Shards:  shards,
		Startup: s.startup.Raw,
		Query:   msg,
		Client:  s.client,
		Sort:    plan.Sort,
		Limit:   plan.Limit,
	})
	s.recordQuery(span, started, audit.Record{
		Conn:        s.id,
		Agent:       s.agentID,
		Op:          string(stmt.Op),
		Tables:      stmt.Tables,
		Shards:      names,
		Route:       audit.RouteScatter,
		Decision:    audit.DecisionAllow,
		Reason:      out.Reason,
		SQLState:    out.SQLState,
		Rows:        out.Rows,
		SQL:         norm,
		Fingerprint: fp,
		SpanContext: sc,
	}, err)

	return err
}

func queryShape(sql string) (string, string) {
	norm, err := pg_query.Normalize(sql)
	if err != nil {
		return "", ""
	}

	fp, err := pg_query.Fingerprint(sql)
	if err != nil {
		return norm, ""
	}

	return norm, fp
}

// executeOn runs one query on one shard.
//
// Failures before the query is sent are reported to the client and the session
// stays open. Failures while relaying the result end the session, because the
// client may already have part of a response and its state is unknown.
func (s *session) executeOn(ctx context.Context, shard config.ShardConfig, query *protocol.Message) (audit.Outcome, error) {
	limit := timeoutOf(ctx)
	tracer := otel.Tracer("pgshard")

	dialCtx, span := tracer.Start(ctx, "dial")
	backend, err := (&net.Dialer{}).DialContext(dialCtx, "tcp", shard.Addr)
	if err != nil {
		spanEnd(span, shard.Name, endReason(ctx))
		return s.shardUnavailable(ctx, shard, err, limit)
	}
	spanEnd(span, shard.Name, "ok")
	defer backend.Close()

	// Closing the conn unblocks ReadMessage when the query timeout fires.
	// net.Conn reads do not watch ctx.
	stop := context.AfterFunc(ctx, func() {
		backend.Close()
	})
	defer stop()

	if deadline, ok := ctx.Deadline(); ok {
		backend.SetDeadline(deadline)
	}

	// Replay the client's startup message to the backend
	_, span = tracer.Start(ctx, "startup")
	if _, err := backend.Write(s.startup.Raw); err != nil {
		spanEnd(span, shard.Name, endReason(ctx))
		return s.shardUnavailable(ctx, shard, err, limit)
	}

	rejection, err := protocol.DrainUntilReady(backend)
	if err != nil {
		spanEnd(span, shard.Name, endReason(ctx))
		return s.shardUnavailable(ctx, shard, err, limit)
	}
	if rejection != nil {
		spanEnd(span, shard.Name, endReason(ctx))
		// Pass the backend's own error through, it says more than ours would.
		debugf("conn=%d shard=%s rejected startup", s.id, shard.Name)
		out := audit.Outcome{SQLState: protocol.ErrorCode(rejection), Reason: "backend rejected startup"}
		if err := s.send(rejection); err != nil {
			return out, err
		}
		return out, s.send(protocol.ReadyForQuery(protocol.TxIdle))
	}
	spanEnd(span, shard.Name, "ok")

	// send the query and relay the answer to the client.
	_, span = tracer.Start(ctx, "query")
	if err := protocol.WriteMessage(backend, query); err != nil {
		spanEnd(span, shard.Name, endReason(ctx))
		return s.shardUnavailable(ctx, shard, err, limit)
	}

	out, err := s.relayUntilReady(backend)
	if err != nil {
		spanEnd(span, shard.Name, endReason(ctx))
		return out, err
	}

	if out.Reason != "" {
		spanEnd(span, shard.Name, "error")
	} else {
		spanEnd(span, shard.Name, "ok")
	}
	return out, nil
}

func (s *session) shardUnavailable(ctx context.Context, shard config.ShardConfig, err error, limit time.Duration) (audit.Outcome, error) {
	debugf("conn=%d shard=%s error=%v", s.id, shard.Name, err)
	out := audit.Outcome{}

	if isTimeout(ctx, err) {
		out.SQLState = protocol.SQLStateQueryCanceled
		out.Reason = fmt.Sprintf("shard %s timed out after %s", shard.Name, limit)
	} else {
		out.SQLState = protocol.SQLStateConnectionFailure
		out.Reason = fmt.Sprintf("shard %s is unavailable", shard.Name)
	}
	return out, s.fail(out.SQLState, out.Reason)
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

func isTimeout(ctx context.Context, err error) bool {
	if errors.Is(ctx.Err(), context.DeadlineExceeded) {
		return true
	}
	var ne net.Error
	return errors.As(err, &ne) && ne.Timeout()
}

// fail sends an error plus ReadyForQuery so the session stays usable.
func (s *session) fail(code, message string) error {
	if err := s.send(protocol.ErrorResponse(code, message)); err != nil {
		return err
	}
	return s.send(protocol.ReadyForQuery(protocol.TxIdle))
}

func (s *session) send(m *protocol.Message) error {
	return protocol.WriteMessage(s.client, m)
}

// relayUntilReady forwards the backend's response to the client.
func (s *session) relayUntilReady(backend net.Conn) (audit.Outcome, error) {
	var out audit.Outcome
	for {
		msg, err := protocol.ReadMessage(backend)
		if err != nil {
			return out, err
		}
		if err := s.send(msg); err != nil {
			return out, err
		}
		// A bad tag must not drop the session. The rows are already sent.
		if msg.Type == protocol.MsgCommandComplete {
			if n, err := protocol.RowCount(protocol.CommandTag(msg)); err == nil {
				out.Rows = int(n)
			}
		}
		// Only the code goes into the record. The backend's message text can
		// hold literal values from the query.
		if msg.Type == protocol.MsgErrorResponse {
			out.SQLState = protocol.ErrorCode(msg)
			out.Reason = "backend rejected query"
		}
		if msg.Type == protocol.MsgReadyForQuery {
			return out, nil
		}
	}
}

func (s *session) recordQuery(span trace.Span, started time.Time, record audit.Record, queryErr error) {
	record.Duration = time.Since(started)
	span.SetAttributes(
		attribute.String("agent", record.Agent),
		attribute.String("decision", record.Decision),
		attribute.String("route", record.Route),
		attribute.String("sqlstate", record.SQLState),
		attribute.StringSlice("shards", record.Shards),
	)
	switch {
	case record.Decision != audit.DecisionAllow || record.SQLState != "" || record.Reason != "":
		span.SetStatus(codes.Error, record.Reason)
	case queryErr != nil:
		span.SetStatus(codes.Error, "query response interrupted")
	default:
		span.SetStatus(codes.Ok, "")
	}
	s.proxy.audit.Write(record)
}

func spanEnd(span trace.Span, shard, end string) {
	span.SetAttributes(
		attribute.String("shard", shard),
		attribute.String("end", end),
	)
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

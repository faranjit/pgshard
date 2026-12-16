package scatter

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/faranjit/pgshard/internal/audit"
	"github.com/faranjit/pgshard/internal/config"
	"github.com/faranjit/pgshard/internal/protocol"
	"github.com/faranjit/pgshard/internal/query"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.uber.org/goleak"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

// A scatter step span reports what its `end` attribute says: a clean step is Ok, a failed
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
			_, span := provider.Tracer("pgshard").Start(context.Background(), "merge")
			spanEnd(span, "", tt.end)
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

func TestEndReasonCanceled(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if got := endReason(ctx); got != "canceled" {
		t.Fatalf("endReason = %q, want canceled", got)
	}
}

func TestMergeSumsRows(t *testing.T) {
	got, err := merge([]shardResult{
		{name: "s0", msgs: resultMsgs(1001, "a", "SELECT 1")},
		{name: "s1", msgs: resultMsgs(2002, "b", "SELECT 2")},
	}, nil, -1)
	if err != nil {
		t.Fatal(err)
	}
	if got.tag != "SELECT 3" {
		t.Errorf("tag %q", got.tag)
	}
	if len(got.rows) != 2 {
		t.Errorf("rows %d", len(got.rows))
	}
}

func TestMergeRejectsSchemaMismatch(t *testing.T) {
	_, err := merge([]shardResult{
		{name: "s0", msgs: resultMsgsNamed("id", 1001, "1", "SELECT 1")},
		{name: "s1", msgs: resultMsgsNamed("name", 2002, "x", "SELECT 1")},
	}, nil, -1)
	if err == nil {
		t.Fatal("expected schema error")
	}
}

func TestMergeFailsWholeQueryOnShardError(t *testing.T) {
	_, err := merge([]shardResult{
		{name: "s0", kind: ok, msgs: resultMsgs(1001, "a", "SELECT 1")},
		{name: "s1", kind: backendError, errMsg: protocol.ErrorResponse("42P01", "missing")},
	}, nil, -1)
	if err == nil {
		t.Fatal("expected error")
	}
	fe, ok := err.(failError)
	if !ok || fe.backend == nil {
		t.Fatalf("want backend ErrorResponse, got %#v", err)
	}
}

func TestMergePicksCause(t *testing.T) {
	backend := protocol.ErrorResponse("42P01", "missing")
	tests := []struct {
		name        string
		in          []shardResult
		wantCode    string
		wantBackend bool
		wantMsg     string
	}{
		{
			name: "backend error beats timeout",
			in: []shardResult{
				{name: "s0", kind: timeout, err: errors.New("shard s0 timed out after 5s")},
				{name: "s1", kind: backendError, errMsg: backend},
			},
			wantBackend: true,
		},
		{
			name: "backend error beats earlier unavailable",
			in: []shardResult{
				{name: "s0", kind: unavailable, err: errors.New("shard s0 is unavailable")},
				{name: "s1", kind: backendError, errMsg: backend},
			},
			wantBackend: true,
		},
		{
			name: "first timeout wins over later unavailable",
			in: []shardResult{
				{name: "s0", kind: timeout, err: errors.New("shard s0 timed out after 5s")},
				{name: "s1", kind: unavailable, err: errors.New("shard s1 is unavailable")},
			},
			wantCode: protocol.SQLStateQueryCanceled,
			wantMsg:  "shard s0 timed out after 5s",
		},
		{
			name: "first unavailable wins over later timeout",
			in: []shardResult{
				{name: "s0", kind: unavailable, err: errors.New("shard s0 is unavailable")},
				{name: "s1", kind: timeout, err: errors.New("shard s1 timed out after 5s")},
			},
			wantCode: protocol.SQLStateConnectionFailure,
			wantMsg:  "shard s0 is unavailable",
		},
		{
			name: "timeout beats canceled",
			in: []shardResult{
				{name: "s0", kind: canceled, err: errors.New("shard s0 was canceled")},
				{name: "s1", kind: timeout, err: errors.New("shard s1 timed out after 5s")},
			},
			wantCode: protocol.SQLStateQueryCanceled,
			wantMsg:  "shard s1 timed out after 5s",
		},
		{
			name: "canceled only if that is all",
			in: []shardResult{
				{name: "s0", kind: canceled, err: errors.New("shard s0 was canceled")},
				{name: "s1", kind: canceled, err: errors.New("shard s1 was canceled")},
			},
			wantCode: protocol.SQLStateQueryCanceled,
			wantMsg:  "shard s0 was canceled",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := merge(tt.in, nil, 1)
			if err == nil {
				t.Fatal("expected error")
			}
			fe, ok := err.(failError)
			if !ok {
				t.Fatalf("got %#v", err)
			}
			if tt.wantBackend {
				if fe.backend == nil {
					t.Fatalf("want backend ErrorResponse, got %#v", fe)
				}
				return
			}
			if fe.code != tt.wantCode || fe.message != tt.wantMsg {
				t.Fatalf("code=%q msg=%q", fe.code, fe.message)
			}
		})
	}
}

func TestMergeOrdersIntegers(t *testing.T) {
	got, err := merge([]shardResult{
		intResult("s0", 1, 3, 5),
		intResult("s1", 2, 4, 6),
	}, []query.SortKey{{Column: "id"}}, -1)

	if err != nil {
		t.Fatal(err)
	}

	if got.tag != "SELECT 6" {
		t.Fatalf("expected tag %q, got %q", "SELECT 6", got.tag)
	}

	var nums []string
	for _, row := range got.rows {
		cols, err := protocol.ParseDataRow(row)
		if err != nil {
			t.Fatal(err)
		}
		nums = append(nums, string(cols[0]))
	}

	if strings.Join(nums, ",") != "1,2,3,4,5,6" {
		t.Fatalf("got %v", nums)
	}
}

func TestMergeOrdersStrings(t *testing.T) {
	got, err := merge([]shardResult{
		stringResult("s0", "a", "c", "e"),
		stringResult("s1", "b", "d", "f"),
		stringResult("s3", "9", "10"),
	}, []query.SortKey{{Column: "name"}}, -1)

	if err != nil {
		t.Fatal(err)
	}

	if got.tag != "SELECT 8" {
		t.Fatalf("expected tag %q, got %q", "SELECT 8", got.tag)
	}

	var strs []string
	for _, row := range got.rows {
		cols, err := protocol.ParseDataRow(row)
		if err != nil {
			t.Fatal(err)
		}
		strs = append(strs, string(cols[0]))
	}

	if strings.Join(strs, ",") != "10,9,a,b,c,d,e,f" { // because text 10 comes before text 9, as opposed to ints
		t.Fatalf("got %v", strs)
	}
}

func TestMergeOrdersMixed(t *testing.T) {
	tests := []struct {
		name       string
		in         []shardResult
		limit      int64
		desc       bool
		nullsFirst bool
		want       []int
	}{
		{
			name: "order by desc with limit 3",
			in: []shardResult{
				intResult("s0", 1, 3, 5),
				intResult("s1", 2, 4, 6),
			},
			limit: 3,
			desc:  true,
			want:  []int{6, 5, 4},
		},
		{
			name: "order by asc",
			in: []shardResult{
				intResult("s0", 1, 3, 5),
				intResult("s1", 2, 4, 6),
			},
			limit: -1,
			want:  []int{1, 2, 3, 4, 5, 6},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := merge(tt.in, []query.SortKey{{Column: "id", Desc: tt.desc, NullsFirst: tt.nullsFirst}}, tt.limit)
			if err != nil {
				t.Fatal(err)
			}

			if got.tag != fmt.Sprintf("SELECT %d", len(tt.want)) {
				t.Fatalf("expected tag %q, got %q", fmt.Sprintf("SELECT %d", len(tt.want)), got.tag)
			}

			gotNums := make([]int, len(got.rows))
			for i, row := range got.rows {
				cols, err := protocol.ParseDataRow(row)
				if err != nil {
					t.Fatal(err)
				}
				gotNums[i], err = strconv.Atoi(string(cols[0]))
				if err != nil {
					t.Fatal(err)
				}
			}

			if !reflect.DeepEqual(gotNums, tt.want) {
				t.Fatalf("expected %v, got %v", tt.want, gotNums)
			}
		})
	}
}

func TestMergeNullsFirst(t *testing.T) {
	one, two := 1, 2
	in := []shardResult{
		nullableIntResult("s0", &one, nil),
		nullableIntResult("s1", &two),
	}
	tests := []struct {
		name       string
		desc       bool
		nullsFirst bool
		want       string
	}{
		{"asc nulls last", false, false, "1,2,NULL"},
		{"asc nulls first", false, true, "NULL,1,2"},
		{"desc nulls first", true, true, "NULL,2,1"},
		{"desc nulls last", true, false, "2,1,NULL"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := merge(in, []query.SortKey{{
				Column:     "id",
				Desc:       tt.desc,
				NullsFirst: tt.nullsFirst,
			}}, -1)
			if err != nil {
				t.Fatal(err)
			}
			var cells []string
			for _, row := range got.rows {
				cols, err := protocol.ParseDataRow(row)
				if err != nil {
					t.Fatal(err)
				}
				if cols[0] == nil {
					cells = append(cells, "NULL")
					continue
				}
				cells = append(cells, string(cols[0]))
			}
			if strings.Join(cells, ",") != tt.want {
				t.Fatalf("got %s want %s", strings.Join(cells, ","), tt.want)
			}
		})
	}
}

func TestMergeRejectsMissingSortColumn(t *testing.T) {
	_, err := merge([]shardResult{
		intResult("s0", 1, 2),
	}, []query.SortKey{{Column: "name"}}, -1)
	if err == nil {
		t.Fatal("expected error")
	}
	fe, ok := err.(failError)
	if !ok {
		t.Fatalf("got %#v", err)
	}
	if fe.code != protocol.SQLStateFeatureNotSupported || fe.message != "ORDER BY name must be in the select list" {
		t.Fatalf("code=%q msg=%q", fe.code, fe.message)
	}
}

func TestClassifyIO(t *testing.T) {
	past, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer cancel()
	kind, err := classifyIO(past, "s0", errors.New("read"), 5*time.Second)
	if kind != timeout || err.Error() != "shard s0 timed out after 5s" {
		t.Fatalf("deadline: kind=%s err=%v", kind, err)
	}

	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	kind, err = classifyIO(canceledCtx, "s0", net.ErrClosed, 5*time.Second)
	if kind != canceled || err.Error() != "shard s0 was canceled" {
		t.Fatalf("canceled: kind=%s err=%v", kind, err)
	}

	kind, err = classifyIO(context.Background(), "s0", errors.New("connection refused"), 5*time.Second)
	if kind != unavailable || err.Error() != "shard s0 is unavailable" {
		t.Fatalf("unavailable: kind=%s err=%v", kind, err)
	}

	kind, err = classifyIO(context.Background(), "s0", timeoutErr{}, 200*time.Millisecond)
	if kind != timeout || err.Error() != "shard s0 timed out after 200ms" {
		t.Fatalf("net timeout: kind=%s err=%v", kind, err)
	}
}

type timeoutErr struct{}

func (timeoutErr) Error() string   { return "i/o timeout" }
func (timeoutErr) Timeout() bool   { return true }
func (timeoutErr) Temporary() bool { return true }

func TestExecuteTwoShards(t *testing.T) {
	previous := otel.GetTracerProvider()
	recorder := tracetest.NewSpanRecorder()
	otel.SetTracerProvider(trace.NewTracerProvider(trace.WithSpanProcessor(recorder)))
	t.Cleanup(func() { otel.SetTracerProvider(previous) })

	s0 := startShard(t, canned{tableOID: 11, rows: []string{"a"}, tag: "SELECT 1"})
	s1 := startShard(t, canned{tableOID: 22, rows: []string{"b", "c"}, tag: "SELECT 2"})

	client, server := net.Pipe()
	t.Cleanup(func() { client.Close(); server.Close() })
	client.SetDeadline(time.Now().Add(5 * time.Second))

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	errCh := make(chan error, 1)
	go func() {
		_, err := Execute(ctx, Request{
			Shards: []config.ShardConfig{
				{Name: "s0", Addr: s0},
				{Name: "s1", Addr: s1},
			},
			Startup: testStartup(),
			Query:   &protocol.Message{Type: protocol.MsgQuery, Payload: []byte("SELECT name FROM users\x00")},
			Client:  server,
			Limit:   -1,
		})
		errCh <- err
	}()

	msgs := readUntilReady(t, client)
	if err := <-errCh; err != nil {
		t.Fatal(err)
	}

	if msgs[0].Type != protocol.MsgRowDescription {
		t.Fatalf("first %q", msgs[0].Type)
	}
	var rows int
	var tag string
	for _, m := range msgs {
		switch m.Type {
		case protocol.MsgDataRow:
			rows++
		case protocol.MsgCommandComplete:
			tag = protocol.CommandTag(m)
		}
	}
	if rows != 3 || tag != "SELECT 3" {
		t.Fatalf("rows=%d tag=%q", rows, tag)
	}

	for _, span := range recorder.Ended() {
		if span.Name() == "merge" {
			for _, attr := range span.Attributes() {
				if attr.Key == "shard" {
					t.Fatalf("merge span unexpectedly has a shard attribute: %q", attr.Value.AsString())
				}
			}
			return
		}
	}
	t.Fatal("no merge span recorded")
}

func TestExecuteSortsAndCuts(t *testing.T) {
	s0 := startShard(t, canned{tableOID: 11, rows: []string{"c", "a"}, tag: "SELECT 2"})
	s1 := startShard(t, canned{tableOID: 22, rows: []string{"b"}, tag: "SELECT 1"})

	client, server := net.Pipe()
	t.Cleanup(func() {
		client.Close()
		server.Close()
	})
	client.SetDeadline(time.Now().Add(5 * time.Second))

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	errCh := make(chan error, 1)
	go func() {
		_, err := Execute(ctx, Request{
			Shards: []config.ShardConfig{
				{Name: "s0", Addr: s0},
				{Name: "s1", Addr: s1},
			},
			Startup: testStartup(),
			Query:   &protocol.Message{Type: protocol.MsgQuery, Payload: []byte("SELECT name FROM users ORDER BY name LIMIT 2\x00")},
			Client:  server,
			Sort:    []query.SortKey{{Column: "name"}},
			Limit:   2,
		})
		errCh <- err
	}()

	msgs := readUntilReady(t, client)
	if err := <-errCh; err != nil {
		t.Fatal(err)
	}

	var got []string
	var tag string
	for _, m := range msgs {
		switch m.Type {
		case protocol.MsgDataRow:
			cols, err := protocol.ParseDataRow(m)
			if err != nil {
				t.Fatal(err)
			}
			got = append(got, string(cols[0]))
		case protocol.MsgCommandComplete:
			tag = protocol.CommandTag(m)
		}
	}

	if strings.Join(got, ",") != "a,b" || tag != "SELECT 2" {
		t.Fatalf("rows=%v tag=%q", got, tag)
	}
}

func TestExecuteShardErrorFailsQuery(t *testing.T) {
	s0 := startShard(t, canned{tableOID: 11, rows: []string{"a"}, tag: "SELECT 1"})
	s1 := startShard(t, canned{errMsg: protocol.ErrorResponse("42P01", "missing")})

	client, server := net.Pipe()
	t.Cleanup(func() { client.Close(); server.Close() })
	client.SetDeadline(time.Now().Add(5 * time.Second))

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	errCh := make(chan error, 1)
	go func() {
		_, err := Execute(ctx, Request{
			Shards: []config.ShardConfig{
				{Name: "s0", Addr: s0},
				{Name: "s1", Addr: s1},
			},
			Startup: testStartup(),
			Query:   &protocol.Message{Type: protocol.MsgQuery, Payload: []byte("SELECT name FROM users\x00")},
			Client:  server,
			Limit:   -1,
		})
		errCh <- err
	}()

	msgs := readUntilReady(t, client)
	if err := <-errCh; err != nil {
		t.Fatal(err)
	}
	if msgs[0].Type != protocol.MsgErrorResponse {
		t.Fatalf("got %q, want ErrorResponse", msgs[0].Type)
	}
}

func TestExecuteShardErrorRecordsSQLState(t *testing.T) {
	s0 := startShard(t, canned{tableOID: 11, rows: []string{"a"}, tag: "SELECT 1"})
	s1 := startShard(t, canned{errMsg: protocol.ErrorResponse("42P01", "relation \"secret_literal\" missing")})

	client, server := net.Pipe()
	t.Cleanup(func() { client.Close(); server.Close() })
	client.SetDeadline(time.Now().Add(5 * time.Second))

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	outCh := make(chan audit.Outcome, 1)
	go func() {
		out, _ := Execute(ctx, Request{
			Shards: []config.ShardConfig{
				{Name: "s0", Addr: s0},
				{Name: "s1", Addr: s1},
			},
			Startup: testStartup(),
			Query:   &protocol.Message{Type: protocol.MsgQuery, Payload: []byte("SELECT name FROM users\x00")},
			Client:  server,
			Limit:   -1,
		})
		outCh <- out
	}()

	readUntilReady(t, client)
	out := <-outCh
	if out.SQLState != "42P01" {
		t.Fatalf("SQLState = %q, want 42P01", out.SQLState)
	}
	if strings.Contains(out.Reason, "secret_literal") {
		t.Fatalf("reason copies the backend message: %q", out.Reason)
	}
}

func TestExecuteSlowShardTimesOut(t *testing.T) {
	goleak.VerifyNone(t)

	s0 := startShard(t, canned{hang: true})
	s1 := startShard(t, canned{hang: true})

	client, server := net.Pipe()
	t.Cleanup(func() { client.Close(); server.Close() })
	client.SetDeadline(time.Now().Add(time.Second))

	timeout := 200 * time.Millisecond
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	errCh := make(chan error, 1)
	start := time.Now()
	go func() {
		_, err := Execute(ctx, Request{
			Shards: []config.ShardConfig{
				{Name: "s0", Addr: s0},
				{Name: "s1", Addr: s1},
			},
			Startup: testStartup(),
			Query:   &protocol.Message{Type: protocol.MsgQuery, Payload: []byte("SELECT name FROM users\x00")},
			Client:  server,
			Limit:   -1,
		})
		errCh <- err
	}()

	msgs := readUntilReady(t, client)
	if err := <-errCh; err != nil {
		t.Fatal(err)
	}
	elapsed := time.Since(start)
	if elapsed >= time.Second {
		t.Fatalf("took %s, want well under 1s", elapsed)
	}
	if msgs[0].Type != protocol.MsgErrorResponse {
		t.Fatalf("got %q, want ErrorResponse", msgs[0].Type)
	}
	if !bytes.Contains(msgs[0].Payload, []byte(protocol.SQLStateQueryCanceled)) {
		t.Fatalf("error does not carry %s: %q", protocol.SQLStateQueryCanceled, msgs[0].Payload)
	}
}

func TestExecuteCancelsSiblings(t *testing.T) {
	goleak.VerifyNone(t)

	s0 := startShard(t, canned{errMsg: protocol.ErrorResponse("42P01", "missing")})
	s1 := startShard(t, canned{hang: true})

	client, server := net.Pipe()
	t.Cleanup(func() { client.Close(); server.Close() })
	client.SetDeadline(time.Now().Add(time.Second))

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	errCh := make(chan error, 1)
	start := time.Now()
	go func() {
		_, err := Execute(ctx, Request{
			Shards: []config.ShardConfig{
				{Name: "s0", Addr: s0},
				{Name: "s1", Addr: s1},
			},
			Startup: testStartup(),
			Query:   &protocol.Message{Type: protocol.MsgQuery, Payload: []byte("SELECT name FROM users\x00")},
			Client:  server,
			Limit:   -1,
		})
		errCh <- err
	}()

	msgs := readUntilReady(t, client)
	if err := <-errCh; err != nil {
		t.Fatal(err)
	}
	elapsed := time.Since(start)
	if elapsed >= time.Second {
		t.Fatalf("took %s, cancel path is not stopping the hanging shard", elapsed)
	}
	if msgs[0].Type != protocol.MsgErrorResponse {
		t.Fatalf("got %q, want ErrorResponse", msgs[0].Type)
	}
	if !bytes.Contains(msgs[0].Payload, []byte("42P01")) {
		t.Fatalf("want backend 42P01, got %q", msgs[0].Payload)
	}
}

type canned struct {
	tableOID uint32
	rows     []string
	tag      string
	errMsg   *protocol.Message
	hang     bool
}

func startShard(t *testing.T, c canned) string {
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
		protocol.WriteMessage(conn, protocol.AuthenticationOk())
		protocol.WriteMessage(conn, protocol.ReadyForQuery(protocol.TxIdle))
		if _, err := protocol.ReadMessage(conn); err != nil {
			return
		}
		if c.hang {
			// Block until the proxy closes the conn. A sleep would keep this
			// goroutine alive after the test, and goleak would blame production.
			io.Copy(io.Discard, conn)
			return
		}
		if c.errMsg != nil {
			protocol.WriteMessage(conn, c.errMsg)
			protocol.WriteMessage(conn, protocol.ReadyForQuery(protocol.TxIdle))
			return
		}
		protocol.WriteMessage(conn, rowDesc("name", 25, c.tableOID))
		for _, row := range c.rows {
			protocol.WriteMessage(conn, dataRow(row))
		}
		protocol.WriteMessage(conn, protocol.CommandComplete(c.tag))
		protocol.WriteMessage(conn, protocol.ReadyForQuery(protocol.TxIdle))
	}()

	return ln.Addr().String()
}

func resultMsgs(tableOID uint32, row, tag string) []*protocol.Message {
	return resultMsgsNamed("name", tableOID, row, tag)
}

func resultMsgsNamed(name string, tableOID uint32, row, tag string) []*protocol.Message {
	return []*protocol.Message{
		rowDesc(name, 25, tableOID),
		dataRow(row),
		protocol.CommandComplete(tag),
	}
}

func rowDesc(name string, typeOID, tableOID uint32) *protocol.Message {
	var buf bytes.Buffer
	binary.Write(&buf, binary.BigEndian, int16(1))
	buf.WriteString(name)
	buf.WriteByte(0)
	binary.Write(&buf, binary.BigEndian, tableOID)
	binary.Write(&buf, binary.BigEndian, int16(1))
	binary.Write(&buf, binary.BigEndian, typeOID)
	binary.Write(&buf, binary.BigEndian, int16(8))
	binary.Write(&buf, binary.BigEndian, int32(-1))
	binary.Write(&buf, binary.BigEndian, int16(0))
	return &protocol.Message{Type: protocol.MsgRowDescription, Payload: buf.Bytes()}
}

func dataRow(s string) *protocol.Message {
	var buf bytes.Buffer
	binary.Write(&buf, binary.BigEndian, int16(1))
	binary.Write(&buf, binary.BigEndian, int32(len(s)))
	buf.WriteString(s)
	return &protocol.Message{Type: protocol.MsgDataRow, Payload: buf.Bytes()}
}

func testStartup() []byte {
	var body bytes.Buffer
	binary.Write(&body, binary.BigEndian, int32(protocol.ProtocolV30))
	body.WriteString("user\x00test\x00\x00")
	startup := make([]byte, 4, 4+body.Len())
	binary.BigEndian.PutUint32(startup, uint32(4+body.Len()))
	return append(startup, body.Bytes()...)
}

func readUntilReady(t *testing.T, r io.Reader) []*protocol.Message {
	t.Helper()
	var msgs []*protocol.Message
	for {
		msg, err := protocol.ReadMessage(r)
		if err != nil {
			t.Fatal(err)
		}
		msgs = append(msgs, msg)
		if msg.Type == protocol.MsgReadyForQuery {
			return msgs
		}
	}
}

func intResult(name string, ids ...int) shardResult {
	msgs := []*protocol.Message{rowDesc("id", 23, 1)}
	for _, id := range ids {
		msgs = append(msgs, dataRow(strconv.Itoa(id)))
	}
	msgs = append(msgs, protocol.CommandComplete(fmt.Sprintf("SELECT %d", len(ids))))
	return shardResult{name: name, kind: ok, msgs: msgs}
}

func stringResult(name string, strs ...string) shardResult {
	msgs := []*protocol.Message{rowDesc("name", oidVarchar, 1)}
	for _, str := range strs {
		msgs = append(msgs, dataRow(str))
	}
	msgs = append(msgs, protocol.CommandComplete(fmt.Sprintf("SELECT %d", len(strs))))
	return shardResult{name: name, kind: ok, msgs: msgs}
}

func nullDataRow() *protocol.Message {
	var buf bytes.Buffer
	binary.Write(&buf, binary.BigEndian, int16(1))
	binary.Write(&buf, binary.BigEndian, int32(-1))
	return &protocol.Message{Type: protocol.MsgDataRow, Payload: buf.Bytes()}
}

// A nil pointer is a NULL id. The numbers are real integers.
func nullableIntResult(name string, ids ...*int) shardResult {
	msgs := []*protocol.Message{rowDesc("id", 23, 1)}
	for _, id := range ids {
		if id == nil {
			msgs = append(msgs, nullDataRow())
			continue
		}
		msgs = append(msgs, dataRow(strconv.Itoa(*id)))
	}
	msgs = append(msgs, protocol.CommandComplete(fmt.Sprintf("SELECT %d", len(ids))))
	return shardResult{name: name, kind: ok, msgs: msgs}
}

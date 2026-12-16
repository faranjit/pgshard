package protocol

import (
	"bytes"
	"errors"
	"maps"
	"testing"
)

func TestReadMessage(t *testing.T) {
	in := bytes.NewReader([]byte{'Q', 0, 0, 0, 11, 'S', 'E', 'L', 'E', 'C', 'T', 0})
	msg, err := ReadMessage(in)
	if err != nil {
		t.Fatal(err)
	}
	if msg.Type != 'Q' || msg.QueryString() != "SELECT" {
		t.Errorf("got %q %q", msg.Type, msg.QueryString())
	}
}

func TestReadMessageRejectsBadLength(t *testing.T) {
	in := bytes.NewReader([]byte{'Q', 0, 0, 0, 2})
	if _, err := ReadMessage(in); !errors.Is(err, ErrMessageTooLarge) {
		t.Errorf("expected ErrMessageTooLarge, got %v", err)
	}
}

func TestIsAuthOk(t *testing.T) {
	if !IsAuthOk(AuthenticationOk()) {
		t.Error("AuthenticationOk not recognised")
	}
	sasl := &Message{Type: MsgAuthentication, Payload: []byte{0, 0, 0, 10}}
	if IsAuthOk(sasl) {
		t.Error("SASL request treated as ok")
	}
	if IsAuthOk(&Message{Type: MsgAuthentication}) {
		t.Error("empty payload treated as ok")
	}
}

func TestErrorCode(t *testing.T) {
	tests := []struct {
		name string
		msg  *Message
		want string
	}{
		{"error response", ErrorResponse("42P01", "relation does not exist"), "42P01"},
		{"no code field", &Message{Type: MsgErrorResponse, Payload: []byte("SERROR\x00Mboom\x00\x00")}, ""},
		{"truncated code", &Message{Type: MsgErrorResponse, Payload: []byte("SERROR\x00C42P")}, ""},
		{"empty payload", &Message{Type: MsgErrorResponse}, ""},
		// A notice has the same field layout and its own C field. It is not an error.
		{"notice response", &Message{Type: MsgNoticeResponse, Payload: []byte("SNOTICE\x00C00000\x00\x00")}, ""},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := ErrorCode(tt.msg); got != tt.want {
				t.Errorf("ErrorCode = %q, want %q", got, tt.want)
			}
		})
	}
}

// Both severity fields must match: S may be localized, V never is, and libpq reads V when it is there.
// A FATAL with S=FATAL and V=ERROR would look like a usable session to one client and a dead one to another.
func TestErrorResponseFields(t *testing.T) {
	const shutdown = "terminating connection due to administrator command"
	tests := []struct {
		name     string
		msg      *Message
		severity string
		code     string
		message  string
	}{
		{"error", ErrorResponse(SQLStateFeatureNotSupported, "not supported"), "ERROR", "0A000", "not supported"},
		{"fatal admin shutdown", FatalResponse(SQLStateAdminShutdown, shutdown), "FATAL", "57P01", shutdown},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := errorFields(t, tt.msg)
			want := map[byte]string{
				ErrorSeverity:         tt.severity,
				ErrorNonLocalSeverity: tt.severity,
				ErrorSqlStateCode:     tt.code,
				ErrorMessage:          tt.message,
			}
			if !maps.Equal(got, want) {
				t.Errorf("fields = %q, want %q", got, want)
			}
		})
	}
}

// errorFields decodes an ErrorResponse payload into its fields by type byte.
// It fails the test if a field is not terminated or the payload does not end
// with exactly one zero byte.
func errorFields(t *testing.T, m *Message) map[byte]string {
	t.Helper()
	if m.Type != MsgErrorResponse {
		t.Fatalf("type = %q, want %q", m.Type, MsgErrorResponse)
	}

	fields := map[byte]string{}
	b := m.Payload
	for len(b) > 0 && b[0] != 0 {
		end := bytes.IndexByte(b[1:], 0)
		if end < 0 {
			t.Fatalf("field %q is not terminated", b[0])
		}
		fields[b[0]] = string(b[1 : 1+end])
		b = b[1+end+1:]
	}
	if !bytes.Equal(b, []byte{0}) {
		t.Fatalf("payload ends with %q, want one zero byte", b)
	}
	return fields
}

package protocol

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"strings"
)

const (
	MsgAuthentication     = 'R'
	MsgEmptyQueryResponse = 'I'
	MsgErrorResponse      = 'E'
	MsgNoSsl              = 'N'
	MsgQuery              = 'Q'
	MsgReadyForQuery      = 'Z'
	MsgTerminate          = 'X'
	// might need these later
	MsgBackendKeyData           = 'K'
	MsgFunctionCall             = 'F'
	MsgFunctionCallResponse     = 'V'
	MsgNegotiateProtocolVersion = 'v'
	MsgNoData                   = 'n'
	MsgNoticeResponse           = 'N'
	MsgNotificationResponse     = 'A'
	MsgParameterDescription     = 't'
	MsgParameterStatus          = 'S'
	MsgParseComplete            = '1'
	MsgPassword                 = 'p'
	MsgPortalSuspended          = 's'
	MsgRowDescription           = 'T'
	MsgDataRow                  = 'D'
	MsgCommandComplete          = 'C'

	CmdExecute = 'E'
	CmdFlush   = 'H'
	CmdParse   = 'P'

	ErrorSeverity         = 'S'
	ErrorNonLocalSeverity = 'V'
	ErrorTypeError        = "ERROR"
	ErrorTypeFatal        = "FATAL"
	ErrorSqlStateCode     = 'C'
	ErrorMessage          = 'M'

	TxIdle = 'I'

	// SQLSTATE codes used by the proxy.
	SQLStateFeatureNotSupported = "0A000"
	SQLStateSyntaxError         = "42601"
	SQLStateConnectionFailure   = "08006"
	SQLStateQueryCanceled       = "57014"
	SQLStateInsufficientPriv    = "42501"
	SQLStateAdminShutdown       = "57P01"

	authOk = 0

	sslRequestCode = 80877103

	protocolMajor3 = 3
	// Protocol versions are major<<16|minor.
	// 0x00030000 is 3.0, 0x00030002 is 3.2.
	ProtocolV30 = 0x00030000
	ProtocolV32 = 0x00030002

	maxMessageSize = 1 << 24 // 16MB guard against bogus lengths
)

var (
	ErrMessageTooLarge = errors.New("message length out of range")
	ErrBackendAuth     = errors.New("backend requires authentication, which pgshard does not support yet")
)

type Message struct {
	Type    byte
	Payload []byte
}

// QueryString extracts the SQL from a 'Q' message.
func (m *Message) QueryString() string {
	return string(bytes.TrimRight(m.Payload, "\x00"))
}

// Encode returns the full wire representation: type, length, payload.
func (m *Message) Encode() []byte {
	out := make([]byte, 5+len(m.Payload))
	out[0] = m.Type
	binary.BigEndian.PutUint32(out[1:5], uint32(4+len(m.Payload)))
	copy(out[5:], m.Payload)
	return out
}

func ReadMessage(r io.Reader) (*Message, error) {
	header := make([]byte, 5)
	if _, err := io.ReadFull(r, header); err != nil {
		return nil, err
	}

	length := binary.BigEndian.Uint32(header[1:5])
	if length < 4 || length > maxMessageSize {
		return nil, fmt.Errorf("%w: %d", ErrMessageTooLarge, length)
	}

	payload := make([]byte, length-4)
	if _, err := io.ReadFull(r, payload); err != nil {
		return nil, err
	}

	return &Message{Type: header[0], Payload: payload}, nil
}

func WriteMessage(w io.Writer, message *Message) error {
	_, err := w.Write(message.Encode())
	return err
}

type StartupMessage struct {
	Raw            []byte            // full bytes for replay to a backend
	Params         map[string]string // user, db, app name, etc
	NeedsDowngrade bool
	UnknownOptions []string
}

// NegotiateProtocolVersion tells the client the newest protocol version
// we support for the major version it requested. The value is encoded
// as major<<16|minor, the same as in the StartupMessage.
func NegotiateProtocolVersion(version int32, unrecognized []string) *Message {
	var buf bytes.Buffer
	binary.Write(&buf, binary.BigEndian, version)
	binary.Write(&buf, binary.BigEndian, int32(len(unrecognized)))
	for _, opt := range unrecognized {
		buf.WriteString(opt)
		buf.WriteByte(0)
	}
	return &Message{Type: MsgNegotiateProtocolVersion, Payload: buf.Bytes()}
}

// ReadStartup handles the optional SSLRequest, replying 'N' to decline TLS.
func ReadStartup(rw io.ReadWriter) (*StartupMessage, error) {
	raw, err := readStartupFrame(rw)
	if err != nil {
		return nil, err
	}

	// first 4 bytes is the length of the message
	// next 4 bytes might be the ssl request code
	if binary.BigEndian.Uint32(raw[4:8]) == sslRequestCode {
		if _, err := rw.Write([]byte{MsgNoSsl}); err != nil {
			return nil, err
		}

		if raw, err = readStartupFrame(rw); err != nil {
			return nil, err
		}
	}

	version := binary.BigEndian.Uint32(raw[4:8])
	major := version >> 16
	minor := version & 0xffff

	if major != protocolMajor3 {
		return nil, fmt.Errorf("unsupported protocol major version %d", major)
	}

	sm := &StartupMessage{Raw: raw, Params: parseParams(raw[8:])}

	if minor > 0 {
		sm.NeedsDowngrade = true
		sm.UnknownOptions = getUnknownOptions(sm.Params)
		// pin the replayed message to protocolV30 to the backend agrees with the client
		binary.BigEndian.PutUint32(sm.Raw[4:8], ProtocolV30)
	}

	return sm, nil
}

func readStartupFrame(r io.Reader) ([]byte, error) {
	header := make([]byte, 4)
	if _, err := io.ReadFull(r, header); err != nil {
		return nil, err
	}

	length := binary.BigEndian.Uint32(header)
	if length < 8 || length > maxMessageSize {
		return nil, fmt.Errorf("%w: %d", ErrMessageTooLarge, length)
	}

	// Keep header and payload together so Raw can be replayed verbatim.
	raw := make([]byte, length)
	copy(raw, header)

	if _, err := io.ReadFull(r, raw[4:]); err != nil {
		return nil, err
	}

	return raw, nil
}

func AuthenticationOk() *Message {
	return &Message{Type: MsgAuthentication, Payload: []byte{0, 0, 0, 0}}
}

// IsAuthOk reports whether an 'R' message is AuthenticationOk.
// Any other auth code means the backend wants credentials.
func IsAuthOk(m *Message) bool {
	return m.Type == MsgAuthentication &&
		len(m.Payload) >= 4 &&
		binary.BigEndian.Uint32(m.Payload[:4]) == authOk
}

// DrainUntilReady swallows a backend's startup chatter. If the backend
// rejects the startup, its ErrorResponse is returned so the client can see it.
func DrainUntilReady(backend io.Reader) (*Message, error) {
	for {
		msg, err := ReadMessage(backend)
		if err != nil {
			return nil, err
		}

		switch msg.Type {
		case MsgReadyForQuery:
			return nil, nil
		case MsgErrorResponse:
			return msg, nil
		case MsgAuthentication:
			// Without this check we would wait forever for a password we never send.
			if !IsAuthOk(msg) {
				return nil, ErrBackendAuth
			}
		}
	}
}

func ReadyForQuery(status byte) *Message {
	return &Message{Type: MsgReadyForQuery, Payload: []byte{status}}
}

// EmptyQueryResponse builds an 'I' message. Postgres sends it instead of an
// error when the query string holds no statement, then ReadyForQuery.
func EmptyQueryResponse() *Message {
	return &Message{Type: MsgEmptyQueryResponse}
}

// ErrorResponse builds an 'E' message with severity ERROR. code is a SQLSTATE,
// e.g. "0A000". The session stays usable after it.
func ErrorResponse(code, message string) *Message {
	return errorResponse(ErrorTypeError, code, message)
}

// FatalResponse builds an 'E' message with severity FATAL: the server ends
// the session after it, and no ReadyForQuery follows.
func FatalResponse(code, message string) *Message {
	return errorResponse(ErrorTypeFatal, code, message)
}

// ErrorCode returns the SQLSTATE from an ErrorResponse, or "" if it has none.
// The payload is fields of one type byte and a null-terminated string, ended
// by a zero type byte. A malformed payload also gives "": the caller only
// records the code, and "" already means unknown there.
func ErrorCode(m *Message) string {
	if m.Type != MsgErrorResponse {
		return ""
	}

	b := m.Payload
	for len(b) > 0 && b[0] != 0 {
		field := b[0]
		end := bytes.IndexByte(b[1:], 0)
		if end < 0 {
			return ""
		}
		if field == ErrorSqlStateCode {
			return string(b[1 : 1+end])
		}
		b = b[1+end+1:]
	}
	return ""
}

// errorResponse writes the severity twice: S may be localized, V never is
// (protocol 3.0, Postgres 9.6 and later), and clients prefer V when present.
func errorResponse(severity, code, message string) *Message {
	var buf bytes.Buffer

	writeField := func(t byte, s string) {
		buf.WriteByte(t)
		buf.WriteString(s)
		buf.WriteByte(0)
	}

	writeField(ErrorSeverity, severity)
	writeField(ErrorNonLocalSeverity, severity)
	writeField(ErrorSqlStateCode, code)
	writeField(ErrorMessage, message)
	buf.WriteByte(0) // terminate

	return &Message{Type: MsgErrorResponse, Payload: buf.Bytes()}
}

func parseParams(b []byte) map[string]string {
	params := make(map[string]string)
	tokens := bytes.Split(b, []byte{0})
	for i := 0; i < len(tokens)-1; i += 2 {
		if len(tokens[i]) == 0 {
			break
		}

		params[string(tokens[i])] = string(tokens[i+1])
	}

	return params
}

func getUnknownOptions(params map[string]string) []string {
	var unknownOptions []string
	for key := range params {
		// Protocol-level negotiation options always begin with "_pq_."
		// Since pgshard doesn't support any of these yet, we treat all of them as unknown.
		if strings.HasPrefix(key, "_pq_.") {
			unknownOptions = append(unknownOptions, key)
		}
	}

	return unknownOptions
}

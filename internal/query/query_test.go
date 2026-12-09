package query

import (
	"errors"
	"strings"
	"testing"
)

// A syntax error is told apart from the other parse failures, so the proxy can
// answer it with 42601 instead of the generic feature-not-supported code.
func TestParseErrorKinds(t *testing.T) {
	tests := []struct {
		sql    string
		empty  bool
		multi  bool
		syntax bool
	}{
		{"SELECT * FROM t WHERE ssn = 'x' 'y'", false, false, true},
		{"SELECT * FROM t WHERE ssn = 'x", false, false, true},
		{"SELECT * FROM t WHERE", false, false, true},
		{"", true, false, false},
		{"   ", true, false, false},
		{"SELECT 1; SELECT 2", false, true, false},
	}

	for _, tt := range tests {
		_, err := Parse(tt.sql)
		if err == nil {
			t.Errorf("Parse(%q) error = nil, want a parse error", tt.sql)
			continue
		}

		if got := errors.Is(err, ErrEmptyQuery); got != tt.empty {
			t.Errorf("Parse(%q) ErrEmptyQuery = %v, want %v", tt.sql, got, tt.empty)
		}
		if got := errors.Is(err, ErrMultiStatement); got != tt.multi {
			t.Errorf("Parse(%q) ErrMultiStatement = %v, want %v", tt.sql, got, tt.multi)
		}
		var syntaxErr *SyntaxError
		if got := errors.As(err, &syntaxErr); got != tt.syntax {
			t.Errorf("Parse(%q) SyntaxError = %v, want %v", tt.sql, got, tt.syntax)
		}
	}
}

func TestParse(t *testing.T) {
	tests := []struct {
		sql    string
		op     Op
		tables string // comma joined, for readable diffs
	}{
		{"SELECT * FROM users WHERE id = 4", OpSelect, "users"},
		{"SELECT * FROM Users", OpSelect, "users"},
		{"SELECT * FROM public.users", OpSelect, "users"},
		{"INSERT INTO users (id, name) VALUES (4, 'a')", OpInsert, "users"},
		{"UPDATE users SET name = 'a' WHERE id = 4", OpUpdate, "users"},
		{"DELETE FROM users WHERE id = 4", OpDelete, "users"},
		{"SELECT 1", OpSelect, ""},
		{"SELECT * FROM users u JOIN orders o ON u.id = o.user_id", OpSelect, "orders,users"},
		{"SELECT * FROM users, orders", OpSelect, "orders,users"},
		{"SELECT * FROM (SELECT * FROM users) x", OpSelect, "users"},
		{"SELECT (SELECT secret FROM secrets LIMIT 1) FROM users", OpSelect, "secrets,users"},
		{"SELECT * FROM users WHERE id IN (SELECT 1 FROM secrets)", OpSelect, "secrets,users"},
		{"INSERT INTO users (id, name) VALUES (4, (SELECT secret FROM secrets))", OpInsert, "secrets,users"},
		{"TRUNCATE users", OpOther, "users"},
		{"DROP TABLE users", OpOther, ""},
		{"BEGIN", OpOther, ""},
	}

	for _, tt := range tests {
		stmt, err := Parse(tt.sql)
		if err != nil {
			t.Errorf("%q: unexpected error: %v", tt.sql, err)
			continue
		}
		if stmt.Op != tt.op {
			t.Errorf("%q: op = %s, want %s", tt.sql, stmt.Op, tt.op)
		}
		if got := strings.Join(stmt.Tables, ","); got != tt.tables {
			t.Errorf("%q: tables = %q, want %q", tt.sql, got, tt.tables)
		}
	}
}

func TestParseRejects(t *testing.T) {
	tests := []struct {
		sql  string
		want error
	}{
		{"", ErrEmptyQuery},
		{"   ", ErrEmptyQuery},
		{"SELECT 1; DELETE FROM users", ErrMultiStatement},
	}

	for _, tt := range tests {
		if _, err := Parse(tt.sql); !errors.Is(err, tt.want) {
			t.Errorf("%q: got %v, want %v", tt.sql, err, tt.want)
		}
	}
}

func TestParseRejectsGarbage(t *testing.T) {
	if _, err := Parse("this is not sql"); err == nil {
		t.Error("expected a parse error")
	}
}

func TestInspectFlags(t *testing.T) {
	tests := []struct {
		sql   string
		check func(*testing.T, *Statement)
	}{
		{"SELECT count(*) + 1 FROM users", func(t *testing.T, s *Statement) {
			if !s.HasAggregate {
				t.Fatal("want HasAggregate")
			}
		}},
		{"SELECT coalesce(max(id), 0) FROM users", func(t *testing.T, s *Statement) {
			if !s.HasAggregate {
				t.Fatal("want HasAggregate")
			}
		}},
		{"SELECT * FROM (SELECT count(*) FROM users) x", func(t *testing.T, s *Statement) {
			if !s.HasSubquery || !s.HasAggregate {
				t.Fatalf("subquery=%v aggregate=%v", s.HasSubquery, s.HasAggregate)
			}
		}},
		{"WITH c AS (SELECT count(*) AS n FROM users) SELECT n FROM c", func(t *testing.T, s *Statement) {
			if !s.HasCTE {
				t.Fatal("want HasCTE")
			}
		}},
		{"SELECT id FROM users UNION ALL SELECT id FROM users", func(t *testing.T, s *Statement) {
			if !s.HasSetOp {
				t.Fatal("want HasSetOp")
			}
		}},
		{"SELECT (SELECT count(*) FROM users)", func(t *testing.T, s *Statement) {
			if !s.HasSubquery || !s.HasAggregate {
				t.Fatalf("subquery=%v aggregate=%v", s.HasSubquery, s.HasAggregate)
			}
		}},
	}

	for _, tt := range tests {
		stmt, err := Parse(tt.sql)
		if err != nil {
			t.Fatalf("%q: %v", tt.sql, err)
		}
		t.Run(tt.sql, func(t *testing.T) { tt.check(t, stmt) })
	}
}

func TestTopOrderLimit(t *testing.T) {
	tests := []struct {
		sql           string
		sort          []SortKey
		limit         int64
		sortRejected  bool
		limitRejected bool
	}{
		{"SELECT * FROM users", nil, -1, false, false},
		{"SELECT * FROM users ORDER BY id", []SortKey{{Column: "id"}}, -1, false, false},
		{"SELECT * FROM users ORDER BY id DESC", []SortKey{{Column: "id", Desc: true, NullsFirst: true}}, -1, false, false},
		{"SELECT * FROM users ORDER BY id NULLS FIRST", []SortKey{{Column: "id", NullsFirst: true}}, -1, false, false},
		{"SELECT * FROM users ORDER BY id DESC NULLS LAST", []SortKey{{Column: "id", Desc: true}}, -1, false, false},
		{"SELECT * FROM users ORDER BY a, b DESC", []SortKey{{Column: "a"}, {Column: "b", Desc: true, NullsFirst: true}}, -1, false, false},
		{"SELECT * FROM users ORDER BY users.name", []SortKey{{Column: "name"}}, -1, false, false},
		{`SELECT * FROM users ORDER BY "ID"`, []SortKey{{Column: "ID"}}, -1, false, false},
		{"SELECT * FROM users ORDER BY lower(name)", nil, -1, true, false},
		{"SELECT * FROM users ORDER BY 1", nil, -1, true, false},
		{"SELECT * FROM users ORDER BY id USING >", nil, -1, true, false},
		{"SELECT * FROM users ORDER BY a, lower(name)", nil, -1, true, false},
		{"SELECT * FROM users LIMIT 5", nil, 5, false, false},
		{"SELECT * FROM users LIMIT ALL", nil, -1, false, false},
		{"SELECT * FROM users LIMIT 0", nil, 0, false, false},
		{"SELECT * FROM users LIMIT $1", nil, -1, false, true},
		{"SELECT * FROM users LIMIT -1", nil, -1, false, true},
		{"SELECT * FROM users ORDER BY id FETCH FIRST 1 ROWS WITH TIES", []SortKey{{Column: "id"}}, -1, false, true},
	}
	for _, tt := range tests {
		stmt, err := Parse(tt.sql)
		if err != nil {
			t.Errorf("%q: %v", tt.sql, err)
			continue
		}
		if stmt.SortRejected != tt.sortRejected || stmt.LimitRejected != tt.limitRejected || stmt.TopLimit != tt.limit {
			t.Errorf("%q: rejected sort=%v limit=%v top=%d", tt.sql, stmt.SortRejected, stmt.LimitRejected, stmt.TopLimit)
		}
		if len(stmt.TopSort) != len(tt.sort) {
			t.Errorf("%q: sort %#v", tt.sql, stmt.TopSort)
			continue
		}
		for i := range tt.sort {
			if stmt.TopSort[i] != tt.sort[i] {
				t.Errorf("%q: key %d got %#v want %#v", tt.sql, i, stmt.TopSort[i], tt.sort[i])
			}
		}
	}
}

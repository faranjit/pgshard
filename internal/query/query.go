package query

import (
	"errors"
	"fmt"
	"slices"
	"strings"

	pg_query "github.com/pganalyze/pg_query_go/v6"
)

type Op string

const (
	OpSelect Op = "SELECT"
	OpInsert Op = "INSERT"
	OpUpdate Op = "UPDATE"
	OpDelete Op = "DELETE"
	OpOther  Op = "OTHER"
)

var (
	ErrEmptyQuery     = errors.New("empty query")
	ErrMultiStatement = errors.New("multiple statements in one message are not supported")
)

// SyntaxError is a statement the PostgreSQL parser rejected. It is separate
// from ErrEmptyQuery and ErrMultiStatement so a caller can answer a syntax
// error with SQLSTATE 42601 instead of the generic feature-not-supported code.
type SyntaxError struct {
	Err error
}

func (e *SyntaxError) Error() string { return e.Err.Error() }

func (e *SyntaxError) Unwrap() error { return e.Err }

type Statement struct {
	SQL           string
	Node          *pg_query.Node
	Op            Op
	Tables        []string  // every RangeVar, lowercased, schema dropped, sorted
	Funcs         []string  // every FuncCall name, lowercased
	TopSort       []SortKey // empty means no ORDER BY
	TopLimit      int64     // -1 means no LIMIT
	SortRejected  bool      // true means ORDER BY rejected
	LimitRejected bool      // true means LIMIT rejected

	HasSubquery  bool
	HasCTE       bool
	HasSetOp     bool
	HasOffset    bool
	HasDistinct  bool
	HasGroupBy   bool
	HasAggregate bool
	HasWindow    bool

	// First arguments of current_setting that are string constants.
	// A call with a non-constant argument sets HasNonConstSetting.
	SettingKeys        []string
	HasNonConstSetting bool
}

// Parse analyses a single SQL statement.
//
// Multi statement messages are rejected. The simple query protocol allows
// "SELECT 1; DELETE FROM users" in one message, and anything that inspects only
// the first statement would let the second one through untouched.
func Parse(sql string) (*Statement, error) {
	tree, err := pg_query.Parse(sql)
	if err != nil {
		return nil, fmt.Errorf("parse query: %w", &SyntaxError{Err: err})
	}

	switch len(tree.Stmts) {
	case 0:
		return nil, ErrEmptyQuery
	case 1:
	default:
		return nil, ErrMultiStatement
	}

	node := tree.Stmts[0].Stmt
	stmt := &Statement{SQL: sql, Node: node, Op: opOf(node), TopLimit: -1} // by default, no LIMIT or ORDER BY
	inspect(stmt)
	readTopSelect(stmt)
	return stmt, nil
}

func opOf(node *pg_query.Node) Op {
	switch {
	case node.GetSelectStmt() != nil:
		return OpSelect
	case node.GetInsertStmt() != nil:
		return OpInsert
	case node.GetUpdateStmt() != nil:
		return OpUpdate
	case node.GetDeleteStmt() != nil:
		return OpDelete
	}
	return OpOther
}

func relation(rv *pg_query.RangeVar) []string {
	if rv == nil || rv.Relname == "" {
		return nil
	}
	return []string{strings.ToLower(rv.Relname)}
}

func dedupe(in []string) []string {
	if len(in) < 2 {
		return in
	}

	seen := make(map[string]bool, len(in))
	out := in[:0]
	for _, s := range in {
		if !seen[s] {
			seen[s] = true
			out = append(out, s)
		}
	}
	return out
}

// protobuf Range visits fields in undefined order, so tests and logs
// must not depend on walk order.
func sortedUnique(in []string) []string {
	out := dedupe(in)
	slices.Sort(out)
	return out
}

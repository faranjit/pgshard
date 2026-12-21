package scatter

import (
	"bytes"
	"cmp"
	"errors"
	"fmt"
	"strconv"
)

const (
	oidInt2    uint32 = 21   // smallint
	oidInt4    uint32 = 23   // int
	oidInt8    uint32 = 20   // bigint
	oidText    uint32 = 25   // text
	oidVarchar uint32 = 1043 // varchar
	oidBPChar  uint32 = 1042 // bpchar
)

// SQL integer 10 => sortValue{isInt: true, num: 10}
// SQL text "alice" => sortValue{text: []byte("alice")}
// SQL NULL => sortValue{null: true}
type sortValue struct {
	null  bool
	isInt bool
	num   int64
	text  []byte
}

// decodeSortValue reads one column of a DataRow. raw == nil means NULL.
// Both shards share a type OID, so the caller compares values of one kind.
func decodeSortValue(raw []byte, oid uint32) (sortValue, error) {
	// nil specifically means SQL NULL.
	// It is different from an empty string:
	// nil      = SQL NULL
	// []byte{} = SQL ''
	if raw == nil {
		return sortValue{null: true}, nil
	}

	switch oid {
	case oidInt2, oidInt4, oidInt8:
		n, err := strconv.ParseInt(string(raw), 10, 64)
		if err != nil {
			if errors.Is(err, strconv.ErrRange) {
				return sortValue{}, fmt.Errorf("integer sort value out of range for type oid %d", oid)
			}
			return sortValue{}, fmt.Errorf("invalid integer sort value for type oid %d", oid)
		}
		return sortValue{isInt: true, num: n}, nil
	case oidText, oidVarchar, oidBPChar:
		return sortValue{text: raw}, nil
	default:
		return sortValue{}, fmt.Errorf("cannot sort type oid %d", oid)
	}
}

// compareSortValues returns -1, 0, or 1.
// -1 means a comes first, 1 means a comes after b.
//
// NULL order is decided here and is not affected by desc:
// both NULL: equal
// only a is NULL and nullsFirst: a comes first
// only a is NULL and nulls last: a comes last
// only b is NULL and nullsFirst: b comes first, so this returns 1
// only b is NULL and nulls last: b comes last, so this returns -1
//
// desc flips the number or text result only. ASC NULLS LAST and
// DESC NULLS FIRST were already resolved into nullsFirst by the parser.
func compareSortValues(a, b sortValue, desc, nullsFirst bool) int {
	if a.null || b.null {
		if a.null && b.null {
			return 0
		}

		if a.null {
			if nullsFirst {
				return -1
			}
			return 1
		}

		if nullsFirst {
			return 1
		}

		return -1
	}

	var c int
	if a.isInt {
		c = cmp.Compare(a.num, b.num)
	} else {
		c = bytes.Compare(a.text, b.text)
	}

	if desc {
		return -c
	}

	return c
}

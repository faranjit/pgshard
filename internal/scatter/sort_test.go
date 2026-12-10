package scatter

import (
	"strings"
	"testing"
)

func TestDecodeSortValue(t *testing.T) {
	tests := []struct {
		name    string
		raw     []byte
		oid     uint32
		want    sortValue
		wantErr bool
	}{
		{"null", nil, oidInt4, sortValue{null: true}, false},
		{"int beats text order", []byte("10"), oidInt8, sortValue{isInt: true, num: 10}, false},
		{"negative", []byte("-3"), oidInt2, sortValue{isInt: true, num: -3}, false},
		{"text", []byte("a"), oidText, sortValue{text: []byte("a")}, false},
		{"empty text", []byte{}, oidVarchar, sortValue{text: []byte{}}, false},
		{"bad int", []byte("secret_row_value"), oidInt4, sortValue{}, true},
		{"overflow int", []byte("99999999999999999999999"), oidInt8, sortValue{}, true},
		{"numeric rejected", []byte("1.5"), 1700, sortValue{}, true},
	}

	for _, tt := range tests {
		got, err := decodeSortValue(tt.raw, tt.oid)
		if tt.wantErr {
			if err == nil {
				t.Errorf("%s: expected error, got nil", tt.name)
			} else if len(tt.raw) > 0 && strings.Contains(err.Error(), string(tt.raw)) {
				t.Errorf("%s: error %q leaked raw row value %q", tt.name, err.Error(), string(tt.raw))
			}
			continue
		}

		if err != nil {
			t.Errorf("%s: %v", tt.name, err)
			continue
		}

		if got.null != tt.want.null || got.isInt != tt.want.isInt || got.num != tt.want.num || string(got.text) != string(tt.want.text) {
			t.Errorf("%s: got %+v want %+v", tt.name, got, tt.want)
		}
	}
}

func TestCompareSortValues(t *testing.T) {
	n := func(v int64) sortValue { return sortValue{isInt: true, num: v} }
	s := func(v string) sortValue { return sortValue{text: []byte(v)} }
	null := sortValue{null: true}
	tests := []struct {
		name       string
		a, b       sortValue
		desc       bool
		nullsFirst bool
		want       int
	}{
		{"int text trap", n(10), n(9), false, false, 1},
		{"int asc", n(9), n(10), false, false, -1},
		{"int desc", n(9), n(10), true, true, 1},
		{"text asc", s("a"), s("b"), false, false, -1},
		{"text desc", s("a"), s("b"), true, false, 1},
		{"nulls last on asc", null, n(1), false, false, 1},
		{"nulls first on desc", null, n(1), true, true, -1},
		{"explicit nulls first on asc", null, n(1), false, true, -1},
		{"both null", null, null, false, false, 0},
	}
	for _, tt := range tests {
		got := compareSortValues(tt.a, tt.b, tt.desc, tt.nullsFirst)
		if got != tt.want {
			t.Errorf("%s: got %d want %d", tt.name, got, tt.want)
		}
	}
}

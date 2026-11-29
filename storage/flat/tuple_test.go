package flat

import (
	"bytes"
	"testing"
	"time"
)

func TestCompositeTupleOrderAndRoundTrip(t *testing.T) {
	t1 := time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC)
	t2 := time.Date(2026, 6, 15, 12, 30, 0, 0, time.UTC)

	tuples := [][]any{
		{"a", int64(-100), -3.5, false, t1},
		{"a", int64(-1), -0.1, true, t1},
		{"a", int64(0), 0.0, false, t1},
		{"a", int64(42), 1.5, true, t1},
		{"a", int64(42), 1.5, true, t2},
		{"a\x00b", int64(1), 0.0, false, t1},
		{"b", int64(-999), -100.0, false, t1},
	}

	encoded := make([][]byte, len(tuples))
	for i, tup := range tuples {
		b, err := EncodeCompositeTuple(tup)
		if err != nil {
			t.Fatalf("encode %d failed: %v", i, err)
		}
		encoded[i] = b

		dec, err := DecodeCompositeTuple(b)
		if err != nil {
			t.Fatalf("decode %d failed: %v", i, err)
		}
		if len(dec) != len(tup) {
			t.Fatalf("len mismatch: got %d want %d", len(dec), len(tup))
		}
		for j := range tup {
			if dec[j] != tup[j] {
				t.Fatalf("elem [%d][%d] mismatch: got %#v want %#v", i, j, dec[j], tup[j])
			}
		}
	}

	for i := 0; i < len(encoded)-1; i++ {
		if bytes.Compare(encoded[i], encoded[i+1]) >= 0 {
			t.Fatalf("ordering violated between tuple %d and %d", i, i+1)
		}
	}
}

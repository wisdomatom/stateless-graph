package native

import (
	"bytes"
	"testing"
	"time"

	"github.com/dgraph-io/dgo/v250/protos/api"
	"google.golang.org/protobuf/proto"

	"github.com/wisdomatom/stateless-graph/protos/pb"
)

func TestFacetV2CodecAndLegacyFallback(t *testing.T) {
	now := time.Date(2026, 12, 12, 7, 30, 45, 123456789, time.UTC)
	input := map[string]any{
		"cost":      42,
		"latency":   3.14159,
		"active":    true,
		"tag":       "core-backbone",
		"installed": now,
	}

	raw, err := EncodeFacetsMap(input)
	if err != nil {
		t.Fatalf("EncodeFacetsMap failed: %v", err)
	}
	if len(raw) == 0 || raw[0] != facetV2Magic {
		t.Fatalf("expected Facet V2 magic 0xF2, got %v", raw)
	}

	got := DecodeFacetsBytes(raw)
	if got["cost"] != 42 {
		t.Fatalf("cost mismatch: %#v", got["cost"])
	}
	if got["latency"] != 3.14159 {
		t.Fatalf("latency mismatch: %#v", got["latency"])
	}
	if got["active"] != true {
		t.Fatalf("active mismatch: %#v", got["active"])
	}
	if got["tag"] != "core-backbone" {
		t.Fatalf("tag mismatch: %#v", got["tag"])
	}
	gotTime, ok := got["installed"].(time.Time)
	if !ok || !gotTime.Equal(now) {
		t.Fatalf("installed time mismatch: %#v vs %v", got["installed"], now)
	}

	// Single float helper
	fRaw := EncodeFloatFacet("weight", 12.5)
	fGot := DecodeFacetsBytes(fRaw)
	if fGot["weight"] != 12.5 {
		t.Fatalf("EncodeFloatFacet mismatch: %#v", fGot)
	}

	// Legacy pb.Facets fallback
	legacyBytes, err := proto.Marshal(&pb.Facets{
		Facets: []*api.Facet{
			{Key: "role", Value: []byte("admin"), ValType: api.Facet_STRING},
		},
	})
	if err != nil {
		t.Fatalf("marshal legacy pb.Facets: %v", err)
	}
	legGot := DecodeFacetsBytes(legacyBytes)
	if legGot["role"] != "admin" {
		t.Fatalf("legacy fallback mismatch: %#v", legGot)
	}
}

func TestFacetIndexKeyOrdering(t *testing.T) {
	fAttr := FacetIndexAttrID("Server.connects", "cost")
	kNeg, err := encodeFacetIndexKey(0, fAttr, -10, 100, 200)
	if err != nil {
		t.Fatal(err)
	}
	kZero, err := encodeFacetIndexKey(0, fAttr, 0, 100, 200)
	if err != nil {
		t.Fatal(err)
	}
	kTenA, err := encodeFacetIndexKey(0, fAttr, 10, 100, 200)
	if err != nil {
		t.Fatal(err)
	}
	kTenB, err := encodeFacetIndexKey(0, fAttr, 10, 100, 201)
	if err != nil {
		t.Fatal(err)
	}
	kHundred, err := encodeFacetIndexKey(0, fAttr, 100, 5, 6)
	if err != nil {
		t.Fatal(err)
	}

	if !(bytes.Compare(kNeg, kZero) < 0 &&
		bytes.Compare(kZero, kTenA) < 0 &&
		bytes.Compare(kTenA, kTenB) < 0 &&
		bytes.Compare(kTenB, kHundred) < 0) {
		t.Fatalf("facet index keys are not strictly ordered")
	}
}

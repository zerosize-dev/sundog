package main

import (
	"encoding/json"
	"os"
	"testing"
)

type vectors struct {
	Keys []struct {
		Index uint64 `json:"index"`
		Key   string `json:"key"`
	} `json:"keys"`
	Values []struct {
		Index uint64 `json:"index"`
		Len   uint64 `json:"len"`
		// A []uint8 decodes from base64 alone, and the fixture lists numbers.
		Bytes []uint16 `json:"bytes"`
	} `json:"values"`
	Ops []struct {
		Index uint64 `json:"index"`
		Read  bool   `json:"read"`
		Code  uint64 `json:"code"`
	} `json:"ops"`
}

func readVectors(t *testing.T) vectors {
	t.Helper()
	data, err := os.ReadFile("testdata/vectors.json")
	if err != nil {
		t.Fatal(err)
	}
	var v vectors
	if err := json.Unmarshal(data, &v); err != nil {
		t.Fatal(err)
	}
	if len(v.Keys) == 0 || len(v.Values) == 0 || len(v.Ops) == 0 {
		t.Fatal("the fixture has an empty section")
	}
	return v
}

func TestKeyForMatchesTheVectors(t *testing.T) {
	for _, want := range readVectors(t).Keys {
		if got := keyFor(want.Index); got != want.Key {
			t.Errorf("keyFor(%d) = %q, want %q", want.Index, got, want.Key)
		}
	}
}

func TestValueForMatchesTheVectors(t *testing.T) {
	for _, want := range readVectors(t).Values {
		got := valueFor(want.Index, want.Len)
		if uint64(len(got)) != want.Len || len(want.Bytes) != len(got) {
			t.Fatalf("valueFor(%d, %d) has %d bytes, the vector %d", want.Index, want.Len, len(got), len(want.Bytes))
		}
		for at, b := range got {
			if uint16(b) != want.Bytes[at] {
				t.Fatalf("valueFor(%d, %d)[%d] = %d, want %d", want.Index, want.Len, at, b, want.Bytes[at])
			}
		}
	}
}

func TestDecodeOpMatchesTheVectors(t *testing.T) {
	for _, want := range readVectors(t).Ops {
		index, write := decodeOp(want.Code)
		if index != want.Index || write == want.Read {
			t.Errorf("decodeOp(%d) = %d, %t", want.Code, index, write)
		}
	}
}

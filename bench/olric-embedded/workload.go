package main

import (
	"encoding/binary"
	"fmt"
)

// keyFor is the key for index i: fixed width, so every key costs the same
// bytes.
func keyFor(i uint64) string {
	return fmt.Sprintf("key:%010d", i)
}

// valueFor is a value of n bytes that differs per key: byte at is byte at%8 of
// the little-endian index plus at%251, wrapping at 256.
func valueFor(i, n uint64) []byte {
	var seed [8]byte
	binary.LittleEndian.PutUint64(seed[:], i)
	value := make([]byte, n)
	for at := range value {
		value[at] = seed[at%len(seed)] + byte(at%251)
	}
	return value
}

// decodeOp splits an op code, index*2 plus 1 for a write, into its key index
// and whether it writes.
func decodeOp(code uint64) (index uint64, write bool) {
	return code / 2, code%2 == 1
}

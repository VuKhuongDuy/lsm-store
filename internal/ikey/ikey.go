// Package ikey defines LSMStore's internal key: (userKey, sequence, kind).
package ikey

import "bytes"

// Kind says whether an entry is a written value or a deletion marker (tombstone).
type Kind uint8

const (
	KindDelete Kind = 0
	KindPut    Kind = 1
)

// Compare orders two internal keys.
// Order: userKey ascending; for the same userKey, seq descending (newest first).
// It returns -1 if a sorts before b, 1 if a sorts after b, and 0 if equal.
func Compare(aUser []byte, aSeq uint64, bUser []byte, bSeq uint64) int {
	if c := bytes.Compare(aUser, bUser); c != 0 {
		return c
	}
	switch {
	case aSeq > bSeq:
		return -1
	case aSeq < bSeq:
		return 1
	default:
		return 0
	}
}

// Package ikey định nghĩa key nội bộ của LSMStore: (userKey, sequence, kind).
package ikey

import "bytes"

// Kind cho biết một entry là ghi giá trị hay là dấu xóa (tombstone).
type Kind uint8

const (
	KindDelete Kind = 0
	KindPut    Kind = 1
)

// Compare so sánh hai key nội bộ.
// Thứ tự: userKey tăng dần; cùng userKey thì seq giảm dần (mới nhất đứng trước).
// Trả -1 nếu a đứng trước b, 1 nếu a đứng sau b, 0 nếu bằng nhau.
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

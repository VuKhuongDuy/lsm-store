package ikey

import "testing"

func TestCompare(t *testing.T) {
	tests := []struct {
		name     string
		aUser    string
		aSeq     uint64
		bUser    string
		bSeq     uint64
		expected int
	}{
		{"userKey nhỏ hơn đứng trước", "a", 1, "b", 1, -1},
		{"cùng key, seq lớn hơn đứng trước", "a", 5, "a", 3, -1},
		{"cùng key, seq nhỏ hơn đứng sau", "a", 3, "a", 5, 1},
		{"giống hệt thì bằng nhau", "a", 3, "a", 3, 0},
		{"key ngắn là tiền tố thì đứng trước", "a", 1, "ab", 1, -1},
		{"key rỗng đứng trước key khác", "", 1, "a", 1, -1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := Compare([]byte(tt.aUser), tt.aSeq, []byte(tt.bUser), tt.bSeq)
			if got != tt.expected {
				t.Errorf("Compare(%q,%d, %q,%d) = %d, want %d",
					tt.aUser, tt.aSeq, tt.bUser, tt.bSeq, got, tt.expected)
			}
		})
	}
}

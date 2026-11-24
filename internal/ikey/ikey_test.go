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
		{"smaller userKey sorts first", "a", 1, "b", 1, -1},
		{"same key, larger seq sorts first", "a", 5, "a", 3, -1},
		{"same key, smaller seq sorts after", "a", 3, "a", 5, 1},
		{"identical entries are equal", "a", 3, "a", 3, 0},
		{"key that is a prefix sorts first", "a", 1, "ab", 1, -1},
		{"empty key sorts before any other key", "", 1, "a", 1, -1},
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

package replication

import (
	"testing"
)

func TestVectorClockIncrement(t *testing.T) {
	vc := NewVectorClock()

	vc.Increment("node-1")
	vc.Increment("node-1")
	vc.Increment("node-2")

	if vc.Get("node-1") != 2 {
		t.Errorf("expected node-1 = 2, got %d", vc.Get("node-1"))
	}
	if vc.Get("node-2") != 1 {
		t.Errorf("expected node-2 = 1, got %d", vc.Get("node-2"))
	}
	if vc.Get("node-3") != 0 {
		t.Errorf("expected node-3 = 0, got %d", vc.Get("node-3"))
	}
}

func TestVectorClockMerge(t *testing.T) {
	vc1 := NewVectorClock()
	vc1.Entries["node-1"] = 3
	vc1.Entries["node-2"] = 2

	vc2 := NewVectorClock()
	vc2.Entries["node-1"] = 2
	vc2.Entries["node-2"] = 4
	vc2.Entries["node-3"] = 1

	vc1.Merge(vc2)

	if vc1.Get("node-1") != 3 {
		t.Errorf("expected node-1 = 3, got %d", vc1.Get("node-1"))
	}
	if vc1.Get("node-2") != 4 {
		t.Errorf("expected node-2 = 4, got %d", vc1.Get("node-2"))
	}
	if vc1.Get("node-3") != 1 {
		t.Errorf("expected node-3 = 1, got %d", vc1.Get("node-3"))
	}
}

func TestVectorClockCompare(t *testing.T) {
	tests := []struct {
		name     string
		vc1      map[string]uint64
		vc2      map[string]uint64
		expected VectorClockComparison // VCBefore(-1), VCEqual(0), VCAfter(1), VCConcurrent(2)
	}{
		{
			name:     "equal",
			vc1:      map[string]uint64{"a": 1, "b": 2},
			vc2:      map[string]uint64{"a": 1, "b": 2},
			expected: VCEqual,
		},
		{
			name:     "vc1 < vc2",
			vc1:      map[string]uint64{"a": 1, "b": 2},
			vc2:      map[string]uint64{"a": 2, "b": 3},
			expected: VCBefore,
		},
		{
			name:     "vc1 > vc2",
			vc1:      map[string]uint64{"a": 2, "b": 3},
			vc2:      map[string]uint64{"a": 1, "b": 2},
			expected: VCAfter,
		},
		{
			name:     "concurrent - different nodes ahead",
			vc1:      map[string]uint64{"a": 2, "b": 1},
			vc2:      map[string]uint64{"a": 1, "b": 2},
			expected: VCConcurrent,
		},
		{
			name:     "vc1 < vc2 - vc2 has extra node",
			vc1:      map[string]uint64{"a": 1},
			vc2:      map[string]uint64{"a": 1, "b": 1},
			expected: VCBefore,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			vc1 := NewVectorClock()
			vc1.Entries = tc.vc1

			vc2 := NewVectorClock()
			vc2.Entries = tc.vc2

			result := vc1.Compare(vc2)
			if result != tc.expected {
				t.Errorf("expected %d, got %d", tc.expected, result)
			}
		})
	}
}

func TestVectorClockClone(t *testing.T) {
	vc1 := NewVectorClock()
	vc1.Entries["node-1"] = 5
	vc1.Entries["node-2"] = 3

	vc2 := vc1.Clone()

	// Modify original
	vc1.Increment("node-1")

	// Clone should be unchanged
	if vc2.Get("node-1") != 5 {
		t.Errorf("clone was modified: expected 5, got %d", vc2.Get("node-1"))
	}
}

func TestQuorumCalculator(t *testing.T) {
	qc := NewQuorumCalculator(3)

	// Strong consistency
	w, r := qc.StrongConsistency()
	if !qc.IsStronglyConsistent(w, r) {
		t.Errorf("StrongConsistency should be strongly consistent: W=%d, R=%d", w, r)
	}

	// High availability write
	w, r = qc.HighAvailabilityWrite()
	if w != 1 || r != 3 {
		t.Errorf("HighAvailabilityWrite: expected W=1, R=3, got W=%d, R=%d", w, r)
	}

	// High availability read
	w, r = qc.HighAvailabilityRead()
	if w != 3 || r != 1 {
		t.Errorf("HighAvailabilityRead: expected W=3, R=1, got W=%d, R=%d", w, r)
	}

	// Eventual consistency
	w, r = qc.EventualConsistency()
	if qc.IsStronglyConsistent(w, r) {
		t.Error("EventualConsistency should not be strongly consistent")
	}
}

func TestQuorumCalculatorCustom(t *testing.T) {
	qc := NewQuorumCalculator(5)

	tests := []struct {
		w, r           int
		expectedW      int
		expectedR      int
		expectedStrong bool
	}{
		{3, 3, 3, 3, true},  // 3+3=6 > 5
		{2, 2, 2, 2, false}, // 2+2=4 < 5
		{3, 2, 3, 2, false}, // 3+2=5, not > 5
		{3, 3, 3, 3, true},  // 3+3=6 > 5
		{0, 0, 1, 1, false}, // Adjusted to min 1
		{10, 10, 5, 5, true}, // Adjusted to max N
	}

	for _, tc := range tests {
		w, r, strong := qc.Custom(tc.w, tc.r)
		if w != tc.expectedW || r != tc.expectedR || strong != tc.expectedStrong {
			t.Errorf("Custom(%d, %d): expected (%d, %d, %v), got (%d, %d, %v)",
				tc.w, tc.r, tc.expectedW, tc.expectedR, tc.expectedStrong, w, r, strong)
		}
	}
}

func BenchmarkVectorClockIncrement(b *testing.B) {
	vc := NewVectorClock()
	for i := 0; i < b.N; i++ {
		vc.Increment("node-1")
	}
}

func BenchmarkVectorClockCompare(b *testing.B) {
	vc1 := NewVectorClock()
	vc2 := NewVectorClock()

	for i := 0; i < 10; i++ {
		vc1.Entries[string(rune('a'+i))] = uint64(i)
		vc2.Entries[string(rune('a'+i))] = uint64(i + 1)
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		vc1.Compare(vc2)
	}
}

func BenchmarkVectorClockMerge(b *testing.B) {
	for i := 0; i < b.N; i++ {
		vc1 := NewVectorClock()
		vc2 := NewVectorClock()

		for j := 0; j < 10; j++ {
			vc1.Entries[string(rune('a'+j))] = uint64(j)
			vc2.Entries[string(rune('a'+j))] = uint64(j + 5)
		}

		vc1.Merge(vc2)
	}
}

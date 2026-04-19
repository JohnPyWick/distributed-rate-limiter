package bench

import "testing"

func TestPercentileAndAverage(t *testing.T) {
	values := []float64{1, 2, 3, 4, 5}

	if got := percentile(values, 0.50); got != 3 {
		t.Fatalf("expected p50 = 3, got %v", got)
	}
	if got := percentile(values, 0.95); got != 5 {
		t.Fatalf("expected p95 = 5, got %v", got)
	}
	if got := average(values); got != 3 {
		t.Fatalf("expected average = 3, got %v", got)
	}
}

package store

import (
	"math"
	"testing"
	"time"
)

func almostEqual(a, b, tol float64) bool {
	return math.Abs(a-b) <= tol
}

func TestComputeWindowOutcome(t *testing.T) {
	t0 := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)

	t.Run("1h_only_mixed_path", func(t *testing.T) {
		bars1h := []PriceBar{
			{BucketTs: t0.Add(1 * time.Hour), Open: 1.0, High: 1.5, Low: 0.8, Close: 1.2},
			{BucketTs: t0.Add(2 * time.Hour), Open: 1.2, High: 1.4, Low: 0.7, Close: 1.1},
		}
		m, ok := ComputeWindowOutcome(1.0, nil, bars1h)
		if !ok {
			t.Fatalf("expected ok=true")
		}
		if !almostEqual(m.Ret, 0.10, 1e-9) || !almostEqual(m.MFE, 0.50, 1e-9) || !almostEqual(m.MDD, -0.30, 1e-9) {
			t.Fatalf("got %+v, want Ret=0.10 MFE=0.50 MDD=-0.30", m)
		}
	})

	t.Run("prefers_1m_in_covered_hour_and_1h_in_uncovered", func(t *testing.T) {
		// Hour 1 covered by 1m bars (no extreme wick); hour 2 only in 1h bars (has 1.6 high and 1.3 close).
		bars1m := []PriceBar{
			{BucketTs: t0.Add(1*time.Hour + 5*time.Minute), Open: 1.0, High: 1.15, Low: 0.95, Close: 1.10},
			{BucketTs: t0.Add(1*time.Hour + 30*time.Minute), Open: 1.10, High: 1.20, Low: 0.90, Close: 1.15},
		}
		bars1h := []PriceBar{
			// Hour 1 1h bar has an extreme 5.0 high that should be ignored because 1m covers hour 1.
			{BucketTs: t0.Add(1 * time.Hour), Open: 1.0, High: 5.0, Low: 0.1, Close: 1.15},
			// Hour 2 uncovered by 1m -> included!
			{BucketTs: t0.Add(2 * time.Hour), Open: 1.15, High: 1.60, Low: 1.05, Close: 1.30},
		}
		m, ok := ComputeWindowOutcome(1.0, bars1m, bars1h)
		if !ok {
			t.Fatalf("expected ok=true")
		}
		if !almostEqual(m.Ret, 0.30, 1e-9) || !almostEqual(m.MFE, 0.60, 1e-9) || !almostEqual(m.MDD, -0.10, 1e-9) {
			t.Fatalf("got %+v, want Ret=0.30 MFE=0.60 MDD=-0.10", m)
		}
	})

	t.Run("pure_moonshot_mdd_is_zero", func(t *testing.T) {
		bars := []PriceBar{
			{BucketTs: t0.Add(time.Hour), Open: 1.1, High: 2.0, Low: 1.05, Close: 1.8},
		}
		m, ok := ComputeWindowOutcome(1.0, bars, nil)
		if !ok {
			t.Fatalf("expected ok=true")
		}
		if !almostEqual(m.Ret, 0.80, 1e-9) || !almostEqual(m.MFE, 1.00, 1e-9) || !almostEqual(m.MDD, 0.0, 1e-9) {
			t.Fatalf("got %+v, want Ret=0.80 MFE=1.00 MDD=0.0", m)
		}
	})

	t.Run("invalid_or_empty", func(t *testing.T) {
		if _, ok := ComputeWindowOutcome(0, []PriceBar{{BucketTs: t0, Close: 1}}, nil); ok {
			t.Fatalf("expected ok=false for zero trigger price")
		}
		if _, ok := ComputeWindowOutcome(1.0, nil, nil); ok {
			t.Fatalf("expected ok=false for empty bars")
		}
	})
}

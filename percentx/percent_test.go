package percentx_test

import (
	"errors"
	"math"
	"testing"

	"github.com/bpcoder16/pixiu/percentx"
)

func TestFormat(t *testing.T) {
	for _, tc := range []struct {
		value int64
		want  string
	}{
		{0, "0%"},
		{1, "0.01%"},
		{10, "0.1%"},
		{99, "0.99%"},
		{100, "1%"},
		{1000, "10%"},
		{1001, "10.01%"},
		{1010, "10.1%"},
		{1021, "10.21%"},
		{10000, "100%"},
		{math.MaxUint32, "42949672.95%"},
		{-1, "-0.01%"},
		{-10, "-0.1%"},
		{-99, "-0.99%"},
		{-100, "-1%"},
		{-1000, "-10%"},
		{-1001, "-10.01%"},
		{-1010, "-10.1%"},
		{math.MaxInt64, "92233720368547758.07%"},
		{math.MinInt64, "-92233720368547758.08%"},
	} {
		t.Run(tc.want, func(t *testing.T) {
			if got := percentx.Format(tc.value); got != tc.want {
				t.Fatalf("Format(%d) = %q, want %q", tc.value, got, tc.want)
			}
		})
	}
}

func TestParse(t *testing.T) {
	for _, tc := range []struct {
		value string
		want  int64
	}{
		{"0%", 0},
		{"0.01%", 1},
		{"0.1%", 10},
		{"1%", 100},
		{"10%", 1000},
		{"10.00%", 1000},
		{"10.01%", 1001},
		{"10.1%", 1010},
		{"10.21%", 1021},
		{"100%", 10000},
		{"100.01%", 10001},
		{"00010.01%", 1001},
		{"0000000000000000000000000000000000000000.01%", 1},
		{"-0.01%", -1},
		{"-0.1%", -10},
		{"-00000000000000000000.9%", -90},
		{"-10%", -1000},
		{"-10.01%", -1001},
		{"-00010.10%", -1010},
		{"-0%", 0},
		{"-0.00%", 0},
		{"92233720368547758.0%", 9223372036854775800},
		{"92233720368547758.07%", math.MaxInt64},
		{"00092233720368547758.07%", math.MaxInt64},
		{"-92233720368547758.08%", math.MinInt64},
		{"-00092233720368547758.08%", math.MinInt64},
	} {
		t.Run(tc.value, func(t *testing.T) {
			got, err := percentx.Parse(tc.value)
			if err != nil || got != tc.want {
				t.Fatalf("Parse(%q) = %d, %v; want %d, nil", tc.value, got, err, tc.want)
			}
		})
	}
}

func TestParsePaddingAllocations(t *testing.T) {
	for _, value := range []string{"10%", "10.1%", "-10.1%", "10.01%"} {
		allocs := testing.AllocsPerRun(100, func() {
			if _, err := percentx.Parse(value); err != nil {
				t.Fatal(err)
			}
		})
		if allocs != 0 {
			t.Errorf("Parse(%q) 分配 %g 次，期望 0 次", value, allocs)
		}
	}
}

func TestParseInvalid(t *testing.T) {
	for _, value := range []string{
		"", "%", "10", "10.00", "-%", ".1%", "-.1%", "1.%", "1.001%", "1.000%",
		" 10%", "10% ", "10 %", "10\n%", "+10%", "--1%", "1e2%", "1,000%",
		"１０%", "10％", "NaN%", "Inf%", "1.2.3%", "1%%", "%1%",
		"922337203685477580x%", "922337203685477580.x%",
	} {
		t.Run(value, func(t *testing.T) {
			got, err := percentx.Parse(value)
			if got != 0 || !errors.Is(err, percentx.ErrInvalidPercent) {
				t.Fatalf("Parse(%q) = %d, %v; want 0, ErrInvalidPercent", value, got, err)
			}
		})
	}

	for _, value := range []string{
		"92233720368547758.1%", "-92233720368547758.1%",
		"92233720368547758.08%", "-92233720368547758.09%",
		"00092233720368547758.08%", "-00092233720368547758.09%",
		"92233720368547759%", "-92233720368547759%", "999999999999999999999999%",
	} {
		t.Run(value, func(t *testing.T) {
			got, err := percentx.Parse(value)
			if got != 0 || !errors.Is(err, percentx.ErrPercentOverflow) {
				t.Fatalf("Parse(%q) = %d, %v; want 0, ErrPercentOverflow", value, got, err)
			}
		})
	}
}

func FuzzPercentRoundTrip(f *testing.F) {
	for _, value := range []int64{0, 1, -1, 10, -10, 1000, -1001, math.MinInt64, math.MaxInt64} {
		f.Add(value)
	}
	f.Fuzz(func(t *testing.T, value int64) {
		formatted := percentx.Format(value)
		got, err := percentx.Parse(formatted)
		if err != nil || got != value {
			t.Fatalf("round trip %d through %q = %d, %v", value, formatted, got, err)
		}
	})
}

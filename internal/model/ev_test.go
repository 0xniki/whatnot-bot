package model

import (
	"math"
	"testing"
	"time"
)

func TestScoreEstimatedEntrants(t *testing.T) {
	got := Score(Input{
		ActiveViewers: 100,
		PrizeValue:    60,
		EntryRate:     0.6,
		GiveawayType:  TypeStandard,
	})
	if got.EntrantsExact {
		t.Fatal("expected estimated entrants, got exact")
	}
	if math.Abs(got.Entrants-60) > 1e-9 {
		t.Fatalf("entrants = %v, want 60", got.Entrants)
	}
	if math.Abs(got.EV-1.0) > 1e-9 {
		t.Fatalf("EV = %v, want 1.0", got.EV)
	}
}

func TestScoreExactEntrantsOverridesEstimate(t *testing.T) {
	exact := 250
	got := Score(Input{
		ActiveViewers: 100,
		PrizeValue:    50,
		EntryRate:     0.6,
		ExactEntrants: &exact,
	})
	if !got.EntrantsExact {
		t.Fatal("expected exact entrants")
	}
	if got.Entrants != 250 {
		t.Fatalf("entrants = %v, want 250", got.Entrants)
	}
	if math.Abs(got.EV-0.2) > 1e-9 {
		t.Fatalf("EV = %v, want 0.2", got.EV)
	}
}

// The whole point of the scanner is that a small stream beats a big one for
// the same prize. Lock that ordering in.
func TestSmallStreamOutranksLargeStream(t *testing.T) {
	small := Score(Input{ActiveViewers: 8, PrizeValue: 40, EntryRate: 0.6})
	large := Score(Input{ActiveViewers: 360, PrizeValue: 100, EntryRate: 0.6})
	if small.EV <= large.EV {
		t.Fatalf("small stream EV %v should beat large stream EV %v", small.EV, large.EV)
	}
}

func TestGiveawayTypeShrinksEntrantPool(t *testing.T) {
	base := Input{ActiveViewers: 200, PrizeValue: 100, EntryRate: 0.6}

	std := Score(base)
	base.GiveawayType = TypeFollowerOnly
	foll := Score(base)
	base.GiveawayType = TypeBuyerAppreciation
	bag := Score(base)

	if !(bag.EV > foll.EV && foll.EV > std.EV) {
		t.Fatalf("expected BAG > follower-only > standard, got %v %v %v", bag.EV, foll.EV, std.EV)
	}
}

func TestScoreNeverDividesByZero(t *testing.T) {
	got := Score(Input{ActiveViewers: 0, PrizeValue: 100})
	if got.Entrants < 1 {
		t.Fatalf("entrants = %v, want >= 1", got.Entrants)
	}
	if math.IsInf(got.EV, 0) || math.IsNaN(got.EV) {
		t.Fatalf("EV = %v, want finite", got.EV)
	}
}

func TestReachable(t *testing.T) {
	max := 90 * time.Second
	for _, tc := range []struct {
		age  time.Duration
		want bool
	}{
		{10 * time.Second, true},
		{90 * time.Second, true},
		{91 * time.Second, false},
		{5 * time.Minute, false},
		{-1 * time.Second, false},
	} {
		if got := Reachable(tc.age, max); got != tc.want {
			t.Errorf("Reachable(%v) = %v, want %v", tc.age, got, tc.want)
		}
	}
}

func TestExtractPrizeValue(t *testing.T) {
	tests := []struct {
		name  string
		lines []string
		want  float64
		found bool
	}{
		{
			name:  "giveaway context with value",
			lines: []string{"we are giving away a $250 psa 10 today"},
			want:  250,
			found: true,
		},
		{
			name:  "k suffix",
			lines: []string{"free giveaway of a $1.5k slab"},
			want:  1500,
			found: true,
		},
		{
			name:  "comma separated",
			lines: []string{"prize is a $1,250 card"},
			want:  1250,
			found: true,
		},
		{
			name:  "auction pricing is not a prize",
			lines: []string{"$1 starts on everything", "bidding starts at $20"},
			found: false,
		},
		{
			name:  "dollar amount without giveaway context ignored",
			lines: []string{"just sold for $400"},
			found: false,
		},
		{
			name:  "picks largest plausible in context",
			lines: []string{"giveaway! $20 bonus and a $300 prize"},
			want:  300,
			found: true,
		},
		{
			name:  "absurd values rejected",
			lines: []string{"giveaway for $9999999"},
			found: false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, _, found := ExtractPrizeValue(tc.lines)
			if found != tc.found {
				t.Fatalf("found = %v, want %v (got value %v)", found, tc.found, got)
			}
			if found && got != tc.want {
				t.Fatalf("value = %v, want %v", got, tc.want)
			}
		})
	}
}

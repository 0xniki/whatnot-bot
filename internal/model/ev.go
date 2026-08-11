// Package model scores giveaway opportunities.
//
// The headline formula is EV ≈ prize value / eligible entrants, but neither
// term is directly observable on an anonymous connection: the giveaway product
// is an opaque UUID with no public resolver, and the exact entrant count is an
// auth-gated event. Both are therefore estimated, and both are replaced with
// measured values as soon as an authenticated listener supplies them.
package model

import (
	"math"
	"regexp"
	"strconv"
	"strings"
	"time"
)

// Giveaway types as reported by the auth-gated giveaway_started event.
const (
	TypeStandard          = "standard"
	TypeFollowerOnly      = "follower_only"
	TypeBuyerAppreciation = "buyer_appreciation"
)

// entrantMultiplier scales the viewer pool down to those actually eligible.
// Follower-only excludes non-followers, but most engaged viewers of a stream
// already follow it, so the cut is modest. Buyer-appreciation is restricted to
// people who purchased during the show, which is a small minority — that is
// what makes BAGs the highest-EV structure on the platform.
func entrantMultiplier(giveawayType string) float64 {
	switch giveawayType {
	case TypeFollowerOnly:
		return 0.75
	case TypeBuyerAppreciation:
		return 0.15
	default:
		return 1.0
	}
}

// DefaultEntryRate is the fraction of active viewers assumed to enter a free
// giveaway before any calibration data exists.
const DefaultEntryRate = 0.6

// Input is everything known about a giveaway at scoring time.
type Input struct {
	ActiveViewers int
	GiveawayType  string

	// PrizeValue and its provenance, from Priors or text extraction.
	PrizeValue  float64
	PrizeSource string

	// EntryRate is the calibrated entrants/viewers ratio.
	EntryRate float64

	// ExactEntrants, when set, overrides all estimation. Only available on an
	// authenticated connection.
	ExactEntrants *int

	StartedAt time.Time
	Now       time.Time
}

// Result is a scored opportunity.
type Result struct {
	EV            float64
	Entrants      float64
	EntrantsExact bool
	PrizeValue    float64
	PrizeSource   string
	Odds          float64 // 1-in-Odds chance of winning
	Age           time.Duration
}

// Score computes expected value for one giveaway.
func Score(in Input) Result {
	now := in.Now
	if now.IsZero() {
		now = time.Now()
	}

	rate := in.EntryRate
	if rate <= 0 {
		rate = DefaultEntryRate
	}

	var (
		entrants float64
		exact    bool
	)
	if in.ExactEntrants != nil {
		entrants = float64(*in.ExactEntrants)
		exact = true
	} else {
		entrants = float64(in.ActiveViewers) * rate * entrantMultiplier(in.GiveawayType)
	}
	// A giveaway always has at least one entrant; this also guards the divide.
	entrants = math.Max(entrants, 1)

	res := Result{
		Entrants:      entrants,
		EntrantsExact: exact,
		PrizeValue:    in.PrizeValue,
		PrizeSource:   in.PrizeSource,
		Odds:          entrants,
		EV:            in.PrizeValue / entrants,
	}
	if !in.StartedAt.IsZero() {
		res.Age = now.Sub(in.StartedAt)
	}
	return res
}

// Reachable reports whether there is still time to act. Entry is mobile-app
// only and requires being present when the winner is drawn, so an alert the
// user cannot act on is worse than silence — it trains them to ignore alerts.
func Reachable(age, maxAge time.Duration) bool {
	return age >= 0 && age <= maxAge
}

// ---- Prize value extraction -------------------------------------------

// moneyRe matches dollar amounts including "$1.2k" and "$1,250" forms.
var moneyRe = regexp.MustCompile(`\$\s?([0-9][0-9,]*(?:\.[0-9]+)?)\s?([kK])?`)

// giveawayContextRe identifies text that is plausibly about the prize rather
// than about auction pricing. Sellers say "$1 start" constantly, so an
// unqualified dollar amount is a bad prize estimate.
var giveawayContextRe = regexp.MustCompile(`(?i)\b(give ?away|giving away|gw|free|prize|winner|win a|raffle)\b`)

// priceNoiseRe marks phrases that indicate a sale price, not a prize value.
var priceNoiseRe = regexp.MustCompile(`(?i)\b(start(s|ing)?|bid|bin|buy it now|shipping|per|each|obo)\b`)

// MaxPlausiblePrize caps extraction so a stray "$100000" in chat cannot
// dominate the ranking.
const MaxPlausiblePrize = 5000.0

// ExtractPrizeValue scans text for a prize value, returning the best candidate
// and whether one was found. Lines must look like giveaway talk and must not
// look like auction pricing.
func ExtractPrizeValue(lines []string) (float64, string, bool) {
	var (
		best     float64
		bestLine string
	)
	for _, line := range lines {
		if !giveawayContextRe.MatchString(line) {
			continue
		}
		if priceNoiseRe.MatchString(line) {
			continue
		}
		for _, m := range moneyRe.FindAllStringSubmatch(line, -1) {
			v, err := strconv.ParseFloat(strings.ReplaceAll(m[1], ",", ""), 64)
			if err != nil {
				continue
			}
			if m[2] != "" {
				v *= 1000
			}
			if v <= 0 || v > MaxPlausiblePrize {
				continue
			}
			// Prefer the largest plausible figure in giveaway context: sellers
			// under-mention the headline prize and over-mention small extras.
			if v > best {
				best, bestLine = v, strings.TrimSpace(line)
			}
		}
	}
	return best, bestLine, best > 0
}

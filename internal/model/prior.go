package model

import (
	"context"

	"github.com/0xniki/whatnot-bot/internal/store"
)

// shrinkageK controls how fast a seller's own history overrides the category
// median. With k=5, a seller needs 5 observed giveaways before their own
// median carries half the weight.
const shrinkageK = 5.0

// FallbackPrize is used when neither the seller nor the category has any
// observed prize values yet. Deliberately modest: a cold-start bot should
// under-alert rather than spam.
const FallbackPrize = 25.0

// Priors turns accumulated history into the estimates the EV model needs.
type Priors struct {
	store *store.Store
}

func NewPriors(s *store.Store) *Priors { return &Priors{store: s} }

// PrizeValue estimates the prize for a seller in a category, shrinking the
// seller's own median toward the category median in proportion to how much
// history that seller has.
func (p *Priors) PrizeValue(ctx context.Context, sellerID, category string) (float64, string, error) {
	sellerStats, err := p.store.SellerHistory(ctx, sellerID)
	if err != nil {
		return FallbackPrize, "fallback", err
	}
	catMedian, catN, err := p.store.CategoryMedianPrize(ctx, category)
	if err != nil {
		return FallbackPrize, "fallback", err
	}

	target := catMedian
	source := "category_median"
	if catN == 0 || target <= 0 {
		target = FallbackPrize
		source = "fallback"
	}

	if sellerStats.PrizeSamples == 0 || sellerStats.MedianPrize <= 0 {
		return target, source, nil
	}

	n := float64(sellerStats.PrizeSamples)
	w := n / (n + shrinkageK)
	blended := w*sellerStats.MedianPrize + (1-w)*target
	if w >= 0.5 {
		source = "seller_prior"
	} else {
		source = "seller_prior_shrunk"
	}
	return blended, source, nil
}

// EntryRate estimates the fraction of active viewers who enter, preferring a
// seller-specific rate, then the global rate, then the default.
func (p *Priors) EntryRate(ctx context.Context, sellerID string) (float64, error) {
	sellerStats, err := p.store.SellerHistory(ctx, sellerID)
	if err != nil {
		return DefaultEntryRate, err
	}
	if sellerStats.RateSamples >= 3 && sellerStats.MeanEntrantRate > 0 {
		return clampRate(sellerStats.MeanEntrantRate), nil
	}

	global, n, err := p.store.GlobalEntrantRate(ctx)
	if err != nil {
		return DefaultEntryRate, err
	}
	if n >= 5 && global > 0 {
		return clampRate(global), nil
	}
	return DefaultEntryRate, nil
}

// GiveawayRate is a seller's observed giveaways per hour, used to prioritise
// which streams are worth holding a socket channel open for.
func (p *Priors) GiveawayRate(ctx context.Context, sellerID string) (float64, error) {
	s, err := p.store.SellerHistory(ctx, sellerID)
	if err != nil {
		return 0, err
	}
	return s.GiveawaysPerHr, nil
}

// clampRate keeps a calibrated rate inside a sane band. Entry rates above 1
// are impossible; very low rates usually mean a mis-parsed entrant count.
func clampRate(r float64) float64 {
	if r < 0.05 {
		return 0.05
	}
	if r > 1.0 {
		return 1.0
	}
	return r
}

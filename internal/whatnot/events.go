package whatnot

import (
	"encoding/json"
	"time"
)

// Phoenix topics, both keyed by livestream ID.
//
// TopicChat carries chat and livestream_update and accepts anonymous joins.
// TopicAuction carries the giveaway lifecycle and refuses guests with
// "unauthorized, user is a guest" — subscribing to giveaway_* on TopicChat
// silently yields nothing, which is not distinguishable from a quiet market.
const (
	// TopicChat carries chat and livestream_update on ServiceLive, anonymously.
	TopicChat = "chat:"

	// TopicAuction carries the giveaway lifecycle. It lives on ServiceLive —
	// NOT on ServiceAuction, whose commerce: topic carries bidding instead —
	// and refuses unauthenticated joins with 403 FORBIDDEN.
	TopicAuction = "auction:"

	// TopicCommerce is the auction service's bidding topic: auction_started,
	// auction_ended, product_updated. Kept for completeness; the scanner does
	// not need it.
	TopicCommerce = "commerce:"
)

// EventExtendSession authenticates an already-joined channel by presenting the
// minted socket token. Without it the server answers gated events with 403.
const EventExtendSession = "extend_session_v3"

// Phoenix event names.
//
// The first group is delivered to anonymous connections and was observed
// directly. The second group is gated behind an authenticated socket token —
// the names come from the web bundle's event enum, and their payload shapes
// below are best-effort, so they are decoded defensively and always retain the
// raw payload.
const (
	// Anonymous-visible.
	EventLivestreamUpdate = "livestream_update"
	EventNewMessage       = "new_msg"
	EventLatestMessages   = "latest_messages"
	EventPresenceDiff     = "presence_diff"
	EventLivestreamShared = "livestream_shared"

	// Auth-gated.
	EventGiveawayStarted           = "giveaway_started"
	EventGiveawayEntryCountUpdated = "giveaway_entry_count_updated"
	EventGiveawayEligibilityUpdate = "giveaway_eligibility_updated"
	EventGiveawayEntered           = "giveaway_entered"
	EventGiveawayWon               = "giveaway_won"
	EventGiveawayEndedNoWinner     = "giveaway_ended_without_winner"
	EventLivestreamViewCount       = "livestream_view_count_updated"
)

// AnonymousEvents are the events worth subscribing to without a session token.
var AnonymousEvents = []string{
	EventLivestreamUpdate,
	EventNewMessage,
	EventLatestMessages,
}

// AllCommerceEvents is every event name worth binding on TopicCommerce,
// including the anonymous ones, used to survey what a channel actually emits.
var AllCommerceEvents = []string{
	EventGiveawayStarted,
	EventGiveawayEntryCountUpdated,
	EventGiveawayEligibilityUpdate,
	EventGiveawayEntered,
	EventGiveawayWon,
	EventGiveawayEndedNoWinner,
	EventLivestreamViewCount,
	EventLivestreamUpdate,
	"auction_started",
	"auction_ended",
	"auction_updated",
	"user_joined",
	"giveaway_updated",
	"giveaway_ended",
	"giveaway_winner_selected",
	"giveaway_entry_added",
	"pinned_product_updated",
	"product_updated",
}

// GiveawayEvents are the auth-gated events subscribed to on TopicAuction.
var GiveawayEvents = []string{
	EventLivestreamViewCount,
	EventGiveawayStarted,
	EventGiveawayEntryCountUpdated,
	EventGiveawayEligibilityUpdate,
	EventGiveawayWon,
	EventGiveawayEndedNoWinner,
}

// authGated indexes every event that only an authenticated socket receives,
// including giveaway_entered, which is not subscribed to by default.
var authGated = map[string]bool{
	EventGiveawayStarted:           true,
	EventGiveawayEntryCountUpdated: true,
	EventGiveawayEligibilityUpdate: true,
	EventGiveawayEntered:           true,
	EventLivestreamViewCount:       true,
	EventGiveawayWon:               true,
	EventGiveawayEndedNoWinner:     true,
}

// IsAuthGated reports whether an event is only delivered to an authenticated
// socket. Receiving one is proof the session token was accepted.
func IsAuthGated(event string) bool { return authGated[event] }

// LivestreamUpdate is broadcast whenever stream state changes. It is the only
// anonymous signal that a giveaway is running: ActiveGiveawayLiveProductID is
// null normally and holds a product UUID for the duration of a giveaway.
type LivestreamUpdate struct {
	ID                          string `json:"id"`
	Status                      string `json:"status"`
	HostUsername                string `json:"hostUsername"`
	ActiveGiveawayLiveProductID string `json:"activeGiveawayLiveProductId"`
	PinnedProductID             string `json:"pinnedProductId"`
	ShareCounts                 int    `json:"shareCounts"`
	ExplicitContent             bool   `json:"explicitContent"`
	LiveType                    string `json:"liveType"`
	GiveawaysRunInParallel      bool   `json:"giveawaysRunInParallelEnabled"`
	TimestampMS                 int64  `json:"timestamp"`
	ChatPreferences             struct {
		SlowModeTimeSeconds int `json:"slowModeTimeSeconds"`
	} `json:"chatPreferences"`
}

// ChatMessage is a single chat line. Used to mine prize descriptions, since
// the giveaway product itself has no public resolver.
type ChatMessage struct {
	ID      string `json:"id"`
	Message string `json:"message"`
	Type    string `json:"type"`
	User    struct {
		ID       string `json:"id"`
		Username string `json:"username"`
	} `json:"user"`
}

type LatestMessages struct {
	Messages []ChatMessage `json:"messages"`
}

// GiveawayStarted is the observed shape of the auth-gated giveaway_started
// event on TopicAuction. The prize is the product's name; the restriction
// flags under product.giveaway determine the giveaway type, which drives the
// EV denominator.
type GiveawayStarted struct {
	ID       string `json:"id"`
	Giveaway struct {
		EntryCount int    `json:"entryCount"`
		ProductID  string `json:"productId"`
	} `json:"giveaway"`
	Product struct {
		Name        string `json:"name"`
		Description string `json:"description"`
		Subtitle    string `json:"subtitle"`
		Giveaway    struct {
			BuyerAppreciation bool  `json:"buyerAppreciation"`
			OnlyFollowers     bool  `json:"onlyFollowers"`
			OnlyDomestic      bool  `json:"onlyDomestic"`
			OnlyTriviaWinners bool  `json:"onlyTriviaWinners"`
			EndTimeMS         int64 `json:"giveawayEndTime"`
		} `json:"giveaway"`
		LivestreamID string `json:"livestreamId"`
	} `json:"product"`
	Raw json.RawMessage `json:"-"`
}

// Type classifies the giveaway for entrant estimation. The names match the
// model package's constants.
func (g GiveawayStarted) Type() string {
	switch {
	case g.Product.Giveaway.BuyerAppreciation:
		return "buyer_appreciation"
	case g.Product.Giveaway.OnlyFollowers:
		return "follower_only"
	default:
		return "standard"
	}
}

// PrizeText is the human-readable prize, preferring the product name and
// falling back to its description.
func (g GiveawayStarted) PrizeText() string {
	if g.Product.Name != "" {
		return g.Product.Name
	}
	return g.Product.Description
}

// EndsAt reports when entry closes, zero if the payload omitted it.
func (g GiveawayStarted) EndsAt() time.Time {
	if g.Product.Giveaway.EndTimeMS == 0 {
		return time.Time{}
	}
	return time.UnixMilli(g.Product.Giveaway.EndTimeMS)
}

// ParseGiveawayStarted decodes a giveaway_started payload.
func ParseGiveawayStarted(raw json.RawMessage) (GiveawayStarted, bool) {
	var g GiveawayStarted
	if err := json.Unmarshal(raw, &g); err != nil {
		return GiveawayStarted{}, false
	}
	g.Raw = raw
	if g.ProductID() == "" {
		return g, false
	}
	return g, true
}

// ProductID returns the giveaway's product UUID, which is what
// livestream_update reports as ActiveGiveawayLiveProductID.
func (g GiveawayStarted) ProductID() string {
	if g.Giveaway.ProductID != "" {
		return g.Giveaway.ProductID
	}
	return g.ID
}

// MarshalPayload renders a phx callback payload as raw JSON. Handlers for the
// auth-gated events use this because their exact shapes are unverified.
func MarshalPayload(payload any) (json.RawMessage, error) {
	return json.Marshal(payload)
}

// decodePayload re-marshals a phx callback payload (a map[string]any) into a
// typed struct, and returns the raw JSON alongside for defensive handling.
func decodePayload(payload any, out any) (json.RawMessage, error) {
	raw, err := json.Marshal(payload)
	if err != nil {
		return nil, err
	}
	if out == nil {
		return raw, nil
	}
	if err := json.Unmarshal(raw, out); err != nil {
		return raw, err
	}
	return raw, nil
}

// ParseEntryCount extracts an entrant count. giveaway_entry_count_updated
// carries it at the top level; giveaway_started and giveaway_won nest it under
// "giveaway".
func ParseEntryCount(raw json.RawMessage) (int, bool) {
	var m map[string]any
	if err := json.Unmarshal(raw, &m); err != nil {
		return 0, false
	}
	if v, ok := m["entryCount"].(float64); ok {
		return int(v), true
	}
	if nested, ok := m["giveaway"].(map[string]any); ok {
		if v, ok := nested["entryCount"].(float64); ok {
			return int(v), true
		}
	}
	return 0, false
}

// ParseProductID extracts the giveaway product UUID from any giveaway payload.
func ParseProductID(raw json.RawMessage) (string, bool) {
	var m map[string]any
	if err := json.Unmarshal(raw, &m); err != nil {
		return "", false
	}
	if v, ok := m["productId"].(string); ok && v != "" {
		return v, true
	}
	if nested, ok := m["giveaway"].(map[string]any); ok {
		if v, ok := nested["productId"].(string); ok && v != "" {
			return v, true
		}
	}
	if v, ok := m["id"].(string); ok && v != "" {
		return v, true
	}
	return "", false
}

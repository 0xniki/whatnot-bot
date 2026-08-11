package whatnot

import "encoding/json"

// Phoenix event names on the chat:<uuid> topic.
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
)

// AnonymousEvents are the events worth subscribing to without a session token.
var AnonymousEvents = []string{
	EventLivestreamUpdate,
	EventNewMessage,
	EventLatestMessages,
}

// GiveawayEvents are the auth-gated events subscribed to after promotion.
var GiveawayEvents = []string{
	EventGiveawayStarted,
	EventGiveawayEntryCountUpdated,
	EventGiveawayEligibilityUpdate,
	EventGiveawayWon,
	EventGiveawayEndedNoWinner,
}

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

// GiveawayStarted arrives only on an authenticated socket. Field names are
// inferred from the web bundle; Raw is always retained so an unexpected shape
// degrades to "we know a giveaway started" rather than losing the event.
type GiveawayStarted struct {
	GiveawayID   string          `json:"giveaway_id"`
	ProductID    string          `json:"giveaway_product_id"`
	GiveawayType string          `json:"giveaway_type"`
	DurationSecs int             `json:"duration_seconds"`
	ProductName  string          `json:"product_name"`
	Raw          json.RawMessage `json:"-"`
}

// GiveawayEntryCount is the exact eligible-entrant count — the EV denominator
// when available. Auth-gated.
type GiveawayEntryCount struct {
	GiveawayID string          `json:"giveaway_id"`
	EntryCount int             `json:"entry_count"`
	Raw        json.RawMessage `json:"-"`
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

// entryCountKeys are the plausible spellings for the entrant count field.
// The event is auth-gated so the exact key is unverified; try each.
var entryCountKeys = []string{"entry_count", "entryCount", "count", "entries", "total_entries"}

// ParseEntryCount extracts an entrant count from an unverified payload shape.
func ParseEntryCount(raw json.RawMessage) (int, bool) {
	var m map[string]any
	if err := json.Unmarshal(raw, &m); err != nil {
		return 0, false
	}
	for _, k := range entryCountKeys {
		if v, ok := m[k]; ok {
			if f, ok := v.(float64); ok {
				return int(f), true
			}
		}
	}
	return 0, false
}

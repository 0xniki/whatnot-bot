package whatnot

import "time"

// LiveStream is the subset of Whatnot's LiveStream type the scanner needs.
// Field availability was verified against the public GraphQL endpoint; note
// that no giveaway fields exist on this type — giveaway state arrives only
// over the socket (see events.go).
type LiveStream struct {
	ID                  string    `json:"id"`
	Title               string    `json:"title"`
	Status              string    `json:"status"`
	ActiveViewers       int       `json:"activeViewers"`
	TotalWatchlistUsers int       `json:"totalWatchlistUsers"`
	StartTimeMS         float64   `json:"startTime"`
	Categories          []string  `json:"categories"`
	PinnedProductID     string    `json:"pinnedProductId"`
	ExplicitContent     bool      `json:"explicitContent"`
	CategoryNodes       []TagNode `json:"categoryNodes"`
	User                User      `json:"user"`
}

// StatusPlaying is the status of a stream that is currently broadcasting.
const StatusPlaying = "PLAYING"

func (l LiveStream) IsLive() bool { return l.Status == StatusPlaying }

func (l LiveStream) StartedAt() time.Time {
	if l.StartTimeMS == 0 {
		return time.Time{}
	}
	return time.UnixMilli(int64(l.StartTimeMS))
}

// CategoryLabel returns a human-readable category, preferring the resolved
// node label over the opaque "t__947" style tag.
func (l LiveStream) CategoryLabel() string {
	if len(l.CategoryNodes) > 0 {
		return l.CategoryNodes[0].Label
	}
	if len(l.Categories) > 0 {
		return l.Categories[0]
	}
	return ""
}

type TagNode struct {
	ID    string `json:"id"`
	Label string `json:"label"`
	Type  string `json:"type"`
}

type User struct {
	ID               string        `json:"id"`
	Username         string        `json:"username"`
	FollowerCount    int           `json:"followerCount"`
	IsVerifiedSeller bool          `json:"isVerifiedSeller"`
	SoldCount        int           `json:"soldCount"`
	SellerRating     *SellerRating `json:"sellerRating"`
}

type SellerRating struct {
	Overall    float64 `json:"overall"`
	NumReviews int     `json:"numReviews"`
}

// URL is the share link for a stream. On mobile this is a universal link that
// opens the Whatnot app, which matters because giveaway entry is app-only.
func (l LiveStream) URL() string { return "https://www.whatnot.com/live/" + l.ID }

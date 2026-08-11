//go:build contract

// Contract tests run against the live Whatnot endpoint.
//
// Whatnot disables GraphQL introspection, so the queries in this package were
// mapped by probing and there is no schema to validate against at build time.
// These tests are the canary: if Whatnot renames a field or reshapes the feed
// connection, they fail loudly instead of the scanner silently returning zero
// streams forever.
//
//	go test -tags contract ./internal/whatnot/...
package whatnot

import (
	"context"
	"testing"
	"time"
)

const sportsCardsFeedID = "CATEGORY_FEED_V2:TGl2ZXN0cmVhbVRhZ05vZGU6MTA3Mg=="

func TestContractFeedQuery(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	page, err := NewClient().Feed(ctx, sportsCardsFeedID, 10, "")
	if err != nil {
		t.Fatalf("feed query failed: %v", err)
	}
	if page.TotalCount == 0 {
		t.Error("totalCount is 0; feed shape may have changed")
	}
	if len(page.Streams) == 0 {
		t.Fatal("no live streams decoded: the FeedEntity.object path likely changed")
	}

	// At least one stream must carry the fields the EV model depends on.
	var sawViewers, sawSeller bool
	for _, s := range page.Streams {
		if s.ID == "" {
			t.Error("stream with empty ID decoded")
		}
		if s.ActiveViewers > 0 {
			sawViewers = true
		}
		if s.User.Username != "" && s.User.FollowerCount >= 0 {
			sawSeller = true
		}
	}
	if !sawViewers {
		t.Error("no stream reported activeViewers: the EV denominator is gone")
	}
	if !sawSeller {
		t.Error("no stream reported seller info")
	}
	if page.HasNextPage && page.EndCursor == "" {
		t.Error("hasNextPage true but endCursor empty: pagination is broken")
	}
}

func TestContractStreamQuery(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	c := NewClient()
	page, err := c.Feed(ctx, sportsCardsFeedID, 5, "")
	if err != nil {
		t.Fatalf("feed query failed: %v", err)
	}
	if len(page.Streams) == 0 {
		t.Skip("no live streams available to detail-check")
	}

	got, err := c.Stream(ctx, page.Streams[0].ID)
	if err != nil {
		t.Fatalf("stream query failed: %v", err)
	}
	if got.ID != page.Streams[0].ID {
		t.Errorf("id = %q, want %q", got.ID, page.Streams[0].ID)
	}
	if got.Status == "" {
		t.Error("status empty")
	}
	if got.StartedAt().IsZero() {
		t.Error("startTime did not decode; it is epoch millis as a JSON number")
	}
}

// The giveaway trigger depends on activeGiveawayLiveProductId being absent
// from the GraphQL schema and present only on the socket. If Whatnot ever
// exposes it here, detection can be simplified to polling — worth knowing.
func TestContractGiveawayFieldStillAbsent(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	c := NewClient()
	page, err := c.Feed(ctx, sportsCardsFeedID, 1, "")
	if err != nil || len(page.Streams) == 0 {
		t.Skip("no stream available")
	}

	var out struct {
		LiveStream struct {
			ID string `json:"id"`
		} `json:"liveStream"`
	}
	err = c.do(ctx, "GiveawayFieldProbe",
		`query GiveawayFieldProbe($id: ID!) { liveStream(id: $id) { id activeGiveawayLiveProductId } }`,
		map[string]any{"id": page.Streams[0].ID}, &out)
	if err == nil {
		t.Log("NOTE: activeGiveawayLiveProductId is now queryable over GraphQL — " +
			"giveaway detection could switch from socket edges to polling")
	}
}

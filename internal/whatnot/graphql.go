package whatnot

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"time"
)

const (
	graphQLEndpoint = "https://www.whatnot.com/services/graphql/"

	// The web app presents itself with these headers. The endpoint serves
	// anonymous traffic, but it does reject requests that look nothing like
	// the first-party client.
	defaultUserAgent = "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) " +
		"AppleWebKit/537.36 (KHTML, like Gecko) Chrome/128.0.0.0 Safari/537.36"
)

// Client talks to Whatnot's public GraphQL endpoint. Introspection is disabled
// server-side, so the queries below are hand-built against the observed schema
// and are covered by the contract test.
type Client struct {
	HTTP      *http.Client
	UserAgent string
}

func NewClient() *Client {
	return &Client{
		HTTP:      &http.Client{Timeout: 15 * time.Second},
		UserAgent: defaultUserAgent,
	}
}

type gqlRequest struct {
	OperationName string         `json:"operationName"`
	Variables     map[string]any `json:"variables"`
	Query         string         `json:"query"`
}

type gqlError struct {
	Message string `json:"message"`
}

func (e gqlError) Error() string { return e.Message }

type gqlResponse struct {
	Data   json.RawMessage `json:"data"`
	Errors []gqlError      `json:"errors"`
}

func (c *Client) do(ctx context.Context, opName, query string, vars map[string]any, out any) error {
	body, err := json.Marshal(gqlRequest{OperationName: opName, Variables: vars, Query: query})
	if err != nil {
		return err
	}

	// The operation name goes in the query string as well as the body; that is
	// what the first-party client does and it keeps request logs legible.
	u := graphQLEndpoint + "?" + url.Values{
		"operationName": {opName},
		"ssr":           {"0"},
	}.Encode()

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, u, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("content-type", "application/json")
	req.Header.Set("origin", "https://www.whatnot.com")
	req.Header.Set("referer", "https://www.whatnot.com/")
	req.Header.Set("user-agent", c.UserAgent)
	req.Header.Set("x-whatnot-app", "whatnot-web")

	resp, err := c.HTTP.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("graphql %s: http %d", opName, resp.StatusCode)
	}

	var gr gqlResponse
	if err := json.NewDecoder(resp.Body).Decode(&gr); err != nil {
		return fmt.Errorf("graphql %s: decode: %w", opName, err)
	}
	if len(gr.Errors) > 0 {
		msgs := make([]string, 0, len(gr.Errors))
		for _, e := range gr.Errors {
			msgs = append(msgs, e.Message)
		}
		return fmt.Errorf("graphql %s: %s", opName, strings.Join(msgs, "; "))
	}
	return json.Unmarshal(gr.Data, out)
}

// liveStreamFields is shared by both queries so drift shows up in one place.
const liveStreamFields = `
  id
  title
  status
  activeViewers
  totalWatchlistUsers
  startTime
  categories
  pinnedProductId
  explicitContent
  categoryNodes { id label type }
  user {
    id
    username
    followerCount
    isVerifiedSeller
    soldCount
    sellerRating { overall numReviews }
  }`

const feedQuery = `query GiveawayScanFeed($id: ID!, $first: Int!, $after: String) {
  feed(id: $id) {
    id
    title
    objects(first: $first, after: $after) {
      totalCount
      pageInfo { hasNextPage endCursor }
      edges {
        node {
          ... on FeedEntity {
            object {
              __typename
              ... on LiveStream {` + liveStreamFields + `
              }
            }
          }
        }
      }
    }
  }
}`

const streamQuery = `query GiveawayScanStream($id: ID!) {
  liveStream(id: $id) {` + liveStreamFields + `
  }
}`

// FeedPage is one page of a category feed.
type FeedPage struct {
	Title       string
	TotalCount  int
	Streams     []LiveStream
	EndCursor   string
	HasNextPage bool
}

type feedEnvelope struct {
	Feed struct {
		Title   string `json:"title"`
		Objects struct {
			TotalCount int `json:"totalCount"`
			PageInfo   struct {
				HasNextPage bool   `json:"hasNextPage"`
				EndCursor   string `json:"endCursor"`
			} `json:"pageInfo"`
			Edges []struct {
				Node struct {
					// FeedObjectEdge.node is a FeedObject; the concrete type we
					// care about is FeedEntity, whose `object` holds the stream.
					Object struct {
						Typename string `json:"__typename"`
						LiveStream
					} `json:"object"`
				} `json:"node"`
			} `json:"edges"`
		} `json:"objects"`
	} `json:"feed"`
}

// Feed fetches one page of live streams for a category feed ID.
func (c *Client) Feed(ctx context.Context, feedID string, first int, after string) (*FeedPage, error) {
	vars := map[string]any{"id": feedID, "first": first}
	if after != "" {
		vars["after"] = after
	}

	var env feedEnvelope
	if err := c.do(ctx, "GiveawayScanFeed", feedQuery, vars, &env); err != nil {
		return nil, err
	}

	page := &FeedPage{
		Title:       env.Feed.Title,
		TotalCount:  env.Feed.Objects.TotalCount,
		EndCursor:   env.Feed.Objects.PageInfo.EndCursor,
		HasNextPage: env.Feed.Objects.PageInfo.HasNextPage,
	}
	for _, e := range env.Feed.Objects.Edges {
		// Feeds interleave non-stream entities; keep only live streams.
		if e.Node.Object.Typename != "LiveStream" || e.Node.Object.ID == "" {
			continue
		}
		page.Streams = append(page.Streams, e.Node.Object.LiveStream)
	}
	return page, nil
}

// FeedAll pages through a feed until exhausted or limit streams are collected.
func (c *Client) FeedAll(ctx context.Context, feedID string, limit int) ([]LiveStream, error) {
	const pageSize = 50
	var (
		out    []LiveStream
		cursor string
	)
	for len(out) < limit {
		page, err := c.Feed(ctx, feedID, pageSize, cursor)
		if err != nil {
			return out, err
		}
		out = append(out, page.Streams...)
		if !page.HasNextPage || page.EndCursor == "" {
			break
		}
		cursor = page.EndCursor
	}
	if len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

// Stream fetches current detail for a single livestream, most importantly a
// fresh activeViewers count for the EV denominator.
func (c *Client) Stream(ctx context.Context, id string) (*LiveStream, error) {
	var env struct {
		LiveStream *LiveStream `json:"liveStream"`
	}
	if err := c.do(ctx, "GiveawayScanStream", streamQuery, map[string]any{"id": id}, &env); err != nil {
		return nil, err
	}
	if env.LiveStream == nil {
		return nil, fmt.Errorf("stream %s: not found", id)
	}
	return env.LiveStream, nil
}

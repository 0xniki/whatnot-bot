package whatnot

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

// Socket services. Each is a separate Phoenix endpoint with its own topics and
// its own session endpoint: chat and livestream_update live on ServiceLive,
// the giveaway lifecycle on ServiceAuction.
const (
	ServiceLive    = "live"
	ServiceAuction = "auction"
)

// phoenixTokenPrefix is the base64 of "HS256" that begins every Phoenix token.
// The session response's field names are not stable enough to rely on, but the
// token is identifiable by this prefix.
const phoenixTokenPrefix = "SFMyNTY"

// SocketSession is one short-lived credential pair for a socket handshake.
type SocketSession struct {
	Token     string // sessionExtensionToken
	CSRF      string // _csrf_token
	ExpiresAt time.Time
}

// Expired reports whether the session is past its usable life. A small margin
// covers the dial itself.
func (s SocketSession) Expired() bool {
	return !s.ExpiresAt.IsZero() && time.Now().Add(10*time.Second).After(s.ExpiresAt)
}

// MintSession fetches a fresh socket session from the web app's session
// endpoint, the same call the browser makes before each connect.
//
// The tokens it returns live only a few minutes, so they cannot be configured
// statically: the cookie is the durable credential and the token is minted per
// dial. Without a cookie the endpoint still answers, but with a guest session
// whose auction: joins are refused as "unauthorized, user is a guest".
func MintSession(ctx context.Context, client *http.Client, service, cookie string) (SocketSession, error) {
	return mintWith(ctx, client, service, cookie)
}

// mintWith performs the session request. The cookie may be empty when the
// client carries a jar instead.
func mintWith(ctx context.Context, client *http.Client, service, cookie string) (SocketSession, error) {
	if client == nil {
		client = &http.Client{Timeout: 15 * time.Second}
	}
	endpoint := fmt.Sprintf("https://www.whatnot.com/services/%s/socket/v3/session", service)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return SocketSession{}, err
	}
	req.Header.Set("Origin", "https://www.whatnot.com")
	req.Header.Set("Referer", "https://www.whatnot.com/")
	req.Header.Set("User-Agent", defaultUserAgent)
	req.Header.Set("Accept", "application/json")
	if cookie != "" {
		req.Header.Set("Cookie", cookie)
	}

	resp, err := client.Do(req)
	if err != nil {
		return SocketSession{}, fmt.Errorf("mint %s session: %w", service, err)
	}
	defer resp.Body.Close()
	return parseSessionResponse(service, resp)
}

// parseSessionResponse reads a session endpoint reply. The two fields are
// identified by shape rather than by key name: the socket token is the
// Phoenix-prefixed one, the CSRF token is the other string.
func parseSessionResponse(service string, resp *http.Response) (SocketSession, error) {
	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<16))
	if err != nil {
		return SocketSession{}, fmt.Errorf("mint %s session: %w", service, err)
	}
	if resp.StatusCode != http.StatusOK {
		return SocketSession{}, fmt.Errorf("mint %s session: HTTP %d", service, resp.StatusCode)
	}

	var fields map[string]any
	if err := json.Unmarshal(body, &fields); err != nil {
		return SocketSession{}, fmt.Errorf("mint %s session: %w", service, err)
	}

	var s SocketSession
	for _, v := range fields {
		str, ok := v.(string)
		if !ok {
			continue
		}
		if strings.HasPrefix(str, phoenixTokenPrefix) {
			s.Token = str
			continue
		}
		if s.CSRF == "" {
			s.CSRF = str
		}
	}
	// Guest replies carry the token in a Set-Cookie instead of the body.
	if s.Token == "" {
		for _, c := range resp.Cookies() {
			if strings.HasPrefix(c.Value, phoenixTokenPrefix) {
				s.Token = c.Value
				break
			}
		}
	}
	if s.Token == "" {
		return SocketSession{}, fmt.Errorf("mint %s session: response carried no Phoenix token", service)
	}
	if exp, err := TokenExpiry(s.Token); err == nil {
		s.ExpiresAt = exp
	}
	return s, nil
}

// Authenticated reports whether the minted session belongs to a signed-in user
// rather than a guest. Guest sessions mint fine but cannot join auction topics.
func (s SocketSession) Authenticated() bool {
	uid, err := TokenUserID(s.Token)
	return err == nil && uid != ""
}

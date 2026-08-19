package whatnot

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Whatnot's web auth has three nested lifetimes:
//
//	refresh token          365 days   the durable credential
//	access token             5 min    minted from the refresh token
//	sessionExtensionToken    5 min    minted per socket connect
//
// Only the refresh token is worth configuring. AuthSession holds a cookie jar
// seeded from WHATNOT_COOKIE, renews the access token before it lapses, and
// mints socket sessions on demand. An expired access token is rejected with
// HTTP 403 rather than downgraded to a guest, so letting it lapse breaks
// minting outright.
type AuthSession struct {
	client *http.Client
	log    *slog.Logger

	// statePath persists rotated cookies. Refreshing rotates the refresh
	// token, so the copy in WHATNOT_COOKIE is single-use: without persistence
	// the scanner authenticates once and then needs a fresh paste on every
	// restart.
	statePath string

	mu      sync.Mutex
	cookies map[string]string
	order   []string
}

// persistedState is the on-disk cookie snapshot.
type persistedState struct {
	SavedAt time.Time         `json:"saved_at"`
	Cookies map[string]string `json:"cookies"`
}

const (
	whatnotOrigin = "https://www.whatnot.com"

	// refreshURL renews the access token from the refresh token. Confirmed by
	// probing: it answers 401 unauthenticated, while neighbouring paths 404.
	refreshURL = whatnotOrigin + "/services/api/v2/refresh"

	refreshTokenCookie = "__Secure-refresh-token"

	// accessTokenCookie holds a unix-seconds expiry, which is cheaper and more
	// reliable to read than decoding the access token itself.
	accessExpiryCookie = "__Secure-access-token-expiration"

	// refreshMargin renews this long before expiry, so a connect never races
	// the lapse.
	refreshMargin = 60 * time.Second
)

// NewAuthSession seeds a cookie jar from a browser Cookie header.
// NewAuthSession seeds from a Cookie header, then overlays any persisted
// state, which is newer by construction.
func NewAuthSession(cookieHeader, statePath string, log *slog.Logger) (*AuthSession, error) {
	if log == nil {
		log = slog.Default()
	}
	a := &AuthSession{
		// No cookiejar: it sanitises values, and Whatnot sets cookies whose
		// values contain quotes and commas. Those bytes are dropped by
		// net/http's jar, which corrupts the header.
		client:  &http.Client{Timeout: 20 * time.Second},
		log:     log,
		cookies: map[string]string{},
	}
	for _, part := range strings.Split(cookieHeader, ";") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		name, value, ok := strings.Cut(part, "=")
		if !ok {
			continue
		}
		a.set(strings.TrimSpace(name), value)
	}
	if len(a.cookies) == 0 {
		return nil, fmt.Errorf("no cookies parsed from WHATNOT_COOKIE")
	}
	a.statePath = statePath
	if err := a.loadState(); err != nil {
		log.Warn("could not read saved session state", "path", statePath, "err", err)
	}
	if _, ok := a.cookies[refreshTokenCookie]; !ok {
		return nil, fmt.Errorf("no %s in WHATNOT_COOKIE or saved state: copy the full Cookie header from a signed-in request", refreshTokenCookie)
	}
	return a, nil
}

// loadState overlays persisted cookies. Caller runs before any request.
func (a *AuthSession) loadState() error {
	if a.statePath == "" {
		return nil
	}
	raw, err := os.ReadFile(a.statePath)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return nil
		}
		return err
	}
	var st persistedState
	if err := json.Unmarshal(raw, &st); err != nil {
		return err
	}
	saved, ok := st.Cookies[refreshTokenCookie]
	if !ok {
		return nil
	}
	// Prefer whichever refresh token was issued more recently: a freshly
	// pasted cookie should win over stale state, and saved state should win
	// over a cookie that has already been rotated away.
	if cur, ok := a.cookies[refreshTokenCookie]; ok {
		curAt, curOK := jwtIssuedAt(cur)
		savedAt, savedOK := jwtIssuedAt(saved)
		if curOK && savedOK && curAt.After(savedAt) {
			a.log.Info("WHATNOT_COOKIE is newer than saved state; using it",
				"pasted_age", time.Since(curAt).Round(time.Second))
			return nil
		}
	}
	for name, value := range st.Cookies {
		a.set(name, value)
	}
	a.log.Info("restored saved session state", "path", a.statePath, "saved_at", st.SavedAt.Format(time.RFC3339))
	return nil
}

// saveState writes the current cookies. Caller must hold a.mu.
func (a *AuthSession) saveState() {
	if a.statePath == "" {
		return
	}
	snapshot := make(map[string]string, len(a.cookies))
	for k, v := range a.cookies {
		snapshot[k] = v
	}
	raw, err := json.MarshalIndent(persistedState{SavedAt: time.Now(), Cookies: snapshot}, "", "  ")
	if err != nil {
		a.log.Warn("could not encode session state", "err", err)
		return
	}
	// Write-and-rename so a crash mid-write cannot leave a truncated file,
	// which would strand the only live refresh token.
	tmp := a.statePath + ".tmp"
	if err := os.WriteFile(tmp, raw, 0o600); err != nil {
		a.log.Warn("could not write session state", "path", tmp, "err", err)
		return
	}
	if err := os.Rename(tmp, a.statePath); err != nil {
		a.log.Warn("could not replace session state", "path", a.statePath, "err", err)
	}
}

// set records a cookie, preserving first-seen order for a stable header.
func (a *AuthSession) set(name, value string) {
	if _, seen := a.cookies[name]; !seen {
		a.order = append(a.order, name)
	}
	a.cookies[name] = value
}

// header renders the Cookie header verbatim, without net/http's sanitising.
func (a *AuthSession) header() string {
	var b strings.Builder
	for _, name := range a.order {
		v, ok := a.cookies[name]
		if !ok {
			continue
		}
		if b.Len() > 0 {
			b.WriteString("; ")
		}
		b.WriteString(name)
		b.WriteByte('=')
		b.WriteString(v)
	}
	return b.String()
}

// do sends a request carrying the current cookies and absorbs any Set-Cookie
// updates. Caller must hold a.mu.
func (a *AuthSession) do(req *http.Request) (*http.Response, error) {
	req.Header.Set("Cookie", a.header())
	req.Header.Set("User-Agent", defaultUserAgent)
	req.Header.Set("Origin", whatnotOrigin)
	req.Header.Set("Referer", whatnotOrigin+"/")

	resp, err := a.client.Do(req)
	if err != nil {
		return nil, err
	}
	for _, c := range resp.Cookies() {
		if c.Value == "" {
			continue
		}
		a.set(c.Name, c.Value)
	}
	return resp, nil
}

// accessExpiry reads the current access-token expiry.
func (a *AuthSession) accessExpiry() (time.Time, bool) {
	v, ok := a.cookies[accessExpiryCookie]
	if !ok {
		return time.Time{}, false
	}
	secs, err := strconv.ParseInt(strings.TrimSpace(v), 10, 64)
	if err != nil {
		return time.Time{}, false
	}
	return time.Unix(secs, 0), true
}

// refresh renews the access token. Caller must hold a.mu.
//
// Whether the refresh token itself rotates matters to the operator: if it
// does, this process and the browser hold different tokens and will invalidate
// each other, so the rotation is logged rather than passing silently.
func (a *AuthSession) refresh(ctx context.Context) error {
	before := a.cookies[refreshTokenCookie]

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, refreshURL,
		strings.NewReader("{}"))
	if err != nil {
		return err
	}
	// The web client selects cookie auth with a literal Authorization: Cookie
	// header and posts an empty JSON body. Without both, the endpoint answers
	// 401 even with a perfectly good refresh token.
	req.Header.Set("Authorization", "Cookie")
	req.Header.Set("Content-Type", "application/json")

	resp, err := a.do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	io.Copy(io.Discard, io.LimitReader(resp.Body, 1<<16))

	if resp.StatusCode == http.StatusUnauthorized {
		// Age is the useful diagnostic: these tokens are rotated on every
		// renewal the browser performs, so a copy taken minutes ago is
		// already superseded even though its own expiry is a year away.
		age := "unknown age"
		if iat, ok := jwtIssuedAt(before); ok {
			age = "issued " + time.Since(iat).Round(time.Second).String() + " ago"
		}
		return fmt.Errorf("refresh rejected (HTTP 401): refresh token %s is not accepted — "+
			"it was most likely rotated by the browser; re-copy WHATNOT_COOKIE", age)
	}
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("refresh: HTTP %d", resp.StatusCode)
	}

	after := a.cookies[refreshTokenCookie]
	if before != "" && after != "" && before != after {
		// Rotation is expected on every refresh. It matters because the token
		// is now single-use: whoever refreshed last holds the only live one.
		a.log.Debug("refresh token rotated; persisting")
	}
	a.saveState()
	exp, _ := a.accessExpiry()
	a.log.Info("access token renewed", "valid_for", time.Until(exp).Round(time.Second))
	return nil
}

// Mint returns a socket session for one service, refreshing the access token
// first when it is close to expiry.
func (a *AuthSession) Mint(ctx context.Context, service string) (SocketSession, error) {
	a.mu.Lock()
	defer a.mu.Unlock()

	if exp, ok := a.accessExpiry(); ok && time.Now().Add(refreshMargin).After(exp) {
		if err := a.refresh(ctx); err != nil {
			// Report but continue: the mint below gives the definitive answer.
			a.log.Warn("access token refresh failed", "err", err)
		}
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet,
		fmt.Sprintf("https://www.whatnot.com/services/%s/socket/v3/session", service), nil)
	if err != nil {
		return SocketSession{}, err
	}
	req.Header.Set("Accept", "application/json")
	resp, err := a.do(req)
	if err != nil {
		return SocketSession{}, err
	}
	defer resp.Body.Close()
	return parseSessionResponse(service, resp)
}

// CookieHeader renders the current cookies for callers that must send them
// outside the HTTP client — notably the websocket upgrade.
func (a *AuthSession) CookieHeader() string {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.header()
}

// AccessTokenValid reports whether the jar currently holds an unexpired access
// token, without performing any network call.
func (a *AuthSession) AccessTokenValid() bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	exp, ok := a.accessExpiry()
	return ok && time.Now().Before(exp)
}

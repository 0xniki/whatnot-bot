package whatnot

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/nshafer/phx"
)

const (
	// DefaultClientVersion mirrors the web app's build stamp, sent on every
	// socket connect. Not validated today, but cheap to keep current.
	DefaultClientVersion = "20260819-0059"

	// Socket path WITHOUT the trailing /websocket: the phx transport appends
	// that segment itself. Including it yields /socket/websocket/websocket and
	// a "bad handshake".
	socketURLFormat = "wss://www.whatnot.com/services/%s/socket"

	socketOpenTimeout = 15 * time.Second

	// After a failed dial, refuse further dials briefly. Without this, joining
	// a batch of N streams against a broken endpoint costs N × the open
	// timeout before anything is reported.
	dialFailureCooldown = 30 * time.Second
)

// Handler receives every subscribed event for a watched stream. It is called
// from phx's callback goroutines, so implementations must be safe for
// concurrent use and must not block.
type Handler func(streamID, event string, payload any)

// PoolOptions configures a Pool.
type PoolOptions struct {
	// ClientVersion mirrors the web app's build stamp.
	ClientVersion string

	// Service selects the socket endpoint: ServiceLive for chat topics,
	// ServiceAuction for the giveaway lifecycle. Defaults to ServiceLive.
	Service string

	// Auth mints socket sessions, renewing the access token as needed. When
	// set, the pool mints fresh credentials before every dial, which is the
	// only way to stay authenticated: every token in the chain below the
	// refresh token expires in about five minutes.
	Auth *AuthSession

	// Token is a pre-minted sessionExtensionToken, used only when Cookie is
	// empty. It expires within minutes of being issued, so it is useful for
	// one-shot diagnostics rather than for running the scanner.
	Token string

	// MaxPerSocket caps channels per websocket. 30 was verified clean; 50 is
	// the default with headroom.
	MaxPerSocket int

	// Events to bind on every channel.
	Events []string

	// TopicPrefix selects which Phoenix topic to join per stream. Defaults to
	// TopicChat. The giveaway_* events are published on TopicAuction instead,
	// which rejects unauthenticated joins outright.
	TopicPrefix string

	Handler Handler
	Logger  *slog.Logger

	// HTTPClient is used for session minting. Defaults to a 15s client.
	HTTPClient *http.Client
}

// Pool multiplexes many chat:<uuid> channels across as few websockets as
// possible, growing by one socket per MaxPerSocket channels.
type Pool struct {
	opts PoolOptions

	mu          sync.Mutex
	sockets     []*phx.Socket
	states      []*socketState
	counts      []int
	channels    map[string]*joinedChannel
	closed      bool
	dialBlocked time.Time

	// Both are written from phx callback goroutines.
	authSeen   atomic.Bool // an auth-gated event arrived
	authDenied atomic.Bool // a join was refused as unauthorized
}

// isAuthRefusal recognises a join rejection caused by credentials rather than
// by a bad topic or a transient error.
func isAuthRefusal(resp string) bool {
	r := strings.ToLower(resp)
	for _, marker := range []string{"unauthorized", "not authorized", "forbidden", "code:403"} {
		if strings.Contains(r, marker) {
			return true
		}
	}
	return false
}

// socketState holds the credentials of one socket's most recent dial. Each
// socket mints its own, and a reconnect replaces them, so channels must read
// the current value at (re)join time rather than capturing it once.
type socketState struct {
	mu    sync.Mutex
	token string
}

func (s *socketState) set(token string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.token = token
}

func (s *socketState) get() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.token
}

// joinedChannel remembers which socket hosts a channel so Leave frees the
// right slot and packing stays accurate.
type joinedChannel struct {
	ch        *phx.Channel
	socketIdx int
}

func NewPool(opts PoolOptions) *Pool {
	if opts.MaxPerSocket <= 0 {
		opts.MaxPerSocket = 50
	}
	if opts.ClientVersion == "" {
		opts.ClientVersion = DefaultClientVersion
	}
	if len(opts.Events) == 0 {
		opts.Events = AnonymousEvents
	}
	if opts.TopicPrefix == "" {
		opts.TopicPrefix = TopicChat
	}
	if opts.Service == "" {
		opts.Service = ServiceLive
	}
	if opts.HTTPClient == nil {
		opts.HTTPClient = &http.Client{Timeout: 15 * time.Second}
	}
	if opts.Logger == nil {
		opts.Logger = slog.Default()
	}
	return &Pool{opts: opts, channels: make(map[string]*joinedChannel)}
}

// HasCredentials reports whether this pool was configured with a cookie or a
// token. It says nothing about whether the server accepted them — see
// AuthConfirmed and AuthDenied.
func (p *Pool) HasCredentials() bool { return p.opts.Auth != nil || p.opts.Token != "" }

// AuthConfirmed reports whether an auth-gated event has actually arrived. A
// rejected or expired token still yields a working anonymous socket, so this
// is the only honest signal that authentication took: a token that the server
// ignores looks identical to a good one until a giveaway_* event fails to
// show up.
func (p *Pool) AuthConfirmed() bool { return p.authSeen.Load() }

// AuthDenied reports whether the server refused a join as unauthorized. This
// is a positive signal of failure, available within seconds of the first join
// rather than after waiting for events that will never arrive.
func (p *Pool) AuthDenied() bool { return p.authDenied.Load() }

// endpoint builds a handshake URL, minting a fresh session when a cookie is
// configured. Minting happens per dial rather than once at startup because the
// token's lifetime is measured in minutes.
func (p *Pool) endpoint(ctx context.Context, st *socketState) (*url.URL, error) {
	u, _ := url.Parse(fmt.Sprintf(socketURLFormat, p.opts.Service))
	q := u.Query()
	q.Set("client_layer", "nextjs")
	q.Set("client_type", "web")
	q.Set("client_version", p.opts.ClientVersion)
	q.Set("vsn", "2.0.0")

	switch {
	case p.opts.Auth != nil:
		sess, err := p.opts.Auth.Mint(ctx, p.opts.Service)
		if err != nil {
			return nil, err
		}
		if !sess.Authenticated() {
			// A guest session mints successfully and then fails at join time,
			// so name the cause here rather than at the symptom.
			p.opts.Logger.Error("minted a GUEST session: the cookie is missing, expired, or not signed in",
				"service", p.opts.Service)
		}
		q.Set("sessionExtensionToken", sess.Token)
		if sess.CSRF != "" {
			q.Set("_csrf_token", sess.CSRF)
		}
		st.set(sess.Token)
	case p.opts.Token != "":
		q.Set("sessionExtensionToken", p.opts.Token)
		st.set(p.opts.Token)
	}

	u.RawQuery = q.Encode()
	return u, nil
}

// newSocket dials a fresh websocket and waits for it to open.
func (p *Pool) newSocket(ctx context.Context) (*phx.Socket, *socketState, error) {
	st := &socketState{}
	endpoint, err := p.endpoint(ctx, st)
	if err != nil {
		return nil, nil, err
	}
	socket := phx.NewSocket(endpoint)
	socket.Logger = phx.NewNoopLogger()
	socket.HeartbeatInterval = 25 * time.Second

	// Credentials live about five minutes, and the server closes sockets
	// routinely, so every reconnect needs freshly minted ones. Without this
	// the library replays the original URL and silently reconnects
	// unauthenticated, which shows up as giveaway events simply stopping.
	socket.EndPointFunc = func() (*url.URL, http.Header, error) {
		u, err := p.endpoint(context.Background(), st)
		if err != nil {
			return nil, nil, err
		}
		header := http.Header{
			"Origin":     {"https://www.whatnot.com"},
			"User-Agent": {defaultUserAgent},
		}
		if p.opts.Auth != nil {
			header.Set("Cookie", p.opts.Auth.CookieHeader())
		}
		return u, header, nil
	}

	// Phoenix enforces check_origin on websocket upgrades: a handshake with no
	// Origin is rejected outright ("bad handshake"). The browser sets this
	// implicitly; a Go client must send it explicitly.
	socket.RequestHeader = http.Header{
		"Origin":     {"https://www.whatnot.com"},
		"User-Agent": {defaultUserAgent},
	}
	// The auction service authenticates the upgrade itself, not just the
	// session mint, so the browser's cookies have to ride along.
	if p.opts.Auth != nil {
		socket.RequestHeader.Set("Cookie", p.opts.Auth.CookieHeader())
	}

	opened := make(chan struct{})
	var once sync.Once
	socket.OnOpen(func() { once.Do(func() { close(opened) }) })
	socket.OnError(func(err error) {
		p.opts.Logger.Warn("socket error", "err", err, "service", p.opts.Service)
	})

	if err := socket.Connect(); err != nil {
		return nil, nil, fmt.Errorf("connect: %w", err)
	}

	select {
	case <-opened:
		return socket, st, nil
	case <-ctx.Done():
		_ = socket.Disconnect()
		return nil, nil, ctx.Err()
	case <-time.After(socketOpenTimeout):
		_ = socket.Disconnect()
		return nil, nil, fmt.Errorf("timed out waiting for socket open")
	}
}

// socketWithCapacity returns a socket with room for another channel, creating
// one if needed. Caller must hold p.mu.
func (p *Pool) socketWithCapacity(ctx context.Context) (*phx.Socket, int, error) {
	for i, s := range p.sockets {
		if p.counts[i] < p.opts.MaxPerSocket && s.IsConnectedOrConnecting() {
			return s, i, nil
		}
	}
	if time.Now().Before(p.dialBlocked) {
		return nil, 0, fmt.Errorf("socket dialing in cooldown after recent failure")
	}
	s, st, err := p.newSocket(ctx)
	if err != nil {
		p.dialBlocked = time.Now().Add(dialFailureCooldown)
		return nil, 0, err
	}
	p.sockets = append(p.sockets, s)
	p.states = append(p.states, st)
	p.counts = append(p.counts, 0)
	return s, len(p.sockets) - 1, nil
}

// Join subscribes to a stream's chat channel. It is idempotent.
func (p *Pool) Join(ctx context.Context, streamID string) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return fmt.Errorf("pool closed")
	}
	if _, ok := p.channels[streamID]; ok {
		return nil
	}

	socket, idx, err := p.socketWithCapacity(ctx)
	if err != nil {
		return err
	}

	topic := p.opts.TopicPrefix + streamID
	ch := socket.Channel(topic, nil)
	for _, ev := range p.opts.Events {
		event := ev
		ch.On(event, func(payload any) {
			if IsAuthGated(event) {
				p.authSeen.Store(true)
			}
			p.opts.Handler(streamID, event, payload)
		})
	}

	join, err := ch.Join()
	if err != nil {
		return fmt.Errorf("join %s: %w", topic, err)
	}
	// OnJoin fires on rejoins too, which matters: the server closes sockets
	// routinely, and a channel that rejoins without re-presenting the token is
	// silently unauthenticated.
	state := p.states[idx]
	ch.OnJoin(func(any) {
		token := state.get()
		if token == "" {
			return
		}
		if _, err := ch.Push(EventExtendSession, map[string]string{"sessionExtensionToken": token}); err != nil {
			p.opts.Logger.Warn("extend_session failed", "stream", streamID, "err", err)
		}
	})
	join.Receive("error", func(resp any) {
		// Refusals are worded differently per service — the live socket says
		// "unauthorized, user is a guest", the auction socket returns 403
		// FORBIDDEN "not authorized" — but either is a definitive answer about
		// authentication, unlike waiting for events that never come.
		if isAuthRefusal(fmt.Sprint(resp)) {
			if p.authDenied.CompareAndSwap(false, true) {
				p.opts.Logger.Error("channel join unauthorized: session token absent, expired, or rejected",
					"topic", topic, "resp", resp)
			}
			return
		}
		p.opts.Logger.Warn("channel join rejected", "stream", streamID, "resp", resp)
	})

	p.channels[streamID] = &joinedChannel{ch: ch, socketIdx: idx}
	p.counts[idx]++
	return nil
}

// Leave unsubscribes from a stream's channel.
func (p *Pool) Leave(streamID string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	jc, ok := p.channels[streamID]
	if !ok {
		return
	}
	if _, err := jc.ch.Leave(); err != nil {
		p.opts.Logger.Debug("leave failed", "stream", streamID, "err", err)
	}
	delete(p.channels, streamID)
	if jc.socketIdx < len(p.counts) && p.counts[jc.socketIdx] > 0 {
		p.counts[jc.socketIdx]--
	}
}

// Watching returns the set of currently joined stream IDs.
func (p *Pool) Watching() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make([]string, 0, len(p.channels))
	for id := range p.channels {
		out = append(out, id)
	}
	return out
}

// Stats reports pool occupancy, useful for logging and the probe command.
func (p *Pool) Stats() (sockets, channels int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.sockets), len(p.channels)
}

func (p *Pool) Close() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.closed = true
	for _, s := range p.sockets {
		_ = s.Disconnect()
	}
	p.sockets = nil
	p.counts = nil
	p.channels = make(map[string]*joinedChannel)
	return nil
}

// DecodeLivestreamUpdate is a convenience for handlers.
func DecodeLivestreamUpdate(payload any) (*LivestreamUpdate, error) {
	var u LivestreamUpdate
	if _, err := decodePayload(payload, &u); err != nil {
		return nil, err
	}
	return &u, nil
}

// DecodeChatMessage is a convenience for handlers.
func DecodeChatMessage(payload any) (*ChatMessage, error) {
	var m ChatMessage
	if _, err := decodePayload(payload, &m); err != nil {
		return nil, err
	}
	return &m, nil
}

// DecodeLatestMessages is a convenience for handlers.
func DecodeLatestMessages(payload any) (*LatestMessages, error) {
	var m LatestMessages
	if _, err := decodePayload(payload, &m); err != nil {
		return nil, err
	}
	return &m, nil
}

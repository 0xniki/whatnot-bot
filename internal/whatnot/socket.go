package whatnot

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"sync"
	"time"

	"github.com/nshafer/phx"
)

const (
	// Base socket path WITHOUT the trailing /websocket: the phx transport
	// appends that segment itself. Including it yields /socket/websocket/websocket
	// and a "bad handshake".
	liveSocketURL = "wss://www.whatnot.com/services/live/socket"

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

	// Token is a Whatnot session token. Empty means anonymous, which still
	// receives livestream_update (and therefore giveaway detection) but not
	// the giveaway_* events.
	Token string

	// MaxPerSocket caps channels per websocket. 30 was verified clean; 50 is
	// the default with headroom.
	MaxPerSocket int

	// Events to bind on every channel.
	Events []string

	Handler Handler
	Logger  *slog.Logger
}

// Pool multiplexes many chat:<uuid> channels across as few websockets as
// possible, growing by one socket per MaxPerSocket channels.
type Pool struct {
	opts PoolOptions

	mu          sync.Mutex
	sockets     []*phx.Socket
	counts      []int
	channels    map[string]*joinedChannel
	closed      bool
	dialBlocked time.Time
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
		opts.ClientVersion = "20260811-0026"
	}
	if len(opts.Events) == 0 {
		opts.Events = AnonymousEvents
	}
	if opts.Logger == nil {
		opts.Logger = slog.Default()
	}
	return &Pool{opts: opts, channels: make(map[string]*joinedChannel)}
}

// Authenticated reports whether this pool carries a session token.
func (p *Pool) Authenticated() bool { return p.opts.Token != "" }

func (p *Pool) endpoint() *url.URL {
	u, _ := url.Parse(liveSocketURL)
	q := u.Query()
	q.Set("client_layer", "nextjs")
	q.Set("client_type", "web")
	q.Set("client_version", p.opts.ClientVersion)
	// The web client always sends token, empty when logged out.
	q.Set("token", p.opts.Token)
	u.RawQuery = q.Encode()
	return u
}

// newSocket dials a fresh websocket and waits for it to open.
func (p *Pool) newSocket(ctx context.Context) (*phx.Socket, error) {
	socket := phx.NewSocket(p.endpoint())
	socket.Logger = phx.NewNoopLogger()
	socket.HeartbeatInterval = 25 * time.Second

	// Phoenix enforces check_origin on websocket upgrades: a handshake with no
	// Origin is rejected outright ("bad handshake"). The browser sets this
	// implicitly; a Go client must send it explicitly.
	socket.RequestHeader = http.Header{
		"Origin":     {"https://www.whatnot.com"},
		"User-Agent": {defaultUserAgent},
	}

	opened := make(chan struct{})
	var once sync.Once
	socket.OnOpen(func() { once.Do(func() { close(opened) }) })
	socket.OnError(func(err error) {
		p.opts.Logger.Warn("socket error", "err", err, "authenticated", p.Authenticated())
	})

	if err := socket.Connect(); err != nil {
		return nil, fmt.Errorf("connect: %w", err)
	}

	select {
	case <-opened:
		return socket, nil
	case <-ctx.Done():
		_ = socket.Disconnect()
		return nil, ctx.Err()
	case <-time.After(socketOpenTimeout):
		_ = socket.Disconnect()
		return nil, fmt.Errorf("timed out waiting for socket open")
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
	s, err := p.newSocket(ctx)
	if err != nil {
		p.dialBlocked = time.Now().Add(dialFailureCooldown)
		return nil, 0, err
	}
	p.sockets = append(p.sockets, s)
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

	topic := "chat:" + streamID
	ch := socket.Channel(topic, nil)
	for _, ev := range p.opts.Events {
		event := ev
		ch.On(event, func(payload any) {
			p.opts.Handler(streamID, event, payload)
		})
	}

	join, err := ch.Join()
	if err != nil {
		return fmt.Errorf("join %s: %w", topic, err)
	}
	join.Receive("error", func(resp any) {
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

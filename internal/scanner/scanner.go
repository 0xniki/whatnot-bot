// Package scanner ties discovery, socket watching, scoring and alerting
// together.
//
// The detection path is: livestream_update carries activeGiveawayLiveProductId,
// which flips from empty to a product UUID exactly when a giveaway opens. That
// edge is the trigger; everything after it is scoring and delivery, and all of
// it is on a deadline, because entry closes when the winner is drawn.
package scanner

import (
	"context"
	"log/slog"
	"sort"
	"sync"
	"time"

	"github.com/0xniki/whatnot-bot/internal/config"
	"github.com/0xniki/whatnot-bot/internal/model"
	"github.com/0xniki/whatnot-bot/internal/notify"
	"github.com/0xniki/whatnot-bot/internal/store"
	"github.com/0xniki/whatnot-bot/internal/whatnot"
)

// chatBufferSize is how many recent messages are kept per stream for prize
// extraction. Sellers announce the prize shortly before opening entries.
const chatBufferSize = 40

type Scanner struct {
	cfg      *config.Config
	gql      *whatnot.Client
	store    *store.Store
	priors   *model.Priors
	notifier *notify.Notifier
	log      *slog.Logger

	anon *whatnot.Pool
	auth *whatnot.Pool

	mu        sync.Mutex
	streams   map[string]whatnot.LiveStream
	giveaways map[string]string // streamID -> active product ID
	chat      map[string]*ringBuffer
	active    map[string]*activeGiveaway

	// authDetails holds the last giveaway_started seen per stream: the real
	// prize name and restriction type, which beat anything inferred from chat.
	authDetails map[string]whatnot.GiveawayStarted

	// authSession is the credential session shared by the auth pool and by startup
	// validation.
	authSession *whatnot.AuthSession
	promoted    map[string]bool
}

// activeGiveaway tracks one in-flight giveaway between start and end.
type activeGiveaway struct {
	RowID     int64
	ProductID string
	StreamID  string
	StartedAt time.Time
	Viewers   int
	Alert     notify.Alert
	MessageID int
	Notified  bool
}

func New(cfg *config.Config, st *store.Store, n *notify.Notifier, log *slog.Logger) *Scanner {
	s := &Scanner{
		cfg:         cfg,
		gql:         whatnot.NewClient(),
		store:       st,
		priors:      model.NewPriors(st),
		notifier:    n,
		log:         log,
		streams:     make(map[string]whatnot.LiveStream),
		giveaways:   make(map[string]string),
		chat:        make(map[string]*ringBuffer),
		active:      make(map[string]*activeGiveaway),
		authDetails: make(map[string]whatnot.GiveawayStarted),
		promoted:    make(map[string]bool),
	}

	var auth *whatnot.AuthSession
	if cfg.Cookie != "" {
		a, err := whatnot.NewAuthSession(cfg.Cookie, cfg.StatePath, log)
		if err != nil {
			log.Error("WHATNOT_COOKIE unusable", "err", err)
		} else {
			auth = a
		}
	}

	s.anon = whatnot.NewPool(whatnot.PoolOptions{
		ClientVersion: cfg.ClientVersion,
		MaxPerSocket:  cfg.ChannelsPerSocket,
		Events:        whatnot.AnonymousEvents,
		Logger:        log,
		Handler:       s.handleAnon,
	})

	if auth != nil || cfg.SessionToken != "" {
		s.auth = whatnot.NewPool(whatnot.PoolOptions{
			ClientVersion: cfg.ClientVersion,
			Service:       whatnot.ServiceLive,
			Auth:          auth,
			Token:         cfg.SessionToken,
			MaxPerSocket:  cfg.MaxAuthListeners,
			TopicPrefix:   whatnot.TopicAuction,
			Events:        whatnot.GiveawayEvents,
			Logger:        log,
			Handler:       s.handleAuth,
		})
	}
	s.authSession = auth
	return s
}

// Auth exposes the session so callers can validate credentials at startup
// without constructing a second one: two sessions would refresh independently
// and rotate each other's refresh token out from under themselves.
func (s *Scanner) Auth() *whatnot.AuthSession { return s.authSession }

func (s *Scanner) Close() {
	s.anon.Close()
	if s.auth != nil {
		s.auth.Close()
	}
}

// authConfirmWindow is how long to wait for the first auth-gated event before
// concluding the session token is not working. Giveaways are frequent enough
// across a full watch pool that silence this long means the token, not a quiet
// market.
const authConfirmWindow = 10 * time.Minute

// Run drives the discovery loop until ctx is cancelled.
func (s *Scanner) Run(ctx context.Context) error {
	if err := s.discover(ctx); err != nil {
		s.log.Error("initial discovery failed", "err", err)
	}
	go s.watchAuth(ctx)

	t := time.NewTicker(s.cfg.DiscoveryInterval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-t.C:
			if err := s.discover(ctx); err != nil {
				s.log.Error("discovery failed", "err", err)
			}
		}
	}
}

// watchAuth reports whether the session token was actually accepted. A
// rejected or expired token still connects and still receives anonymous
// events, so without this the scanner would claim to be authenticated while
// silently missing every giveaway_* event.
func (s *Scanner) watchAuth(ctx context.Context) {
	if s.auth == nil {
		return
	}
	t := time.NewTicker(5 * time.Second)
	defer t.Stop()
	deadline := time.Now().Add(authConfirmWindow)
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			if s.auth.AuthDenied() {
				s.log.Error("session token rejected: auction topic joins refused as unauthorized; " +
					"running effectively anonymous (tokens expire in ~5 minutes)")
				return
			}
			if s.auth.AuthConfirmed() {
				s.log.Info("session token accepted: auth-gated giveaway events are arriving")
				return
			}
			if time.Now().After(deadline) {
				s.log.Warn("no auth-gated event in "+authConfirmWindow.String()+"; session token is likely rejected or expired, running effectively anonymous",
					"watching", len(s.auth.Watching()))
				return
			}
		}
	}
}

// discover refreshes the candidate set and reconciles the watch pool.
func (s *Scanner) discover(ctx context.Context) error {
	var all []whatnot.LiveStream
	for _, cat := range s.cfg.Categories {
		streams, err := s.gql.FeedAll(ctx, cat.FeedID(), s.cfg.WatchPoolSize)
		if err != nil {
			s.log.Warn("feed failed", "category", cat.Slug, "err", err)
			continue
		}
		all = append(all, streams...)
	}
	if len(all) == 0 {
		return nil
	}

	// Deduplicate: a stream can appear in several category feeds.
	seen := make(map[string]bool, len(all))
	unique := all[:0]
	for _, st := range all {
		if seen[st.ID] || !st.IsLive() {
			continue
		}
		seen[st.ID] = true
		unique = append(unique, st)
	}

	for _, st := range unique {
		s.persistStream(ctx, st)
	}

	ranked := s.rank(ctx, unique)
	if len(ranked) > s.cfg.WatchPoolSize {
		ranked = ranked[:s.cfg.WatchPoolSize]
	}

	want := make(map[string]bool, len(ranked))
	s.mu.Lock()
	for _, st := range ranked {
		want[st.ID] = true
		s.streams[st.ID] = st
	}
	s.mu.Unlock()

	// Drop channels that fell out of the candidate set, but never drop one
	// with a giveaway in flight.
	for _, id := range s.anon.Watching() {
		if want[id] {
			continue
		}
		s.mu.Lock()
		inFlight := s.active[id] != nil
		s.mu.Unlock()
		if inFlight {
			continue
		}
		s.anon.Leave(id)
		s.mu.Lock()
		delete(s.streams, id)
		delete(s.chat, id)
		delete(s.giveaways, id)
		s.mu.Unlock()
	}

	joined := 0
	for _, st := range ranked {
		if err := s.anon.Join(ctx, st.ID); err != nil {
			s.log.Warn("join failed", "stream", st.ID, "err", err)
			continue
		}
		joined++
	}

	sockets, channels := s.anon.Stats()
	s.log.Info("discovery complete",
		"candidates", len(unique), "watching", channels, "joined", joined, "sockets", sockets)
	return nil
}

// rank orders streams by how much a watched channel is worth. Giveaway
// frequency is the signal for "will this stream fire at all"; low viewer count
// is the signal for "will it be worth entering when it does".
func (s *Scanner) rank(ctx context.Context, streams []whatnot.LiveStream) []whatnot.LiveStream {
	type scored struct {
		st    whatnot.LiveStream
		score float64
	}
	out := make([]scored, 0, len(streams))
	for _, st := range streams {
		rate, err := s.priors.GiveawayRate(ctx, st.User.ID)
		if err != nil {
			rate = 0
		}
		// Cold start: without history every stream scores on scarcity alone,
		// which is the right default bias.
		viewers := float64(st.ActiveViewers)
		if viewers < 5 {
			viewers = 5
		}
		out = append(out, scored{st: st, score: (rate + 0.1) / viewers})
	}
	sort.SliceStable(out, func(i, j int) bool { return out[i].score > out[j].score })

	res := make([]whatnot.LiveStream, len(out))
	for i, o := range out {
		res[i] = o.st
	}
	return res
}

func (s *Scanner) persistStream(ctx context.Context, st whatnot.LiveStream) {
	rating := 0.0
	if st.User.SellerRating != nil {
		rating = st.User.SellerRating.Overall
	}
	if err := s.store.UpsertSeller(ctx, store.Seller{
		ID:            st.User.ID,
		Username:      st.User.Username,
		FollowerCount: st.User.FollowerCount,
		SoldCount:     st.User.SoldCount,
		Rating:        rating,
	}); err != nil {
		s.log.Warn("upsert seller failed", "err", err)
	}
	if err := s.store.UpsertStream(ctx, store.StreamObservation{
		ID:            st.ID,
		Title:         st.Title,
		SellerID:      st.User.ID,
		Category:      st.CategoryLabel(),
		ActiveViewers: st.ActiveViewers,
		Watchlist:     st.TotalWatchlistUsers,
		StartedAt:     st.StartedAt(),
	}); err != nil {
		s.log.Warn("upsert stream failed", "err", err)
	}
}

// handleAnon processes events from the anonymous pool. It must not block: phx
// dispatches callbacks per channel, and slow handlers stall the socket.
func (s *Scanner) handleAnon(streamID, event string, payload any) {
	switch event {
	case whatnot.EventNewMessage:
		if m, err := whatnot.DecodeChatMessage(payload); err == nil && m.Message != "" {
			s.appendChat(streamID, m.Message)
		}

	case whatnot.EventLatestMessages:
		if lm, err := whatnot.DecodeLatestMessages(payload); err == nil {
			for _, m := range lm.Messages {
				if m.Message != "" {
					s.appendChat(streamID, m.Message)
				}
			}
		}

	case whatnot.EventLivestreamUpdate:
		u, err := whatnot.DecodeLivestreamUpdate(payload)
		if err != nil {
			return
		}
		s.mu.Lock()
		prev := s.giveaways[streamID]
		cur := u.ActiveGiveawayLiveProductID
		switch {
		case prev == "" && cur != "":
			s.giveaways[streamID] = cur
			s.mu.Unlock()
			go s.onGiveawayStart(streamID, cur, time.Now())
			return
		case prev != "" && cur == "":
			delete(s.giveaways, streamID)
			s.mu.Unlock()
			go s.onGiveawayEnd(streamID, prev, time.Now())
			return
		}
		s.mu.Unlock()
	}
}

// handleAuth processes the auth-gated giveaway events, which carry the real
// prize details and the exact entrant count.
func (s *Scanner) handleAuth(streamID, event string, payload any) {
	raw, err := whatnot.MarshalPayload(payload)
	if err != nil {
		return
	}

	switch event {
	case whatnot.EventGiveawayEntryCountUpdated:
		count, ok := whatnot.ParseEntryCount(raw)
		if !ok {
			s.log.Warn("unrecognised entry count payload", "stream", streamID, "raw", truncate(string(raw), 300))
			return
		}
		go s.onExactEntrants(streamID, count)

	case whatnot.EventGiveawayStarted:
		g, ok := whatnot.ParseGiveawayStarted(raw)
		if !ok {
			s.log.Warn("unrecognised giveaway_started payload", "stream", streamID, "raw", truncate(string(raw), 300))
			return
		}
		s.mu.Lock()
		s.authDetails[streamID] = g
		s.mu.Unlock()
		s.log.Info("giveaway details",
			"stream", streamID, "prize", g.PrizeText(), "type", g.Type(), "entrants", g.Giveaway.EntryCount)
		if c := g.Giveaway.EntryCount; c > 0 {
			go s.onExactEntrants(streamID, c)
		}

	case whatnot.EventGiveawayWon, whatnot.EventGiveawayEndedNoWinner:
		go s.onGiveawayEnd(streamID, "", time.Now())
	}
}

func (s *Scanner) appendChat(streamID, msg string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	rb, ok := s.chat[streamID]
	if !ok {
		rb = newRingBuffer(chatBufferSize)
		s.chat[streamID] = rb
	}
	rb.Add(msg)
}

// onGiveawayStart scores a freshly opened giveaway and alerts if it clears the
// bar and is still reachable.
func (s *Scanner) onGiveawayStart(streamID, productID string, at time.Time) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	s.mu.Lock()
	st, known := s.streams[streamID]
	chatLines := []string{}
	if rb := s.chat[streamID]; rb != nil {
		chatLines = rb.Items()
	}
	s.mu.Unlock()
	if !known {
		return
	}

	// A fresh viewer count matters: the denominator moves fast, and the count
	// from the last discovery pass can be minutes stale.
	viewers := st.ActiveViewers
	if fresh, err := s.gql.Stream(ctx, streamID); err == nil {
		viewers = fresh.ActiveViewers
		st = *fresh
	}

	prizeValue, prizeSource, prizeText, prizeObserved := s.estimatePrize(ctx, st, chatLines)

	// The authenticated event names the prize outright, which beats mining it
	// out of chat. Its own text is also worth running through the extractor,
	// since names like "$50 Gift Card" carry a value.
	s.mu.Lock()
	details, haveDetails := s.authDetails[streamID]
	s.mu.Unlock()
	giveawayType := ""
	if haveDetails && details.ProductID() == productID {
		giveawayType = details.Type()
		if t := details.PrizeText(); t != "" {
			prizeText = t
			if v, _, ok := model.ExtractPrizeValue([]string{t, details.Product.Description}); ok {
				prizeValue, prizeSource, prizeObserved = v, "giveaway_product", true
			}
		}
	}
	entryRate, err := s.priors.EntryRate(ctx, st.User.ID)
	if err != nil {
		entryRate = model.DefaultEntryRate
	}

	res := model.Score(model.Input{
		ActiveViewers: viewers,
		PrizeValue:    prizeValue,
		PrizeSource:   prizeSource,
		EntryRate:     entryRate,
		GiveawayType:  giveawayType,
		StartedAt:     at,
		Now:           time.Now(),
	})

	// Only persist a prize value that was actually observed. Writing a prior
	// back to the table would make the priors feed on their own output: the
	// category median would converge to the fallback constant and stay there
	// no matter what sellers actually give away.
	storedPrize := 0.0
	if prizeObserved {
		storedPrize = prizeValue
	}
	rowID, err := s.store.RecordGiveawayStart(ctx, store.Giveaway{
		StreamID:       streamID,
		ProductID:      productID,
		SellerID:       st.User.ID,
		Category:       st.CategoryLabel(),
		StartedAt:      at,
		ViewersAtStart: viewers,
		PrizeText:      prizeText,
		PrizeValue:     storedPrize,
		EV:             res.EV,
	})
	if err != nil {
		s.log.Warn("record giveaway failed", "err", err)
	}

	alert := notify.Alert{
		Seller:        st.User.Username,
		Title:         st.Title,
		Category:      st.CategoryLabel(),
		URL:           st.URL(),
		Viewers:       viewers,
		PrizeValue:    res.PrizeValue,
		PrizeSource:   res.PrizeSource,
		PrizeText:     prizeText,
		GiveawayType:  giveawayType,
		EV:            res.EV,
		Entrants:      res.Entrants,
		EntrantsExact: res.EntrantsExact,
		Age:           res.Age,
	}

	ag := &activeGiveaway{
		RowID:     rowID,
		ProductID: productID,
		StreamID:  streamID,
		StartedAt: at,
		Viewers:   viewers,
		Alert:     alert,
	}
	s.mu.Lock()
	s.active[streamID] = ag
	s.mu.Unlock()

	s.promote(ctx, streamID)

	threshold := s.notifier.Threshold()
	switch {
	case res.EV < threshold:
		s.log.Debug("below threshold", "seller", st.User.Username, "ev", res.EV, "threshold", threshold)
		return
	case !model.Reachable(res.Age, s.cfg.MaxGiveawayAge):
		s.log.Info("giveaway not reachable in time", "seller", st.User.Username, "age", res.Age)
		return
	case !s.notifier.ShouldSend(time.Now()):
		s.log.Debug("suppressed by cooldown or mute", "seller", st.User.Username)
		return
	}

	msgID, err := s.notifier.Send(ctx, alert)
	if err != nil {
		s.log.Error("alert failed", "err", err)
		return
	}
	if _, err := s.store.MarkNotified(ctx, rowID, msgID, res.EV); err != nil {
		s.log.Warn("mark notified failed", "err", err)
	}

	s.mu.Lock()
	ag.MessageID = msgID
	ag.Notified = true
	s.mu.Unlock()

	s.log.Info("ALERT",
		"seller", st.User.Username, "ev", res.EV, "viewers", viewers,
		"entrants", res.Entrants, "prize", res.PrizeValue, "source", res.PrizeSource)
}

// estimatePrize prefers what the seller actually said over any prior. The
// final return reports whether the value was observed rather than inferred;
// only observed values are safe to write back as training data.
func (s *Scanner) estimatePrize(ctx context.Context, st whatnot.LiveStream, chatLines []string) (value float64, source, text string, observed bool) {
	lines := append([]string{st.Title}, chatLines...)
	if v, t, ok := model.ExtractPrizeValue(lines); ok {
		return v, "chat", t, true
	}
	v, src, err := s.priors.PrizeValue(ctx, st.User.ID, st.CategoryLabel())
	if err != nil {
		s.log.Debug("prize prior failed", "err", err)
	}
	return v, src, "", false
}

// promote attaches an authenticated listener to a stream with a live giveaway,
// which is the only way to see prize details and exact entrant counts. The
// listener pool is deliberately small: a large authenticated footprint is the
// main account risk in this design.
func (s *Scanner) promote(ctx context.Context, streamID string) {
	if s.auth == nil {
		return
	}
	s.mu.Lock()
	if s.promoted[streamID] || len(s.promoted) >= s.cfg.MaxAuthListeners {
		s.mu.Unlock()
		return
	}
	s.promoted[streamID] = true
	s.mu.Unlock()

	if err := s.auth.Join(ctx, streamID); err != nil {
		s.log.Warn("auth promote failed", "stream", streamID, "err", err)
		s.mu.Lock()
		delete(s.promoted, streamID)
		s.mu.Unlock()
	}
}

// onExactEntrants replaces the estimated denominator with the measured one and
// rewrites the alert in place.
func (s *Scanner) onExactEntrants(streamID string, count int) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	// Snapshot every field under the lock. Entry counts arrive several times a
	// second per stream, so reading the struct through the pointer afterwards
	// races with the write-back below.
	s.mu.Lock()
	ag := s.active[streamID]
	if ag == nil {
		s.mu.Unlock()
		return
	}
	rowID, viewers, startedAt := ag.RowID, ag.Viewers, ag.StartedAt
	alert := ag.Alert
	s.mu.Unlock()

	if err := s.store.UpdateGiveawayEntrants(ctx, rowID, count); err != nil {
		s.log.Warn("update entrants failed", "err", err)
	}

	res := model.Score(model.Input{
		ActiveViewers: viewers,
		PrizeValue:    alert.PrizeValue,
		PrizeSource:   alert.PrizeSource,
		GiveawayType:  alert.GiveawayType,
		ExactEntrants: &count,
		StartedAt:     startedAt,
		Now:           time.Now(),
	})

	alert.EV = res.EV
	alert.Entrants = res.Entrants
	alert.EntrantsExact = true
	alert.Age = res.Age

	s.mu.Lock()
	// The giveaway may have ended while scoring; do not resurrect it.
	current := s.active[streamID]
	if current == nil || current != ag {
		s.mu.Unlock()
		return
	}
	current.Alert = alert
	notified, msgID := current.Notified, current.MessageID
	s.mu.Unlock()

	if !notified {
		return
	}
	if err := s.notifier.Refine(ctx, msgID, alert); err != nil {
		s.log.Warn("refine failed", "err", err)
	}
}

func (s *Scanner) onGiveawayEnd(streamID, productID string, at time.Time) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	s.mu.Lock()
	ag := s.active[streamID]
	// Read the row id here: once unlocked, another goroutine may be writing
	// this struct.
	var rowID int64
	if ag != nil {
		rowID = ag.RowID
	}
	delete(s.active, streamID)
	delete(s.authDetails, streamID)
	wasPromoted := s.promoted[streamID]
	delete(s.promoted, streamID)
	s.mu.Unlock()

	if wasPromoted && s.auth != nil {
		s.auth.Leave(streamID)
	}
	if ag == nil {
		return
	}
	if err := s.store.RecordGiveawayEnd(ctx, rowID, at); err != nil {
		s.log.Warn("record giveaway end failed", "err", err)
	}
}

// ringBuffer keeps the last N chat lines for a stream.
type ringBuffer struct {
	items []string
	n     int
}

func newRingBuffer(n int) *ringBuffer { return &ringBuffer{n: n} }

func (r *ringBuffer) Add(s string) {
	r.items = append(r.items, s)
	if len(r.items) > r.n {
		r.items = r.items[len(r.items)-r.n:]
	}
}

func (r *ringBuffer) Items() []string {
	out := make([]string, len(r.items))
	copy(out, r.items)
	return out
}

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n] + "…"
}

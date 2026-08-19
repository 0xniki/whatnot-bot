// Command probe is a one-shot smoke test of the Whatnot transport layer.
//
// It paginates a category feed, joins the top-N chat channels, and reports
// every distinct socket event plus any activeGiveawayLiveProductId
// transitions. If it prints N/N joins and at least one livestream_update, the
// GraphQL and websocket layers are both working.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"sort"
	"sync"
	"syscall"
	"time"

	"github.com/0xniki/whatnot-bot/internal/config"
	"github.com/0xniki/whatnot-bot/internal/whatnot"
)

func main() {
	// Before flags: --token defaults to WHATNOT_SESSION_TOKEN from the env.
	if err := config.LoadEnvFile(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}

	var (
		category = flag.String("category", "football_cards", "category slug or numeric tag ID")
		limit    = flag.Int("limit", 30, "number of streams to watch")
		dur      = flag.Duration("duration", 60*time.Second, "how long to listen")
		record   = flag.String("record", "", "append observed frames to this JSONL file for replay tests")
		token    = flag.String("token", os.Getenv("WHATNOT_SESSION_TOKEN"), "pre-minted session token (expires in minutes; prefer WHATNOT_COOKIE)")
		cookie   = flag.String("cookie", os.Getenv("WHATNOT_COOKIE"), "signed-in whatnot.com Cookie header; mints socket sessions on demand")
		verbose  = flag.Bool("v", false, "log every event as it arrives")
	)
	flag.Parse()

	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelInfo}))

	if err := run(*category, *limit, *dur, *record, *token, *cookie, *verbose, logger); err != nil {
		logger.Error("probe failed", "err", err)
		os.Exit(1)
	}
}

type frame struct {
	At       time.Time       `json:"at"`
	StreamID string          `json:"stream_id"`
	Event    string          `json:"event"`
	Payload  json.RawMessage `json:"payload"`
}

func run(category string, limit int, dur time.Duration, recordPath, token, cookie string, verbose bool, logger *slog.Logger) error {
	cat, err := config.ParseCategory(category)
	if err != nil {
		return err
	}

	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	// ---- Discovery -------------------------------------------------------
	client := whatnot.NewClient()
	fmt.Printf("Feed: %s (tag %d)\n  %s\n\n", cat.Slug, cat.TagID, cat.FeedID())

	start := time.Now()
	streams, err := client.FeedAll(ctx, cat.FeedID(), limit)
	if err != nil {
		return fmt.Errorf("feed: %w", err)
	}
	fmt.Printf("Discovered %d live streams in %s\n\n", len(streams), time.Since(start).Round(time.Millisecond))

	fmt.Printf("%-8s %-7s %-20s %-9s %-8s %-6s %s\n", "VIEWERS", "WATCH", "SELLER", "FOLLOWERS", "SOLD", "RATING", "TITLE")
	for _, s := range streams {
		rating := "-"
		if s.User.SellerRating != nil {
			rating = fmt.Sprintf("%.1f", s.User.SellerRating.Overall)
		}
		fmt.Printf("%-8d %-7d %-20s %-9d %-8d %-6s %s\n",
			s.ActiveViewers, s.TotalWatchlistUsers, trunc(s.User.Username, 20),
			s.User.FollowerCount, s.User.SoldCount, rating, trunc(s.Title, 44))
	}
	fmt.Println()

	// ---- Recording -------------------------------------------------------
	var (
		recMu sync.Mutex
		recF  *os.File
	)
	if recordPath != "" {
		recF, err = os.OpenFile(recordPath, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
		if err != nil {
			return fmt.Errorf("open record file: %w", err)
		}
		defer recF.Close()
	}

	// ---- Listening -------------------------------------------------------
	var (
		mu          sync.Mutex
		eventCounts = map[string]int{}
		giveawayNow = map[string]string{} // streamID -> product ID
		transitions []string
		byID        = map[string]whatnot.LiveStream{}
	)
	for _, s := range streams {
		byID[s.ID] = s
	}

	// Anonymous events live on chat:, the giveaway lifecycle on auction:, so
	// an authenticated probe needs a second pool rather than more bindings.
	events := whatnot.AnonymousEvents

	pool := whatnot.NewPool(whatnot.PoolOptions{
		ClientVersion: config.DefaultClientVersion,
		Token:         token,
		MaxPerSocket:  50,
		Events:        events,
		Logger:        logger,
		Handler: func(streamID, event string, payload any) {
			mu.Lock()
			eventCounts[event]++
			mu.Unlock()

			raw, _ := json.Marshal(payload)

			if recF != nil {
				recMu.Lock()
				enc := json.NewEncoder(recF)
				_ = enc.Encode(frame{At: time.Now().UTC(), StreamID: streamID, Event: event, Payload: raw})
				recMu.Unlock()
			}

			if verbose {
				fmt.Printf("  [%s] %s %s\n", time.Now().Format("15:04:05"), event, trunc(string(raw), 120))
			}

			switch event {
			case whatnot.EventLivestreamUpdate:
				u, err := whatnot.DecodeLivestreamUpdate(payload)
				if err != nil {
					return
				}
				mu.Lock()
				prev := giveawayNow[streamID]
				cur := u.ActiveGiveawayLiveProductID
				seller := byID[streamID].User.Username
				viewers := byID[streamID].ActiveViewers
				switch {
				case prev == "" && cur != "":
					giveawayNow[streamID] = cur
					line := fmt.Sprintf("%s  GIVEAWAY STARTED  %-20s viewers~%-4d product=%s",
						time.Now().Format("15:04:05"), seller, viewers, cur)
					transitions = append(transitions, line)
					fmt.Println("  " + line)
				case prev != "" && cur == "":
					delete(giveawayNow, streamID)
					line := fmt.Sprintf("%s  giveaway ended    %-20s product=%s",
						time.Now().Format("15:04:05"), seller, prev)
					transitions = append(transitions, line)
					fmt.Println("  " + line)
				}
				mu.Unlock()

			case whatnot.EventGiveawayStarted, whatnot.EventGiveawayEntryCountUpdated:
				// Auth-gated: print the raw shape so the real field names can
				// be confirmed the first time a session token is supplied.
				fmt.Printf("  [AUTH EVENT] %s %s\n", event, trunc(string(raw), 400))
			}
		},
	})
	defer pool.Close()

	fmt.Printf("Joining %d chat channels...\n", len(streams))
	joined, failed := 0, 0
	for _, s := range streams {
		if err := pool.Join(ctx, s.ID); err != nil {
			failed++
			logger.Warn("join failed", "stream", s.ID, "err", err)
			continue
		}
		joined++
	}
	sockets, chans := pool.Stats()
	fmt.Printf("Joined %d/%d chat channels across %d socket(s), %d failed\n", joined, len(streams), sockets, failed)

	// The giveaway lifecycle is published on auction:<id>, which refuses guests.
	var auth *whatnot.AuthSession
	if cookie != "" {
		a, err := whatnot.NewAuthSession(cookie, os.Getenv("WHATNOT_STATE"), logger)
		if err != nil {
			return fmt.Errorf("cookie: %w", err)
		}
		auth = a
	}

	var authPool *whatnot.Pool
	if token != "" || auth != nil {
		authPool = whatnot.NewPool(whatnot.PoolOptions{
			ClientVersion: config.DefaultClientVersion,
			Service:       whatnot.ServiceLive,
			Auth:          auth,
			Token:         token,
			MaxPerSocket:  50,
			TopicPrefix:   whatnot.TopicAuction,
			Events:        whatnot.GiveawayEvents,
			Logger:        logger,
			Handler: func(streamID, event string, payload any) {
				mu.Lock()
				eventCounts[event]++
				mu.Unlock()
				raw, _ := json.Marshal(payload)
				fmt.Printf("  [AUTH EVENT] %-32s %s %s\n", event, trunc(byID[streamID].User.Username, 18), trunc(string(raw), 300))
			},
		})
		defer authPool.Close()
		aJoined := 0
		for _, s := range streams {
			if err := authPool.Join(ctx, s.ID); err == nil {
				aJoined++
			}
		}
		fmt.Printf("Joined %d/%d auction channels\n", aJoined, len(streams))
	}
	if auth != nil {
		if sess, err := auth.Mint(ctx, whatnot.ServiceLive); err != nil {
			fmt.Println("WARNING: could not mint a session from the cookie:", err)
		} else if !sess.Authenticated() {
			fmt.Println("WARNING: cookie mints only a GUEST session; auction joins will be refused.")
		} else {
			fmt.Printf("Cookie accepted: minted an authenticated session (token lives %s).\n",
				time.Until(sess.ExpiresAt).Round(time.Second))
		}
	}
	if token != "" {
		if exp, err := whatnot.TokenExpiry(token); err == nil && time.Until(exp) <= 0 {
			fmt.Printf("WARNING: session token expired %s ago; it will behave as anonymous.\n",
				time.Since(exp).Round(time.Second))
		} else if err == nil {
			fmt.Printf("Session token valid for another %s.\n", time.Until(exp).Round(time.Second))
		}
		fmt.Println("Session token supplied: listening for auth-gated giveaway_* events.")
		fmt.Println("If none appear below, the token was not accepted.")
	} else {
		fmt.Println("Anonymous: giveaway detection via activeGiveawayLiveProductId transitions only.")
	}
	fmt.Printf("Listening %s...\n\n", dur)
	_ = chans

	select {
	case <-time.After(dur):
	case <-ctx.Done():
		fmt.Println("\ninterrupted")
	}

	// ---- Report ----------------------------------------------------------
	mu.Lock()
	defer mu.Unlock()

	fmt.Println("\n=== Event summary ===")
	names := make([]string, 0, len(eventCounts))
	for n := range eventCounts {
		names = append(names, n)
	}
	sort.Slice(names, func(i, j int) bool { return eventCounts[names[i]] > eventCounts[names[j]] })
	for _, n := range names {
		fmt.Printf("  %-32s %d\n", n, eventCounts[n])
	}

	fmt.Printf("\n=== Giveaway transitions (%d) ===\n", len(transitions))
	for _, t := range transitions {
		fmt.Println("  " + t)
	}

	fmt.Printf("\n=== Giveaways active at exit (%d) ===\n", len(giveawayNow))
	for id, prod := range giveawayNow {
		fmt.Printf("  %-20s %s  %s\n", byID[id].User.Username, prod, byID[id].URL())
	}

	if authPool != nil {
		if authPool.AuthDenied() {
			fmt.Println("\nAuth: REJECTED — auction joins refused as unauthorized (token absent, expired, or invalid).")
		} else if authPool.AuthConfirmed() {
			fmt.Println("\nAuth: session token ACCEPTED (auth-gated events received).")
		} else {
			fmt.Println("\nAuth: NO auth-gated event received. Either no giveaway ran in this window,")
			fmt.Println("or the session token was rejected/expired. Re-run for longer to distinguish.")
		}
	}
	if eventCounts[whatnot.EventLivestreamUpdate] == 0 {
		fmt.Println("\nNOTE: no livestream_update received. Streams only emit it on state change,")
		fmt.Println("so a quiet window is possible — but check the socket layer if this repeats.")
	}
	if recordPath != "" {
		fmt.Printf("\nRecorded frames appended to %s\n", recordPath)
	}
	return nil
}

func trunc(s string, n int) string {
	r := []rune(s)
	if len(r) <= n {
		return s
	}
	if n <= 1 {
		return string(r[:n])
	}
	return string(r[:n-1]) + "…"
}

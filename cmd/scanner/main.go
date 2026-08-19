// Command scanner watches Whatnot livestreams and alerts on Telegram when a
// giveaway looks worth entering.
//
// Configuration is via environment variables (see internal/config). Start with
// --dry-run to tune the EV threshold against live traffic before wiring
// Telegram credentials.
package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/0xniki/whatnot-bot/internal/config"
	"github.com/0xniki/whatnot-bot/internal/notify"
	"github.com/0xniki/whatnot-bot/internal/scanner"
	"github.com/0xniki/whatnot-bot/internal/store"
	"github.com/0xniki/whatnot-bot/internal/whatnot"
)

func main() {
	// Before flags: flag defaults and config.Load both read the environment.
	if err := config.LoadEnvFile(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}

	var (
		dryRun    = flag.Bool("dry-run", false, "log alerts instead of sending them to Telegram")
		threshold = flag.Float64("threshold", 0, "minimum EV in dollars (overrides WHATNOT_EV_THRESHOLD)")
		verbose   = flag.Bool("v", false, "debug logging")
	)
	flag.Parse()

	level := slog.LevelInfo
	if *verbose {
		level = slog.LevelDebug
	}
	log := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: level}))

	if err := run(*dryRun, *threshold, log); err != nil {
		log.Error("fatal", "err", err)
		os.Exit(1)
	}
}

func run(dryRun bool, thresholdOverride float64, log *slog.Logger) error {
	cfg, err := config.Load()
	if err != nil {
		return err
	}
	cfg.DryRun = dryRun
	if thresholdOverride > 0 {
		cfg.EVThreshold = thresholdOverride
	}

	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	st, err := store.Open(cfg.DBPath)
	if err != nil {
		return fmt.Errorf("store: %w", err)
	}
	defer st.Close()

	n, err := notify.New(notify.Options{
		Token:     cfg.TelegramToken,
		ChatID:    cfg.TelegramChatID,
		DryRun:    cfg.DryRun,
		Cooldown:  cfg.AlertCooldown,
		Threshold: cfg.EVThreshold,
		Logger:    log,
	})
	if err != nil {
		return err
	}
	go n.Run(ctx)

	s := scanner.New(cfg, st, n, log)
	defer s.Close()

	cats := make([]string, 0, len(cfg.Categories))
	for _, c := range cfg.Categories {
		cats = append(cats, c.Slug)
	}
	log.Info("scanner starting",
		"categories", cats,
		"watch_pool", cfg.WatchPoolSize,
		"ev_threshold", cfg.EVThreshold,
		"max_giveaway_age", cfg.MaxGiveawayAge,
		"cookie", cfg.Cookie != "",
		"dry_run", cfg.DryRun,
	)
	if cfg.Cookie == "" && cfg.SessionToken == "" {
		log.Info("no credentials: prize details and exact entrant counts unavailable; EV uses estimates")
	} else if a := s.Auth(); a != nil {
		// Validate now rather than discovering at join time that the cookie
		// only mints guest sessions.
		sess, err := a.Mint(ctx, whatnot.ServiceLive)
		switch {
		case err != nil:
			log.Error("could not mint a socket session from WHATNOT_COOKIE", "err", err)
		case !sess.Authenticated():
			log.Error("WHATNOT_COOKIE mints only a GUEST session: re-copy it from a signed-in browser")
		default:
			log.Info("cookie accepted: minting authenticated socket sessions",
				"token_lifetime", time.Until(sess.ExpiresAt).Round(time.Second))
		}
	} else if exp, err := whatnot.TokenExpiry(cfg.SessionToken); err != nil {
		log.Warn("could not read session token expiry", "err", err)
	} else if left := time.Until(exp); left <= 0 {
		// These tokens live minutes, not days, so a pasted one is usually
		// already dead. An expired token still connects and still receives
		// anonymous events, so say so now rather than letting it look like a
		// quiet market.
		log.Error("session token EXPIRED; running effectively anonymous",
			"expired_at", exp.Format(time.RFC3339), "ago", (-left).Round(time.Second))
	} else {
		log.Info("session token valid", "expires_in", left.Round(time.Second))
	}

	if err := s.Run(ctx); err != nil && ctx.Err() == nil {
		return err
	}
	log.Info("shutting down")
	return nil
}

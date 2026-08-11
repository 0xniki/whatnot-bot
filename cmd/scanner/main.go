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

	"github.com/0xniki/whatnot-bot/internal/config"
	"github.com/0xniki/whatnot-bot/internal/notify"
	"github.com/0xniki/whatnot-bot/internal/scanner"
	"github.com/0xniki/whatnot-bot/internal/store"
)

func main() {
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
		"authenticated", cfg.SessionToken != "",
		"dry_run", cfg.DryRun,
	)
	if cfg.SessionToken == "" {
		log.Info("no session token: prize details and exact entrant counts unavailable; EV uses estimates")
	}

	if err := s.Run(ctx); err != nil && ctx.Err() == nil {
		return err
	}
	log.Info("shutting down")
	return nil
}

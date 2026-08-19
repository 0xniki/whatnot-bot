// Package config holds runtime configuration for the giveaway scanner.
package config

import (
	"encoding/base64"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/0xniki/whatnot-bot/internal/whatnot"
)

// DefaultClientVersion is re-exported from the transport package so the build
// stamp has a single definition.
const DefaultClientVersion = whatnot.DefaultClientVersion

type Config struct {
	// Categories to scan, as Whatnot livestream tag IDs.
	Categories []Category

	ClientVersion string

	// Cookie is a signed-in whatnot.com Cookie header. This is the durable
	// credential: socket tokens are minted from it per connect because they
	// expire in about five minutes.
	Cookie string

	// SessionToken is a pre-minted socket token. Superseded by Cookie and kept
	// for one-shot diagnostics; it expires within minutes of being issued.
	SessionToken string

	TelegramToken  string
	TelegramChatID int64

	DBPath string

	// StatePath persists rotated auth cookies between runs.
	StatePath string

	DiscoveryInterval time.Duration
	WatchPoolSize     int
	ChannelsPerSocket int
	MaxAuthListeners  int

	// EVThreshold is the minimum expected value, in dollars, for an alert.
	EVThreshold float64

	// MaxGiveawayAge suppresses alerts for giveaways that started too long ago
	// to realistically reach. Entry is mobile-app only and requires being
	// present at the draw, so a late alert is worse than no alert.
	MaxGiveawayAge time.Duration

	AlertCooldown time.Duration
	DryRun        bool
}

type Category struct {
	Slug  string
	TagID int
}

// FeedID returns the CATEGORY_FEED_V2 identifier used by the feed query.
func (c Category) FeedID() string {
	inner := fmt.Sprintf("LivestreamTagNode:%d", c.TagID)
	return "CATEGORY_FEED_V2:" + base64.StdEncoding.EncodeToString([]byte(inner))
}

// KnownCategories maps convenient slugs to Whatnot livestream tag IDs. These
// were read off live category feeds; anything missing can be passed by raw ID.
var KnownCategories = map[string]int{
	"sports_cards":     1072,
	"football_cards":   960,
	"baseball_cards":   908,
	"basketball_cards": 947,
	"soccer_cards":     953,
	"pokemon":          1,
}

// ParseCategory accepts either a known slug or a raw numeric tag ID.
func ParseCategory(s string) (Category, error) {
	s = strings.TrimSpace(s)
	if id, ok := KnownCategories[s]; ok {
		return Category{Slug: s, TagID: id}, nil
	}
	if id, err := strconv.Atoi(s); err == nil {
		return Category{Slug: s, TagID: id}, nil
	}
	return Category{}, fmt.Errorf("unknown category %q: pass a known slug or a numeric tag ID", s)
}

func Load() (*Config, error) {
	c := &Config{
		ClientVersion:     envStr("WHATNOT_CLIENT_VERSION", DefaultClientVersion),
		Cookie:            os.Getenv("WHATNOT_COOKIE"),
		SessionToken:      os.Getenv("WHATNOT_SESSION_TOKEN"),
		TelegramToken:     os.Getenv("TELEGRAM_BOT_TOKEN"),
		DBPath:            envStr("WHATNOT_DB", "whatnot.db"),
		StatePath:         envStr("WHATNOT_STATE", "whatnot-session.json"),
		DiscoveryInterval: envDur("WHATNOT_DISCOVERY_INTERVAL", 90*time.Second),
		WatchPoolSize:     envInt("WHATNOT_WATCH_POOL", 150),
		ChannelsPerSocket: envInt("WHATNOT_CHANNELS_PER_SOCKET", 50),
		MaxAuthListeners:  envInt("WHATNOT_MAX_AUTH_LISTENERS", 5),
		EVThreshold:       envFloat("WHATNOT_EV_THRESHOLD", 0.50),
		MaxGiveawayAge:    envDur("WHATNOT_MAX_GIVEAWAY_AGE", 90*time.Second),
		AlertCooldown:     envDur("WHATNOT_ALERT_COOLDOWN", 60*time.Second),
	}

	if v := os.Getenv("TELEGRAM_CHAT_ID"); v != "" {
		id, err := strconv.ParseInt(v, 10, 64)
		if err != nil {
			return nil, fmt.Errorf("TELEGRAM_CHAT_ID: %w", err)
		}
		c.TelegramChatID = id
	}

	raw := envStr("WHATNOT_CATEGORIES", "football_cards")
	for _, part := range strings.Split(raw, ",") {
		if part = strings.TrimSpace(part); part == "" {
			continue
		}
		cat, err := ParseCategory(part)
		if err != nil {
			return nil, err
		}
		c.Categories = append(c.Categories, cat)
	}
	if len(c.Categories) == 0 {
		return nil, fmt.Errorf("no categories configured")
	}
	return c, nil
}

func envStr(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

func envInt(k string, def int) int {
	if v, err := strconv.Atoi(os.Getenv(k)); err == nil {
		return v
	}
	return def
}

func envFloat(k string, def float64) float64 {
	if v, err := strconv.ParseFloat(os.Getenv(k), 64); err == nil {
		return v
	}
	return def
}

func envDur(k string, def time.Duration) time.Duration {
	if v, err := time.ParseDuration(os.Getenv(k)); err == nil {
		return v
	}
	return def
}

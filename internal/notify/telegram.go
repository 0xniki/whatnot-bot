// Package notify delivers giveaway alerts to Telegram.
//
// Alerts are time-critical: giveaway entry happens in the Whatnot mobile app
// and requires being present when the winner is drawn, so the message has to
// carry everything needed to decide in one glance and a tap-through link.
package notify

import (
	"context"
	"fmt"
	"html"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/go-telegram/bot"
	"github.com/go-telegram/bot/models"
)

// Alert is one scored giveaway opportunity.
type Alert struct {
	Seller        string
	Title         string
	Category      string
	URL           string
	Viewers       int
	PrizeValue    float64
	PrizeSource   string
	PrizeText     string
	GiveawayType  string
	EV            float64
	Entrants      float64
	EntrantsExact bool
	Age           time.Duration
}

type Options struct {
	Token     string
	ChatID    int64
	DryRun    bool
	Cooldown  time.Duration
	Threshold float64
	Logger    *slog.Logger
}

type Notifier struct {
	b      *bot.Bot
	chatID int64
	dryRun bool
	log    *slog.Logger

	mu         sync.Mutex
	cooldown   time.Duration
	lastSent   time.Time
	mutedUntil time.Time
	threshold  float64
}

func New(opts Options) (*Notifier, error) {
	if opts.Logger == nil {
		opts.Logger = slog.Default()
	}
	if opts.Cooldown <= 0 {
		opts.Cooldown = 60 * time.Second
	}
	n := &Notifier{
		chatID:    opts.ChatID,
		dryRun:    opts.DryRun,
		log:       opts.Logger,
		cooldown:  opts.Cooldown,
		threshold: opts.Threshold,
	}

	// Dry-run needs no credentials, which is what makes threshold tuning
	// against live traffic possible before wiring Telegram at all.
	if opts.DryRun {
		return n, nil
	}
	if opts.Token == "" || opts.ChatID == 0 {
		return nil, fmt.Errorf("telegram token and chat ID required (or use --dry-run)")
	}

	b, err := bot.New(opts.Token)
	if err != nil {
		return nil, fmt.Errorf("telegram: %w", err)
	}
	n.b = b
	n.registerCommands()
	return n, nil
}

// Run starts the Telegram update loop so /threshold and /mute work. It blocks
// until ctx is cancelled. No-op in dry-run.
func (n *Notifier) Run(ctx context.Context) {
	if n.b == nil {
		<-ctx.Done()
		return
	}
	n.b.Start(ctx)
}

func (n *Notifier) registerCommands() {
	n.b.RegisterHandler(bot.HandlerTypeMessageText, "/threshold", bot.MatchTypePrefix,
		n.guard(func(ctx context.Context, msg *models.Message) {
			fields := strings.Fields(msg.Text)
			if len(fields) < 2 {
				n.reply(ctx, msg.Chat.ID, fmt.Sprintf("EV threshold is $%.2f", n.Threshold()))
				return
			}
			var v float64
			if _, err := fmt.Sscanf(fields[1], "%f", &v); err != nil || v < 0 {
				n.reply(ctx, msg.Chat.ID, "usage: /threshold 0.75")
				return
			}
			n.mu.Lock()
			n.threshold = v
			n.mu.Unlock()
			n.reply(ctx, msg.Chat.ID, fmt.Sprintf("EV threshold set to $%.2f", v))
		}))

	n.b.RegisterHandler(bot.HandlerTypeMessageText, "/mute", bot.MatchTypePrefix,
		n.guard(func(ctx context.Context, msg *models.Message) {
			mins := 60
			if fields := strings.Fields(msg.Text); len(fields) > 1 {
				fmt.Sscanf(fields[1], "%d", &mins)
			}
			n.mu.Lock()
			n.mutedUntil = time.Now().Add(time.Duration(mins) * time.Minute)
			until := n.mutedUntil
			n.mu.Unlock()
			n.reply(ctx, msg.Chat.ID,
				fmt.Sprintf("Muted for %d min (until %s)", mins, until.Format("15:04")))
		}))

	n.b.RegisterHandler(bot.HandlerTypeMessageText, "/unmute", bot.MatchTypePrefix,
		n.guard(func(ctx context.Context, msg *models.Message) {
			n.mu.Lock()
			n.mutedUntil = time.Time{}
			n.mu.Unlock()
			n.reply(ctx, msg.Chat.ID, "Unmuted")
		}))
}

// guard restricts a command to the configured alert chat. The commands mutate
// global scanner state, so anyone who finds the bot could otherwise silence
// alerts. Rejected chats are logged with their ID, which doubles as the way to
// discover a new chat or group ID: message the running bot from it and read
// the log line.
func (n *Notifier) guard(h func(ctx context.Context, msg *models.Message)) bot.HandlerFunc {
	return func(ctx context.Context, b *bot.Bot, update *models.Update) {
		msg := update.Message
		if msg == nil {
			return
		}
		if msg.Chat.ID != n.chatID {
			// From is nil on channel posts.
			var from string
			if msg.From != nil {
				from = msg.From.Username
			}
			n.log.Warn("ignoring command from unauthorized chat",
				"chat_id", msg.Chat.ID,
				"chat_type", msg.Chat.Type,
				"from", from,
				"text", msg.Text)
			return
		}
		h(ctx, msg)
	}
}

func (n *Notifier) reply(ctx context.Context, chatID int64, text string) {
	if n.b == nil {
		return
	}
	if _, err := n.b.SendMessage(ctx, &bot.SendMessageParams{ChatID: chatID, Text: text}); err != nil {
		n.log.Warn("telegram reply failed", "err", err)
	}
}

func (n *Notifier) Threshold() float64 {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.threshold
}

// ShouldSend reports whether an alert clears the mute state and the global
// cooldown. Separate from Send so callers can skip expensive scoring work.
func (n *Notifier) ShouldSend(now time.Time) bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	if now.Before(n.mutedUntil) {
		return false
	}
	return n.lastSent.IsZero() || now.Sub(n.lastSent) >= n.cooldown
}

// Send delivers an alert and returns the Telegram message ID so it can later
// be edited in place with exact entrant numbers.
func (n *Notifier) Send(ctx context.Context, a Alert) (int, error) {
	n.mu.Lock()
	n.lastSent = time.Now()
	n.mu.Unlock()

	text := formatAlert(a)

	if n.b == nil {
		n.log.Info("DRY RUN alert", "seller", a.Seller, "ev", a.EV, "viewers", a.Viewers, "url", a.URL)
		fmt.Println("\n--- DRY RUN TELEGRAM ALERT ---")
		fmt.Println(stripHTML(text))
		fmt.Println("------------------------------")
		return 0, nil
	}

	msg, err := n.b.SendMessage(ctx, &bot.SendMessageParams{
		ChatID:    n.chatID,
		Text:      text,
		ParseMode: models.ParseModeHTML,
		// The link is the call to action; a preview card would push it
		// off-screen on a phone.
		LinkPreviewOptions: &models.LinkPreviewOptions{IsDisabled: ptr(true)},
	})
	if err != nil {
		return 0, err
	}
	return msg.ID, nil
}

// Refine rewrites a sent alert once better numbers arrive, typically the exact
// entrant count from the authenticated socket.
func (n *Notifier) Refine(ctx context.Context, msgID int, a Alert) error {
	if n.b == nil {
		fmt.Println("\n--- DRY RUN REFINEMENT ---")
		fmt.Println(stripHTML(formatAlert(a)))
		fmt.Println("--------------------------")
		return nil
	}
	if msgID == 0 {
		return nil
	}
	_, err := n.b.EditMessageText(ctx, &bot.EditMessageTextParams{
		ChatID:             n.chatID,
		MessageID:          msgID,
		Text:               formatAlert(a),
		ParseMode:          models.ParseModeHTML,
		LinkPreviewOptions: &models.LinkPreviewOptions{IsDisabled: ptr(true)},
	})
	return err
}

func formatAlert(a Alert) string {
	var b strings.Builder

	odds := a.Entrants
	if odds < 1 {
		odds = 1
	}

	fmt.Fprintf(&b, "🎁 <b>Giveaway — EV $%.2f</b>\n", a.EV)
	fmt.Fprintf(&b, "<b>%s</b>", html.EscapeString(a.Seller))
	if a.Category != "" {
		fmt.Fprintf(&b, " · %s", html.EscapeString(a.Category))
	}
	b.WriteString("\n")
	if a.Title != "" {
		fmt.Fprintf(&b, "<i>%s</i>\n", html.EscapeString(truncate(a.Title, 70)))
	}
	b.WriteString("\n")

	entrantLabel := "~%.0f entrants (est)"
	if a.EntrantsExact {
		entrantLabel = "%.0f entrants (exact)"
	}
	fmt.Fprintf(&b, "👥 %d viewers · "+entrantLabel+"\n", a.Viewers, a.Entrants)
	fmt.Fprintf(&b, "🎯 odds ≈ 1 in %.0f\n", odds)

	prizeLabel := fmt.Sprintf("$%.0f", a.PrizeValue)
	if a.PrizeSource != "" {
		prizeLabel += " (" + a.PrizeSource + ")"
	}
	fmt.Fprintf(&b, "💰 prize ≈ %s\n", html.EscapeString(prizeLabel))
	if a.PrizeText != "" {
		fmt.Fprintf(&b, "💬 <i>%s</i>\n", html.EscapeString(truncate(a.PrizeText, 80)))
	}
	if a.GiveawayType != "" {
		fmt.Fprintf(&b, "🏷 %s\n", html.EscapeString(a.GiveawayType))
	}
	fmt.Fprintf(&b, "⏱ started %ds ago\n\n", int(a.Age.Seconds()))

	fmt.Fprintf(&b, "<a href=\"%s\">Open in Whatnot app</a>\n", a.URL)
	b.WriteString("<i>Entry is app-only — you must stay until the winner is drawn.</i>")
	return b.String()
}

func stripHTML(s string) string {
	r := strings.NewReplacer("<b>", "", "</b>", "", "<i>", "", "</i>", "")
	out := r.Replace(s)
	// Collapse anchor tags to their href for console readability.
	for {
		i := strings.Index(out, "<a href=\"")
		if i < 0 {
			break
		}
		j := strings.Index(out[i:], "</a>")
		if j < 0 {
			break
		}
		seg := out[i : i+j+4]
		start := len("<a href=\"")
		end := strings.Index(seg, "\">")
		if end < 0 {
			break
		}
		out = strings.Replace(out, seg, seg[start:end], 1)
	}
	return html.UnescapeString(out)
}

func truncate(s string, n int) string {
	r := []rune(s)
	if len(r) <= n {
		return s
	}
	return string(r[:n-1]) + "…"
}

func ptr[T any](v T) *T { return &v }

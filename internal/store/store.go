// Package store persists observed streams, sellers and giveaways. The history
// is what turns the EV model from guesswork into calibrated priors: prize
// values, giveaway frequency per seller, and the entrant-to-viewer ratio all
// come from accumulated observations.
package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	_ "modernc.org/sqlite"
)

type Store struct {
	db *sql.DB
}

const schema = `
CREATE TABLE IF NOT EXISTS sellers (
  id              TEXT PRIMARY KEY,
  username        TEXT NOT NULL,
  follower_count  INTEGER NOT NULL DEFAULT 0,
  sold_count      INTEGER NOT NULL DEFAULT 0,
  rating          REAL,
  first_seen      INTEGER NOT NULL,
  last_seen       INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS streams (
  id              TEXT PRIMARY KEY,
  title           TEXT NOT NULL,
  seller_id       TEXT NOT NULL,
  category        TEXT,
  active_viewers  INTEGER NOT NULL DEFAULT 0,
  watchlist       INTEGER NOT NULL DEFAULT 0,
  started_at      INTEGER,
  last_seen       INTEGER NOT NULL,
  watched_seconds INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS idx_streams_seller ON streams(seller_id);

CREATE TABLE IF NOT EXISTS giveaways (
  id                INTEGER PRIMARY KEY AUTOINCREMENT,
  stream_id         TEXT NOT NULL,
  product_id        TEXT NOT NULL,
  seller_id         TEXT NOT NULL,
  category          TEXT,
  started_at        INTEGER NOT NULL,
  ended_at          INTEGER,
  viewers_at_start  INTEGER NOT NULL DEFAULT 0,
  entrants          INTEGER,
  giveaway_type     TEXT,
  prize_text        TEXT,
  prize_value       REAL,
  ev                REAL,
  UNIQUE(stream_id, product_id, started_at)
);
CREATE INDEX IF NOT EXISTS idx_giveaways_seller ON giveaways(seller_id);
CREATE INDEX IF NOT EXISTS idx_giveaways_started ON giveaways(started_at);

CREATE TABLE IF NOT EXISTS notifications (
  id              INTEGER PRIMARY KEY AUTOINCREMENT,
  giveaway_id     INTEGER NOT NULL,
  sent_at         INTEGER NOT NULL,
  telegram_msg_id INTEGER,
  ev              REAL,
  UNIQUE(giveaway_id)
);
`

func Open(path string) (*Store, error) {
	db, err := sql.Open("sqlite", path+"?_pragma=busy_timeout(5000)&_pragma=journal_mode(WAL)")
	if err != nil {
		return nil, err
	}
	// SQLite writes are serialized; a small pool avoids lock contention.
	db.SetMaxOpenConns(1)
	if _, err := db.Exec(schema); err != nil {
		db.Close()
		return nil, fmt.Errorf("migrate: %w", err)
	}
	return &Store{db: db}, nil
}

func (s *Store) Close() error { return s.db.Close() }

// Seller mirrors the seller columns needed for priors.
type Seller struct {
	ID            string
	Username      string
	FollowerCount int
	SoldCount     int
	Rating        float64
}

// StreamObservation is one discovery-loop sighting of a live stream.
type StreamObservation struct {
	ID            string
	Title         string
	SellerID      string
	Category      string
	ActiveViewers int
	Watchlist     int
	StartedAt     time.Time
}

func (s *Store) UpsertSeller(ctx context.Context, v Seller) error {
	now := time.Now().Unix()
	_, err := s.db.ExecContext(ctx, `
INSERT INTO sellers (id, username, follower_count, sold_count, rating, first_seen, last_seen)
VALUES (?, ?, ?, ?, ?, ?, ?)
ON CONFLICT(id) DO UPDATE SET
  username=excluded.username,
  follower_count=excluded.follower_count,
  sold_count=excluded.sold_count,
  rating=excluded.rating,
  last_seen=excluded.last_seen`,
		v.ID, v.Username, v.FollowerCount, v.SoldCount, nullFloat(v.Rating), now, now)
	return err
}

func (s *Store) UpsertStream(ctx context.Context, v StreamObservation) error {
	now := time.Now().Unix()
	var startedAt any
	if !v.StartedAt.IsZero() {
		startedAt = v.StartedAt.Unix()
	}
	_, err := s.db.ExecContext(ctx, `
INSERT INTO streams (id, title, seller_id, category, active_viewers, watchlist, started_at, last_seen)
VALUES (?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT(id) DO UPDATE SET
  title=excluded.title,
  active_viewers=excluded.active_viewers,
  watchlist=excluded.watchlist,
  category=excluded.category,
  last_seen=excluded.last_seen`,
		v.ID, v.Title, v.SellerID, v.Category, v.ActiveViewers, v.Watchlist, startedAt, now)
	return err
}

// Giveaway is one observed giveaway window.
type Giveaway struct {
	ID             int64
	StreamID       string
	ProductID      string
	SellerID       string
	Category       string
	StartedAt      time.Time
	EndedAt        *time.Time
	ViewersAtStart int
	Entrants       *int
	GiveawayType   string
	PrizeText      string
	PrizeValue     float64
	EV             float64
}

// RecordGiveawayStart inserts a giveaway and returns its row ID. Re-observing
// the same (stream, product, start) is a no-op that returns the existing ID,
// so a socket reconnect cannot create duplicates.
func (s *Store) RecordGiveawayStart(ctx context.Context, g Giveaway) (int64, error) {
	res, err := s.db.ExecContext(ctx, `
INSERT INTO giveaways (stream_id, product_id, seller_id, category, started_at, viewers_at_start, giveaway_type, prize_text, prize_value, ev)
VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT(stream_id, product_id, started_at) DO NOTHING`,
		g.StreamID, g.ProductID, g.SellerID, g.Category, g.StartedAt.Unix(),
		g.ViewersAtStart, g.GiveawayType, g.PrizeText, nullFloat(g.PrizeValue), nullFloat(g.EV))
	if err != nil {
		return 0, err
	}
	if n, _ := res.RowsAffected(); n > 0 {
		return res.LastInsertId()
	}
	var id int64
	err = s.db.QueryRowContext(ctx,
		`SELECT id FROM giveaways WHERE stream_id=? AND product_id=? AND started_at=?`,
		g.StreamID, g.ProductID, g.StartedAt.Unix()).Scan(&id)
	return id, err
}

func (s *Store) RecordGiveawayEnd(ctx context.Context, id int64, endedAt time.Time) error {
	_, err := s.db.ExecContext(ctx, `UPDATE giveaways SET ended_at=? WHERE id=?`, endedAt.Unix(), id)
	return err
}

// UpdateGiveawayEntrants records an exact entrant count observed on an
// authenticated socket. These rows are what calibrate pEntry.
func (s *Store) UpdateGiveawayEntrants(ctx context.Context, id int64, entrants int) error {
	_, err := s.db.ExecContext(ctx, `UPDATE giveaways SET entrants=? WHERE id=?`, entrants, id)
	return err
}

func (s *Store) UpdateGiveawayPrize(ctx context.Context, id int64, gType, prizeText string, value float64) error {
	_, err := s.db.ExecContext(ctx, `
UPDATE giveaways SET giveaway_type=COALESCE(NULLIF(?, ''), giveaway_type),
                     prize_text=COALESCE(NULLIF(?, ''), prize_text),
                     prize_value=COALESCE(?, prize_value)
WHERE id=?`, gType, prizeText, nullFloat(value), id)
	return err
}

// SellerStats summarises a seller's giveaway history for the prior.
type SellerStats struct {
	SellerID        string
	GiveawayCount   int
	MedianPrize     float64
	PrizeSamples    int
	MeanEntrantRate float64 // entrants / viewers_at_start
	RateSamples     int
	GiveawaysPerHr  float64
}

// SellerHistory computes per-seller aggregates used by the prior. Median is
// computed in Go rather than SQL to keep the query portable.
func (s *Store) SellerHistory(ctx context.Context, sellerID string) (*SellerStats, error) {
	st := &SellerStats{SellerID: sellerID}

	rows, err := s.db.QueryContext(ctx, `
SELECT prize_value, entrants, viewers_at_start, started_at, ended_at
FROM giveaways WHERE seller_id=? ORDER BY started_at`, sellerID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var (
		prizes    []float64
		rateSum   float64
		firstSeen int64
		lastSeen  int64
	)
	for rows.Next() {
		var (
			prize    sql.NullFloat64
			entrants sql.NullInt64
			viewers  int
			started  int64
			ended    sql.NullInt64
		)
		if err := rows.Scan(&prize, &entrants, &viewers, &started, &ended); err != nil {
			return nil, err
		}
		st.GiveawayCount++
		if firstSeen == 0 {
			firstSeen = started
		}
		lastSeen = started
		if prize.Valid && prize.Float64 > 0 {
			prizes = append(prizes, prize.Float64)
		}
		if entrants.Valid && viewers > 0 {
			rateSum += float64(entrants.Int64) / float64(viewers)
			st.RateSamples++
		}
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}

	st.PrizeSamples = len(prizes)
	st.MedianPrize = median(prizes)
	if st.RateSamples > 0 {
		st.MeanEntrantRate = rateSum / float64(st.RateSamples)
	}
	if span := lastSeen - firstSeen; span > 0 && st.GiveawayCount > 1 {
		st.GiveawaysPerHr = float64(st.GiveawayCount) / (float64(span) / 3600)
	}
	return st, nil
}

// CategoryMedianPrize is the shrinkage target for sellers with thin history.
func (s *Store) CategoryMedianPrize(ctx context.Context, category string) (float64, int, error) {
	rows, err := s.db.QueryContext(ctx,
		`SELECT prize_value FROM giveaways WHERE category=? AND prize_value IS NOT NULL AND prize_value > 0`, category)
	if err != nil {
		return 0, 0, err
	}
	defer rows.Close()

	var vals []float64
	for rows.Next() {
		var v float64
		if err := rows.Scan(&v); err != nil {
			return 0, 0, err
		}
		vals = append(vals, v)
	}
	return median(vals), len(vals), rows.Err()
}

// GlobalEntrantRate is the fallback pEntry across all observations.
func (s *Store) GlobalEntrantRate(ctx context.Context) (float64, int, error) {
	var (
		sum float64
		n   int
	)
	rows, err := s.db.QueryContext(ctx,
		`SELECT entrants, viewers_at_start FROM giveaways WHERE entrants IS NOT NULL AND viewers_at_start > 0`)
	if err != nil {
		return 0, 0, err
	}
	defer rows.Close()
	for rows.Next() {
		var e, v int
		if err := rows.Scan(&e, &v); err != nil {
			return 0, 0, err
		}
		sum += float64(e) / float64(v)
		n++
	}
	if n == 0 {
		return 0, 0, rows.Err()
	}
	return sum / float64(n), n, rows.Err()
}

// MarkNotified records that an alert went out, enforcing one alert per
// giveaway via the UNIQUE constraint. Returns false if already notified.
func (s *Store) MarkNotified(ctx context.Context, giveawayID int64, msgID int, ev float64) (bool, error) {
	res, err := s.db.ExecContext(ctx, `
INSERT INTO notifications (giveaway_id, sent_at, telegram_msg_id, ev)
VALUES (?, ?, ?, ?)
ON CONFLICT(giveaway_id) DO NOTHING`,
		giveawayID, time.Now().Unix(), msgID, ev)
	if err != nil {
		return false, err
	}
	n, err := res.RowsAffected()
	return n > 0, err
}

func (s *Store) NotificationMessageID(ctx context.Context, giveawayID int64) (int, error) {
	var id sql.NullInt64
	err := s.db.QueryRowContext(ctx,
		`SELECT telegram_msg_id FROM notifications WHERE giveaway_id=?`, giveawayID).Scan(&id)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, nil
	}
	return int(id.Int64), err
}

func (s *Store) SetNotificationMessageID(ctx context.Context, giveawayID int64, msgID int) error {
	_, err := s.db.ExecContext(ctx,
		`UPDATE notifications SET telegram_msg_id=? WHERE giveaway_id=?`, msgID, giveawayID)
	return err
}

func median(v []float64) float64 {
	if len(v) == 0 {
		return 0
	}
	s := append([]float64(nil), v...)
	// Insertion sort: sample counts here are small (per seller/category).
	for i := 1; i < len(s); i++ {
		for j := i; j > 0 && s[j] < s[j-1]; j-- {
			s[j], s[j-1] = s[j-1], s[j]
		}
	}
	n := len(s)
	if n%2 == 1 {
		return s[n/2]
	}
	return (s[n/2-1] + s[n/2]) / 2
}

func nullFloat(v float64) any {
	if v == 0 {
		return nil
	}
	return v
}

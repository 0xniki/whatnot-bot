# whatnot-bot

A giveaway scanner for [Whatnot](https://www.whatnot.com). It watches live streams, detects the moment a
giveaway opens, ranks the opportunity by expected value, and sends a Telegram alert while there is still
time to enter.

```
EV ≈ estimated prize value / estimated eligible entrants
```

The edge is not the prize — it is the denominator. A $40 card in front of 20 viewers is worth roughly
40× a $40 card in front of 800.

## Read this first

**Entry is mobile-app only.** From Whatnot's help center:

> You can only enter giveaways in the Whatnot app. The option to enter won't appear while you're watching
> shows on whatnot.com.

This bot cannot enter for you, and does not try. It is an alerting tool: it must reach your phone fast
enough for you to open the app, join the show, and tap **Enter** before the winner is drawn. To be
eligible you also need a shipping address and a payment method saved, and you must stay in the show until
the draw — leaving removes you, returning re-enters you.

**Whatnot's Terms of Service prohibit this kind of automation.** ToS v2.0 (effective March 4, 2026)
forbids: *"Make any automated use of the App, or take any action that we deem to impose or to potentially
impose an unreasonable or disproportionately large load on the App"*; *"Use any software, technology, or
device to scrape, spider, or crawl the App or harvest or manipulate data"*; and *"Bypass any measures we
take to restrict access to the App."* Running this risks action against your account — the same account
you would enter giveaways with. That risk concentrates on the optional authenticated listener. Decide
accordingly.

## How it works

Whatnot exposes no giveaway data over its public GraphQL API. The signal lives on a Phoenix Channels
websocket, in a field the web client uses to render the giveaway panel.

| Layer | Endpoint | Auth | What it gives |
|---|---|---|---|
| Discovery | `POST /services/graphql/` | none | live streams, `activeViewers`, seller stats |
| Detection | `wss://…/services/live/socket`, topic `chat:<uuid>` | none | `livestream_update.activeGiveawayLiveProductId` |
| Refinement | same socket with `token=<session>` | session | `giveaway_started`, `giveaway_entry_count_updated` |

**Detection** is an edge, not a level: `activeGiveawayLiveProductId` is empty normally and holds a product
UUID for exactly the duration of a giveaway. Empty → non-empty is the trigger.

**Discovery** walks category feeds: `feed(id:)` → `objects(first:, after:)` → `edges.node` (as
`FeedEntity`) → `.object`. Feed IDs are `CATEGORY_FEED_V2:` + base64(`LivestreamTagNode:<tagID>`).

**Scaling**: one websocket multiplexes many channels — 40 verified clean on a single socket. The pool
opens another socket every `CHANNELS_PER_SOCKET` joins.

Introspection is disabled server-side, so these queries were mapped by probing. `go test -tags contract`
is the canary for schema drift.

## Quick start

```bash
go build ./...
```

Smoke-test the transport against the live site — no credentials, no database:

```bash
go run ./cmd/probe -category sports_cards -limit 30 -duration 60s
```

You should see `Joined 30/30 channels across 1 socket(s)` and, within a minute, a few
`GIVEAWAY STARTED` lines. Giveaways are frequent: a recent 70-second run over 30 sports-card streams
caught 9 transitions.

Then tune the threshold against real traffic without sending anything:

```bash
go run ./cmd/scanner --dry-run --threshold 0.25
```

When the alerts look right, wire Telegram:

```bash
export TELEGRAM_BOT_TOKEN=...
export TELEGRAM_CHAT_ID=...
go run ./cmd/scanner
```

## Configuration

All via environment variables. On startup both commands load `.env` from the working
directory if it is present; copy `.env.example` to `.env` and fill it in. Real
environment variables win over the file, so `WHATNOT_EV_THRESHOLD=2 go run ./cmd/scanner`
still overrides it, and `ENV_FILE=/path/to/other.env` points at a different file.

| Variable | Default | Meaning |
|---|---|---|
| `WHATNOT_CATEGORIES` | `football_cards` | comma-separated slugs or numeric tag IDs |
| `WHATNOT_WATCH_POOL` | `150` | streams held open on the socket pool |
| `WHATNOT_CHANNELS_PER_SOCKET` | `50` | channels before opening another socket |
| `WHATNOT_DISCOVERY_INTERVAL` | `90s` | feed refresh cadence |
| `WHATNOT_EV_THRESHOLD` | `0.50` | minimum EV in dollars to alert |
| `WHATNOT_MAX_GIVEAWAY_AGE` | `90s` | suppress alerts you can't reach in time |
| `WHATNOT_ALERT_COOLDOWN` | `60s` | global gap between alerts |
| `WHATNOT_COOKIE` | — | signed-in Cookie header; enables giveaway events (see below) |
| `WHATNOT_SESSION_TOKEN` | — | pre-minted token, diagnostics only; expires in ~5 min |
| `WHATNOT_MAX_AUTH_LISTENERS` | `5` | cap on authenticated channels |
| `WHATNOT_DB` | `whatnot.db` | SQLite path |
| `WHATNOT_STATE` | `whatnot-session.json` | persisted auth cookies (rotated refresh token) |
| `TELEGRAM_BOT_TOKEN` / `TELEGRAM_CHAT_ID` | — | required unless `--dry-run` |

Telegram commands: `/threshold 0.75`, `/mute 30`, `/unmute`. They are accepted only from
`TELEGRAM_CHAT_ID`; commands from any other chat are ignored and logged with their chat ID,
which is also the easiest way to discover a new group's ID.

### Authentication

Two Phoenix **services**, both keyed by livestream ID, with three topics between them:

| Service | Socket | Topic | Carries | Auth |
|---|---|---|---|---|
| live | `/services/live/socket` | `chat:<id>` | chat, `livestream_update` | anonymous |
| live | `/services/live/socket` | `auction:<id>` | the whole `giveaway_*` lifecycle | **required** |
| auction | `/services/auction/socket` | `commerce:<id>` | bidding (`auction_started`/`_ended`) | required |

The giveaway events are on the **live** service's `auction:` topic. The separate auction service
carries bidding, not giveaways — joining `auction:<id>` there returns 403 FORBIDDEN.

Authenticating a channel takes four things, and missing any one fails silently or with a bare 403:

1. cookies on the websocket **upgrade** (not just on HTTP calls),
2. a `sessionExtensionToken` minted per dial from `GET /services/<service>/socket/v3/session`,
3. the `_csrf_token` returned alongside it,
4. an `extend_session_v3` push on the channel **after** `phx_join` — the channel joins
   unauthenticated and is upgraded by presenting the token.

#### Credentials

Whatnot nests three lifetimes:

| Credential | Lifetime | Where it comes from |
|---|---|---|
| `__Secure-refresh-token` | 365 days, **rotated on every use** | the browser cookie you paste |
| `__Secure-access-token` | 5 min | `POST /services/api/v2/refresh` |
| `sessionExtensionToken` | 5 min | `GET /services/<service>/socket/v3/session` |

Set `WHATNOT_COOKIE` to the full Cookie header from a signed-in whatnot.com request
(DevTools -> Network -> any request -> Request Headers -> Cookie). The scanner renews the access
token 60s before expiry and mints socket tokens per dial, so the short lifetimes are invisible.

Because refreshing **rotates** the refresh token, the pasted cookie is single-use. Rotated cookies
are persisted to `WHATNOT_STATE` (default `whatnot-session.json`, mode 0600, gitignored) and
preferred on the next start. The consequence is that this process and your browser cannot share a
login: whoever refreshes last holds the only live token. Use a separate Whatnot account for the
bot, or expect to be signed out in the browser.

The refresh call needs `Authorization: Cookie`, `Content-Type: application/json`, and a `{}` body;
without them it answers 401 even with a valid token.

`WHATNOT_SESSION_TOKEN` still accepts a pre-minted socket token for one-shot diagnostics.

### Patched phx

`go.mod` carries `replace github.com/nshafer/phx => ./third_party/phx`. Upstream v0.2.5 is the
latest release and has three concurrency bugs this workload hits within minutes, plus no way to
re-authenticate a reconnect:

- `closeConn` checked `connIsSet()` and then dereferenced `w.conn` unlocked. A server-initiated
  close nils it in between, and the nil dereference panics the whole process — it runs in the
  library's own goroutine, so it cannot be recovered from.
- The socket's callback and channel maps were written by the caller while the connection
  goroutine iterated them.
- `Push.Send` assigned `bindingRef` outside the mutex its own reply callback holds.

The added `Socket.EndPointFunc` supplies a fresh URL and headers per dial. Without it, reconnects
replay the original URL, whose credentials died minutes earlier, and the scanner silently drops to
anonymous — visible only as giveaway events stopping.

All patches are marked `PATCH:` in `third_party/phx/`.

## Deploying

```bash
./deploy/deploy.sh ec2-user@your-host
```

Cross-compiles a static binary for the host's architecture (CGO is off — the SQLite driver is
pure Go), ships it with the probe, installs a systemd unit, and restarts the service. Nothing
needs to be installed on the server beyond systemd; Go is only needed locally.

State lives in `/var/lib/whatnot-bot`: `.env`, the SQLite database, and `whatnot-session.json`.
That last file holds the only live refresh token, so it is what to back up.

`.env` is uploaded on the first deploy, and thereafter only with `--env`. Session state is
uploaded only when the host has none, because refreshing rotates the refresh token and
overwriting a live remote copy with a stale local one signs the bot out; `--force-state` does it
anyway. For the same reason, **only one instance may run at a time** — deploying and then
starting the scanner locally will log the server out, and vice versa.

```bash
ssh HOST sudo journalctl -u whatnot-bot -f          # follow the log
ssh HOST sudo systemctl status whatnot-bot          # health
ssh HOST sudo -u whatnot whatnot-probe --duration 60s   # diagnose auth on the host
```

When the cookie eventually dies (signing out in the browser, a password change), re-copy it and
redeploy with `--env --force-state`.

## Estimating the two unknowns

Neither term in the EV formula is directly observable anonymously.

**Prize value.** `activeGiveawayLiveProductId` is opaque and has no public resolver. The bot first tries
to read a dollar figure out of the stream title and a rolling 40-message chat buffer, requiring giveaway
context (`giving away`, `free`, `prize`) and rejecting auction chatter (`$1 start`, `bid`). Failing that
it falls back to a per-seller median shrunk toward the category median. Only *observed* values are
written back to the database — persisting a prior would make the priors feed on their own output and pin
the category median to the fallback constant forever.

**Entrants.** `entrants = activeViewers × entryRate × typeMultiplier`, with `entryRate` starting at 0.6
and recalibrating from every exact count an authenticated listener sees. Type multipliers: standard 1.0,
follower-only 0.75, buyer-appreciation 0.15.

Buyer Appreciation Giveaways are the structural edge — the entrant pool is limited to people who
purchased during the show, and in the US/CA there is a free alternative method of entry via web form. The
type is only visible after promotion to an authenticated listener.

## Layout

```
cmd/probe            transport smoke test + frame recorder
cmd/scanner          the bot
internal/whatnot     GraphQL client, Phoenix socket pool, event types
internal/scanner     discovery loop, giveaway edge detection, promotion
internal/model       EV scoring, prize extraction, priors
internal/store       SQLite history
internal/notify      Telegram alerts with in-place refinement
```

## Testing

```bash
go test ./...                              # unit tests, no network
go test -tags contract ./internal/whatnot  # live schema-drift canary
go run ./cmd/probe --record frames.jsonl   # capture real frames
```

## Known limitations

- Prize value is inferred, never authoritative. It is the weakest term in the model.
- Exact entrant counts require a session token; anonymously you only get `activeViewers` as a proxy.
- `presence_diff` is not a usable viewer roster — it goes quiet on large streams. Poll `activeViewers`.
- Giveaway type is unknown until promotion, so provisional EV can be well off on BAGs.
- The schema was mapped by probing and will drift. Run the contract test.
- Cloudflare fronts everything; sustained polling risks IP-level challenges.
- Even scored perfectly, EV per giveaway is small — typically well under a dollar. The value is in
  alerting selectively on genuine outliers, not in volume.

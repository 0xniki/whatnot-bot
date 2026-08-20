#!/usr/bin/env bash
#
# Deploy the Whatnot giveaway scanner to a Linux host over SSH.
#
#   ./deploy/deploy.sh ec2-user@1.2.3.4
#   ./deploy/deploy.sh aws-main-server      # a ~/.ssh/config Host alias works too
#
# Cross-compiles a static binary for the host's architecture, ships it plus the
# probe, installs a systemd unit, and restarts the service. Run it from the
# repository root; it needs Go locally and sudo on the remote host, and nothing
# else installed on the server.
#
# Credentials: .env is uploaded on first deploy and whenever --env is passed.
# The rotated session state (whatnot-session.json) is uploaded ONLY if the
# remote has none, because refreshing rotates the refresh token — overwriting a
# live remote state with a stale local copy logs the bot out. See --force-state.
#
# IMPORTANT: run exactly one instance. The refresh token rotates on every use,
# so a local scanner and the deployed one will invalidate each other.

set -euo pipefail

SERVICE=whatnot-bot
REMOTE_USER=whatnot          # service account created on the host
REMOTE_DIR=/var/lib/whatnot-bot
BIN_DIR=/usr/local/bin
BIN_NAME=whatnot-scanner
PROBE_NAME=whatnot-probe

TARGET=${DEPLOY_HOST:-}
SSH_KEY=${SSH_KEY:-}
UPLOAD_ENV=auto
UPLOAD_STATE=ifmissing
FOLLOW=0

die() { printf '\033[31merror:\033[0m %s\n' "$*" >&2; exit 1; }
log() { printf '\033[36m==>\033[0m %s\n' "$*"; }
warn() { printf '\033[33mwarning:\033[0m %s\n' "$*" >&2; }

usage() {
  cat <<'USAGE'
Usage: deploy/deploy.sh [user@host] [options]

Options:
  --env               Upload .env even if the remote already has one
  --no-env            Never upload .env
  --force-state       Overwrite the remote session state with the local copy
                      (destructive: the remote copy holds the live refresh
                      token once the bot has been running)
  --no-state          Never upload session state
  --follow            Tail the service log after deploying
  -i, --identity KEY  SSH private key (otherwise ~/.ssh/config decides)
  -h, --help          This message

Environment:
  DEPLOY_HOST  default target, so the argument can be omitted
  SSH_KEY      default identity file
USAGE
}

while [ $# -gt 0 ]; do
  case "$1" in
    --env)          UPLOAD_ENV=always ;;
    --no-env)       UPLOAD_ENV=never ;;
    --force-state)  UPLOAD_STATE=always ;;
    --no-state)     UPLOAD_STATE=never ;;
    --follow)       FOLLOW=1 ;;
    -i|--identity)  shift; SSH_KEY=${1:-} ;;
    -h|--help)      usage; exit 0 ;;
    -*)             die "unknown option: $1 (--help for usage)" ;;
    *)              TARGET=$1 ;;
  esac
  shift
done

[ -n "$TARGET" ] || { usage; die "no target host given"; }
[ -f go.mod ] || die "run this from the repository root"
command -v go >/dev/null || die "go is required locally to build the binary"

# Note on style below: under `set -e`, a bare `[ cond ] && action` aborts the
# script whenever cond is false, because the and-list itself returns non-zero.
# Every conditional here is therefore a full if-block.
# One multiplexed connection for the whole deploy. A deploy makes roughly a
# dozen ssh/scp calls, and a passphrase-protected key that is not in an agent
# would otherwise prompt for every one of them. BatchMode is deliberately not
# set, so that single prompt can happen.
CONTROL_PATH="${TMPDIR:-/tmp}/whatnot-deploy-$$.sock"
SSH_ARGS=(-o ConnectTimeout=10
          -o ControlMaster=auto
          -o "ControlPath=$CONTROL_PATH"
          -o ControlPersist=120)
if [ -n "$SSH_KEY" ]; then
  SSH_ARGS+=(-i "$SSH_KEY")
fi
remote() { ssh "${SSH_ARGS[@]}" "$TARGET" "$@"; }
remote_sudo() { ssh "${SSH_ARGS[@]}" "$TARGET" sudo -n bash -s; }
upload() { scp -q "${SSH_ARGS[@]}" "$1" "$TARGET:$2"; }

close_control() {
  ssh -o "ControlPath=$CONTROL_PATH" -O exit "$TARGET" 2>/dev/null || true
}

# ---------------------------------------------------------------- preflight --
log "connecting to $TARGET (you may be asked for your key passphrase once)"
if ! remote true; then
  die "cannot ssh to $TARGET — check the host is up and the key is accepted"
fi
trap 'close_control; rm -rf "${STAGE:-}"' EXIT

if ! remote 'sudo -n true' 2>/dev/null; then
  die "passwordless sudo is required on $TARGET (Ubuntu cloud images ship with it;
     if this host does not, add a NOPASSWD line for your user in /etc/sudoers.d)"
fi
remote 'command -v systemctl >/dev/null' || die "$TARGET has no systemd"

case "$(remote uname -m)" in
  x86_64)  GOARCH=amd64 ;;
  aarch64) GOARCH=arm64 ;;
  *)       die "unsupported remote architecture: $(remote uname -m)" ;;
esac
log "remote architecture: $GOARCH"

# The session state holds the live refresh token, so decide before touching it.
REMOTE_HAS_STATE=0
if remote "test -s $REMOTE_DIR/whatnot-session.json" 2>/dev/null; then
  REMOTE_HAS_STATE=1
fi
REMOTE_HAS_ENV=0
if remote "test -s $REMOTE_DIR/.env" 2>/dev/null; then
  REMOTE_HAS_ENV=1
fi

send_env=0
case "$UPLOAD_ENV" in
  always) send_env=1 ;;
  auto)   if [ "$REMOTE_HAS_ENV" -eq 0 ]; then send_env=1; fi ;;
esac
if [ "$send_env" -eq 1 ] && [ ! -f .env ]; then
  die "no local .env to upload (use --no-env if the remote is already configured)"
fi

send_state=0
case "$UPLOAD_STATE" in
  always)
    send_state=1
    if [ ! -s whatnot-session.json ]; then
      die "--force-state given but there is no local whatnot-session.json"
    fi
    ;;
  ifmissing)
    if [ "$REMOTE_HAS_STATE" -eq 0 ] && [ -s whatnot-session.json ]; then
      send_state=1
    fi
    ;;
esac
if [ "$UPLOAD_STATE" = always ] && [ "$REMOTE_HAS_STATE" -eq 1 ]; then
  warn "overwriting the remote session state; if the deployed bot has refreshed"
  warn "since your local copy was written, this will log it out"
fi

# -------------------------------------------------------------------- build --
STAGE=$(mktemp -d)

log "building linux/$GOARCH (static, no cgo)"
CGO_ENABLED=0 GOOS=linux GOARCH="$GOARCH" \
  go build -trimpath -ldflags="-s -w" -o "$STAGE/$BIN_NAME" ./cmd/scanner
CGO_ENABLED=0 GOOS=linux GOARCH="$GOARCH" \
  go build -trimpath -ldflags="-s -w" -o "$STAGE/$PROBE_NAME" ./cmd/probe

sed -e "s|__USER__|$REMOTE_USER|g" \
    -e "s|__DIR__|$REMOTE_DIR|g" \
    -e "s|__BIN__|$BIN_DIR/$BIN_NAME|g" \
    deploy/whatnot-bot.service > "$STAGE/$SERVICE.service"

# ------------------------------------------------------------------- upload --
STAGING=$(remote 'mktemp -d')
log "uploading to $TARGET:$STAGING"
upload "$STAGE/$BIN_NAME" "$STAGING/"
upload "$STAGE/$PROBE_NAME" "$STAGING/"
upload "$STAGE/$SERVICE.service" "$STAGING/"
if [ "$send_env" -eq 1 ]; then
  log "uploading .env"
  upload .env "$STAGING/env"
fi
if [ "$send_state" -eq 1 ]; then
  log "uploading session state (holds the live refresh token)"
  upload whatnot-session.json "$STAGING/state"
fi

# ------------------------------------------------------------------ install --
log "installing on the host"
remote_sudo <<REMOTE_SCRIPT
set -euo pipefail

# Service account: no login shell, no home directory of its own.
id -u "$REMOTE_USER" >/dev/null 2>&1 || \
  useradd --system --home-dir "$REMOTE_DIR" --shell /usr/sbin/nologin "$REMOTE_USER" 2>/dev/null || \
  useradd --system --home-dir "$REMOTE_DIR" --shell /sbin/nologin "$REMOTE_USER"

install -d -o "$REMOTE_USER" -g "$REMOTE_USER" -m 0750 "$REMOTE_DIR"

install -o root -g root -m 0755 "$STAGING/$BIN_NAME" "$BIN_DIR/$BIN_NAME"
install -o root -g root -m 0755 "$STAGING/$PROBE_NAME" "$BIN_DIR/$PROBE_NAME"

if [ -f "$STAGING/env" ]; then
  install -o "$REMOTE_USER" -g "$REMOTE_USER" -m 0600 "$STAGING/env" "$REMOTE_DIR/.env"
fi
if [ -f "$STAGING/state" ]; then
  install -o "$REMOTE_USER" -g "$REMOTE_USER" -m 0600 "$STAGING/state" "$REMOTE_DIR/whatnot-session.json"
fi
test -s "$REMOTE_DIR/.env" || { echo "no $REMOTE_DIR/.env on the host; deploy with --env" >&2; exit 1; }

install -o root -g root -m 0644 "$STAGING/$SERVICE.service" "/etc/systemd/system/$SERVICE.service"
rm -rf "$STAGING"

systemctl daemon-reload
systemctl enable "$SERVICE" >/dev/null
systemctl restart "$SERVICE"
REMOTE_SCRIPT

# ------------------------------------------------------------------- verify --
log "waiting for the service to settle"
sleep 5

if ! remote "systemctl is-active --quiet $SERVICE"; then
  warn "$SERVICE is not running; last 40 log lines:"
  remote "sudo -n journalctl -u $SERVICE -n 40 --no-pager" || true
  die "deploy finished but the service is down"
fi

log "service is running. Recent log:"
remote "sudo -n journalctl -u $SERVICE -n 25 --no-pager --output=cat" || true

# The credential state is the thing that silently degrades, so check it
# explicitly rather than trusting that the process is merely alive.
if remote "sudo -n journalctl -u $SERVICE -n 200 --no-pager | grep -qiE 'GUEST session|token rejected|unauthorized'"; then
  warn "the log mentions a credential problem: the bot is probably running"
  warn "anonymously. Re-copy WHATNOT_COOKIE from a signed-in browser and"
  warn "redeploy with --env --force-state."
fi

cat <<EOF

Deployed. Useful commands:

  ssh $TARGET sudo systemctl status $SERVICE
  ssh $TARGET sudo journalctl -u $SERVICE -f
  ssh $TARGET sudo -u $REMOTE_USER $BIN_DIR/$PROBE_NAME --duration 60s

Reminder: only one instance may run. This host now holds the live refresh
token, so do not start the scanner locally again — it would log this one out.
EOF

if [ "$FOLLOW" -eq 1 ]; then
  remote "sudo -n journalctl -u $SERVICE -f"
fi

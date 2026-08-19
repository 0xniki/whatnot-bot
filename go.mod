module github.com/0xniki/whatnot-bot

go 1.26.3

require (
	github.com/go-telegram/bot v1.23.0
	github.com/nshafer/phx v0.2.5
	modernc.org/sqlite v1.56.0
)

require (
	github.com/dustin/go-humanize v1.0.1 // indirect
	github.com/google/uuid v1.6.0 // indirect
	github.com/gorilla/websocket v1.5.0 // indirect
	github.com/mattn/go-isatty v0.0.24 // indirect
	github.com/ncruces/go-strftime v1.0.0 // indirect
	github.com/remyoudompheng/bigfft v0.0.0-20230129092748-24d4a6f8daec // indirect
	golang.org/x/sys v0.47.0 // indirect
	modernc.org/libc v1.74.4 // indirect
	modernc.org/mathutil v1.7.1 // indirect
	modernc.org/memory v1.11.0 // indirect
)

// Patched: fixes a nil-pointer race in closeConn that panicked the process on
// server-initiated closes, and adds Socket.EndPointFunc so reconnects mint
// fresh short-lived credentials instead of replaying an expired URL.
replace github.com/nshafer/phx => ./third_party/phx

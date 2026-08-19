package whatnot

import (
	"encoding/base64"
	"fmt"
	"strings"
	"time"
)

// TokenExpiry reports when a sessionExtensionToken stops being accepted.
//
// The token is a Phoenix.Token: three base64url segments (header, payload,
// signature) whose payload is an Erlang term encoding
// {%{"exp" => unix_seconds, ...}, signed_at_ms, max_age_seconds}. These are
// deliberately short-lived — a few minutes — so a token copied out of the
// browser is stale almost immediately, which is worth reporting up front
// rather than as a silent absence of giveaway events.
func TokenExpiry(token string) (time.Time, error) {
	term, err := tokenTuple(token)
	if err != nil {
		return time.Time{}, err
	}

	tuple, ok := term.([]any)
	if !ok || len(tuple) < 3 {
		return time.Time{}, fmt.Errorf("unexpected payload shape %T", term)
	}
	if m, ok := tuple[0].(map[string]any); ok {
		if exp, ok := toInt(m["exp"]); ok {
			return time.Unix(exp, 0), nil
		}
	}
	// Fall back to signed_at + max_age when there is no explicit exp.
	signedMS, ok1 := toInt(tuple[1])
	maxAge, ok2 := toInt(tuple[2])
	if !ok1 || !ok2 {
		return time.Time{}, fmt.Errorf("payload carries no expiry")
	}
	return time.UnixMilli(signedMS).Add(time.Duration(maxAge) * time.Second), nil
}

// TokenUserID returns the user_id a token was minted for. Guest tokens carry
// no user_id, which is the difference between a session that can join auction
// topics and one that cannot.
func TokenUserID(token string) (string, error) {
	term, err := tokenTuple(token)
	if err != nil {
		return "", err
	}
	tuple, ok := term.([]any)
	if !ok || len(tuple) == 0 {
		return "", fmt.Errorf("unexpected payload shape %T", term)
	}
	data := tuple[0]
	m, ok := data.(map[string]any)
	if !ok {
		return "", fmt.Errorf("unexpected payload shape %T", data)
	}
	id, _ := m["user_id"].(string)
	return id, nil
}

// tokenTuple decodes a Phoenix token's payload segment, which is the Erlang
// term {data, signed_at_ms, max_age_seconds}.
func tokenTuple(token string) (any, error) {
	parts := strings.Split(token, ".")
	if len(parts) != 3 {
		return nil, fmt.Errorf("not a Phoenix token: want 3 dot-separated segments, got %d", len(parts))
	}
	raw, err := base64.RawURLEncoding.DecodeString(strings.TrimRight(parts[1], "="))
	if err != nil {
		return nil, fmt.Errorf("decode payload: %w", err)
	}
	d := &etfDecoder{buf: raw}
	if !d.take(1) || raw[0] != 131 {
		return nil, fmt.Errorf("payload is not Erlang term format")
	}
	return d.term()
}

func toInt(v any) (int64, bool) {
	i, ok := v.(int64)
	return i, ok
}

// etfDecoder reads the subset of Erlang External Term Format that Phoenix
// tokens use: small/large tuples, maps, atoms, binaries, and integers.
type etfDecoder struct {
	buf []byte
	i   int
}

func (d *etfDecoder) take(n int) bool {
	if d.i+n > len(d.buf) {
		return false
	}
	d.i += n
	return true
}

func (d *etfDecoder) read(n int) ([]byte, error) {
	if d.i+n > len(d.buf) {
		return nil, fmt.Errorf("truncated term")
	}
	b := d.buf[d.i : d.i+n]
	d.i += n
	return b, nil
}

func (d *etfDecoder) uint(n int) (uint64, error) {
	b, err := d.read(n)
	if err != nil {
		return 0, err
	}
	var v uint64
	for _, c := range b {
		v = v<<8 | uint64(c)
	}
	return v, nil
}

func (d *etfDecoder) term() (any, error) {
	tag, err := d.read(1)
	if err != nil {
		return nil, err
	}
	switch tag[0] {
	case 104, 105: // small / large tuple
		width := 1
		if tag[0] == 105 {
			width = 4
		}
		n, err := d.uint(width)
		if err != nil {
			return nil, err
		}
		out := make([]any, 0, n)
		for range n {
			t, err := d.term()
			if err != nil {
				return nil, err
			}
			out = append(out, t)
		}
		return out, nil
	case 116: // map
		n, err := d.uint(4)
		if err != nil {
			return nil, err
		}
		out := make(map[string]any, n)
		for range n {
			k, err := d.term()
			if err != nil {
				return nil, err
			}
			v, err := d.term()
			if err != nil {
				return nil, err
			}
			out[fmt.Sprint(k)] = v
		}
		return out, nil
	case 100, 118: // atom, utf8 atom
		n, err := d.uint(2)
		if err != nil {
			return nil, err
		}
		b, err := d.read(int(n))
		return string(b), err
	case 119, 115: // small utf8 atom, small atom
		n, err := d.uint(1)
		if err != nil {
			return nil, err
		}
		b, err := d.read(int(n))
		return string(b), err
	case 109: // binary
		n, err := d.uint(4)
		if err != nil {
			return nil, err
		}
		b, err := d.read(int(n))
		return string(b), err
	case 97: // small integer
		v, err := d.uint(1)
		return int64(v), err
	case 98: // 32-bit integer
		v, err := d.uint(4)
		return int64(int32(uint32(v))), err
	case 110, 111: // small / large big integer
		width := 1
		if tag[0] == 111 {
			width = 4
		}
		n, err := d.uint(width)
		if err != nil {
			return nil, err
		}
		sign, err := d.read(1)
		if err != nil {
			return nil, err
		}
		b, err := d.read(int(n))
		if err != nil {
			return nil, err
		}
		var v int64
		for i := len(b) - 1; i >= 0; i-- {
			v = v<<8 | int64(b[i])
		}
		if sign[0] == 1 {
			v = -v
		}
		return v, nil
	case 106: // empty list
		return []any{}, nil
	default:
		return nil, fmt.Errorf("unsupported ETF tag %d", tag[0])
	}
}

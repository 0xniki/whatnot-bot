package whatnot

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"strings"
	"time"
)

// jwtClaims decodes the payload of a JWT without verifying it. Used only for
// reporting how fresh a credential is, never for trusting its contents.
func jwtClaims(token string) (map[string]any, error) {
	parts := strings.Split(token, ".")
	if len(parts) != 3 {
		return nil, fmt.Errorf("not a JWT")
	}
	raw, err := base64.RawURLEncoding.DecodeString(strings.TrimRight(parts[1], "="))
	if err != nil {
		return nil, err
	}
	var m map[string]any
	if err := json.Unmarshal(raw, &m); err != nil {
		return nil, err
	}
	return m, nil
}

// jwtIssuedAt reports when a JWT was issued.
func jwtIssuedAt(token string) (time.Time, bool) {
	m, err := jwtClaims(token)
	if err != nil {
		return time.Time{}, false
	}
	iat, ok := m["iat"].(float64)
	if !ok {
		return time.Time{}, false
	}
	return time.Unix(int64(iat), 0), true
}

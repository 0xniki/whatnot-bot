package config

import (
	"bufio"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"strings"
)

// DefaultEnvFile is loaded by LoadEnvFile when ENV_FILE is unset.
const DefaultEnvFile = ".env"

// LoadEnvFile reads KEY=VALUE pairs from an env file into the process
// environment. The path comes from ENV_FILE, defaulting to DefaultEnvFile; a
// missing file is not an error, since every setting has a default or is
// optional.
//
// Variables already present in the real environment win, so an explicit
// `TELEGRAM_CHAT_ID=... go run ./cmd/scanner` still overrides the file.
func LoadEnvFile() error {
	path := os.Getenv("ENV_FILE")
	if path == "" {
		path = DefaultEnvFile
	}
	f, err := os.Open(path)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("env file %s: %w", path, err)
	}
	defer f.Close()

	sc := bufio.NewScanner(f)
	for line := 1; sc.Scan(); line++ {
		k, v, err := parseEnvLine(sc.Text())
		if err != nil {
			return fmt.Errorf("%s:%d: %w", path, line, err)
		}
		if k == "" {
			continue
		}
		if _, set := os.LookupEnv(k); set {
			continue
		}
		if err := os.Setenv(k, v); err != nil {
			return fmt.Errorf("%s:%d: %w", path, line, err)
		}
	}
	if err := sc.Err(); err != nil {
		return fmt.Errorf("env file %s: %w", path, err)
	}
	return nil
}

// parseEnvLine returns an empty key for blank and comment lines.
func parseEnvLine(line string) (key, value string, err error) {
	s := strings.TrimSpace(line)
	if s == "" || strings.HasPrefix(s, "#") {
		return "", "", nil
	}
	s = strings.TrimPrefix(s, "export ")

	k, v, ok := strings.Cut(s, "=")
	if !ok {
		return "", "", fmt.Errorf("expected KEY=VALUE, got %q", line)
	}
	k = strings.TrimSpace(k)
	if k == "" {
		return "", "", fmt.Errorf("empty key in %q", line)
	}
	return k, unquoteEnvValue(strings.TrimSpace(v)), nil
}

// unquoteEnvValue strips one layer of quoting. Unquoted values lose any
// trailing comment; double-quoted values expand the usual escapes, and
// single-quoted values are taken literally.
func unquoteEnvValue(v string) string {
	if len(v) >= 2 && v[0] == '\'' && v[len(v)-1] == '\'' {
		return v[1 : len(v)-1]
	}
	if len(v) >= 2 && v[0] == '"' && v[len(v)-1] == '"' {
		return strings.NewReplacer(`\n`, "\n", `\r`, "\r", `\t`, "\t", `\"`, `"`, `\\`, `\`).
			Replace(v[1 : len(v)-1])
	}
	if i := strings.Index(v, " #"); i >= 0 {
		v = v[:i]
	}
	return strings.TrimSpace(v)
}

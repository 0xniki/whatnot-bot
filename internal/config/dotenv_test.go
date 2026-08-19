package config

import (
	"os"
	"path/filepath"
	"testing"
)

func TestLoadEnvFile(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, ".env")
	body := "" +
		"# a comment\n" +
		"\n" +
		"WHATNOT_CATEGORIES=pokemon,1072\n" +
		"export TELEGRAM_BOT_TOKEN = 123:abc \n" +
		`WHATNOT_DB="my db.sqlite"` + "\n" +
		"WHATNOT_EV_THRESHOLD=0.25 # trailing comment\n" +
		"TELEGRAM_CHAT_ID=999\n" +
		"EMPTY=\n"
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("ENV_FILE", path)
	// Already set in the real environment: the file must not override it.
	t.Setenv("TELEGRAM_CHAT_ID", "42")

	for _, k := range []string{"WHATNOT_CATEGORIES", "TELEGRAM_BOT_TOKEN", "WHATNOT_DB", "WHATNOT_EV_THRESHOLD", "EMPTY"} {
		t.Setenv(k, "")
		os.Unsetenv(k)
	}

	if err := LoadEnvFile(); err != nil {
		t.Fatalf("LoadEnvFile: %v", err)
	}

	want := map[string]string{
		"WHATNOT_CATEGORIES":   "pokemon,1072",
		"TELEGRAM_BOT_TOKEN":   "123:abc",
		"WHATNOT_DB":           "my db.sqlite",
		"WHATNOT_EV_THRESHOLD": "0.25",
		"TELEGRAM_CHAT_ID":     "42",
		"EMPTY":                "",
	}
	for k, v := range want {
		if got := os.Getenv(k); got != v {
			t.Errorf("%s = %q, want %q", k, got, v)
		}
	}

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if len(cfg.Categories) != 2 || cfg.Categories[0].TagID != 1 || cfg.Categories[1].TagID != 1072 {
		t.Errorf("categories = %+v", cfg.Categories)
	}
	if cfg.EVThreshold != 0.25 {
		t.Errorf("EVThreshold = %v, want 0.25", cfg.EVThreshold)
	}
	if cfg.TelegramChatID != 42 {
		t.Errorf("TelegramChatID = %d, want 42 (real env wins)", cfg.TelegramChatID)
	}
}

func TestLoadEnvFileMissingIsNotAnError(t *testing.T) {
	t.Setenv("ENV_FILE", filepath.Join(t.TempDir(), "nope.env"))
	if err := LoadEnvFile(); err != nil {
		t.Fatalf("missing file should be ignored, got %v", err)
	}
}

func TestLoadEnvFileMalformed(t *testing.T) {
	path := filepath.Join(t.TempDir(), ".env")
	if err := os.WriteFile(path, []byte("GOOD=1\nthis is not a pair\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("ENV_FILE", path)
	if err := LoadEnvFile(); err == nil {
		t.Fatal("expected an error for a malformed line")
	}
}

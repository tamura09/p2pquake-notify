package main

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func writeCredentials(t *testing.T, path, key string) {
	t.Helper()
	body := fmt.Sprintf("[default]\naws_access_key_id = %s\naws_secret_access_key = secret\naws_session_token = token-%s\n", key, key)
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
}

func TestRotatingFileCredentialsRereadsTheFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "credentials")
	now := time.Date(2026, 12, 29, 0, 0, 0, 0, time.UTC)
	provider := rotatingFileCredentials{path: path, now: func() time.Time { return now }}

	if _, err := provider.Retrieve(t.Context()); err == nil {
		t.Error("a missing file was accepted")
	}

	for _, key := range []string{"FIRST", "SECOND"} {
		writeCredentials(t, path, key)
		got, err := provider.Retrieve(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		if got.AccessKeyID != key || got.SessionToken != "token-"+key {
			t.Errorf("got %s / %s, want %s", got.AccessKeyID, got.SessionToken, key)
		}
		if !got.CanExpire || !got.Expires.Equal(now.Add(rotatingCredentialsTTL)) {
			t.Errorf("CanExpire = %t, Expires = %s", got.CanExpire, got.Expires)
		}
	}

	if err := os.WriteFile(path, []byte("[default]\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := provider.Retrieve(t.Context()); err == nil {
		t.Error("a file without keys was accepted")
	}
}

func TestLoadAWSConfigUsesTheRotatingFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "credentials")
	writeCredentials(t, path, "ROTATING")
	t.Setenv("AWS_ROTATING_CREDENTIALS_FILE", path)
	t.Setenv("AWS_ACCESS_KEY_ID", "ENVIRONMENT")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "secret")

	cfg, err := loadAWSConfig(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	got, err := cfg.Credentials.Retrieve(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if got.AccessKeyID != "ROTATING" {
		t.Errorf("AccessKeyID = %s", got.AccessKeyID)
	}
}

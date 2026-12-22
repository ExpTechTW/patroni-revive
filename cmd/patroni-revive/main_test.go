package main

import (
	"os"
	"testing"
)

func TestSecretFromSystemdCredential(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(dir+"/patroni-password", []byte("s3cret\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("CREDENTIALS_DIRECTORY", dir)
	t.Setenv("PATRONI_REVIVE_PASSWORD", "")
	got, err := readSecret("", "PATRONI_REVIVE_PASSWORD", "patroni-password")
	if err != nil || got != "s3cret" {
		t.Fatalf("got %q %v", got, err)
	}
	if got, _ := readSecret("", "PATRONI_REVIVE_PASSWORD", "webhook"); got != "" {
		t.Fatalf("missing credential should be empty, got %q", got)
	}
}

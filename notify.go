package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"time"
)

// Notifier sends a one-line message somewhere a human will see it.
type Notifier interface {
	Notify(ctx context.Context, msg string) error
}

// Discord posts to a Discord (or Discord-compatible) incoming webhook.
type Discord struct {
	URL  string
	HTTP *http.Client
}

func newDiscord(url string) *Discord {
	return &Discord{URL: url, HTTP: &http.Client{Timeout: 10 * time.Second}}
}

func (d *Discord) Notify(ctx context.Context, msg string) error {
	body, err := json.Marshal(map[string]any{
		"username":         "patroni-revive",
		"content":          msg,
		"allowed_mentions": map[string]any{"parse": []string{}},
	})
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, d.URL, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := d.HTTP.Do(req)
	if err != nil {
		return fmt.Errorf("webhook: %w", stripURL(err))
	}
	defer resp.Body.Close()
	if resp.StatusCode/100 != 2 {
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return fmt.Errorf("webhook: HTTP %d: %s", resp.StatusCode, b)
	}
	return nil
}

// stripURL keeps the webhook token out of logs: *url.Error embeds the URL.
func stripURL(err error) error {
	type unwrapper interface{ Unwrap() error }
	if u, ok := err.(unwrapper); ok && u.Unwrap() != nil {
		return u.Unwrap()
	}
	return err
}

// logOnly is used when no webhook is configured.
type logOnly struct{}

func (logOnly) Notify(context.Context, string) error { return nil }

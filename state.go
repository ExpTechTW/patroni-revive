package main

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"time"
)

// history remembers when this tool last reinitialized the member, so the
// rate limits survive restarts. An empty path keeps it in memory only.
type history struct {
	path    string
	Reinits []time.Time `json:"reinits"`
}

func loadHistory(path string) (*history, error) {
	h := &history{path: path}
	if path == "" {
		return h, nil
	}
	b, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return h, nil
	}
	if err != nil {
		return nil, err
	}
	if err := json.Unmarshal(b, h); err != nil {
		return nil, err
	}
	return h, nil
}

func (h *history) record(t time.Time) error {
	h.Reinits = append(h.Reinits, t)
	// keep a week, plenty for the per-day limit
	cut := t.Add(-7 * 24 * time.Hour)
	kept := h.Reinits[:0]
	for _, r := range h.Reinits {
		if r.After(cut) {
			kept = append(kept, r)
		}
	}
	h.Reinits = kept
	return h.save()
}

func (h *history) save() error {
	if h.path == "" {
		return nil
	}
	b, err := json.Marshal(h)
	if err != nil {
		return err
	}
	tmp, err := os.CreateTemp(filepath.Dir(h.path), ".state-*")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	if _, err := tmp.Write(b); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	return os.Rename(tmp.Name(), h.path)
}

func (h *history) last() time.Time {
	if len(h.Reinits) == 0 {
		return time.Time{}
	}
	return h.Reinits[len(h.Reinits)-1]
}

func (h *history) since(t time.Time) int {
	n := 0
	for _, r := range h.Reinits {
		if r.After(t) {
			n++
		}
	}
	return n
}

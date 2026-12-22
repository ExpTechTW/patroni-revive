package revive

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"time"
)

// History remembers when this tool last reinitialized or failed back the
// member, so the rate limits and failback stability window survive restarts.
// An empty path keeps it in memory only.
type History struct {
	path         string
	Reinits      []time.Time `json:"reinits"`
	Failbacks    []time.Time `json:"failbacks,omitempty"`
	HealthySince time.Time   `json:"healthy_since,omitempty"`
}

// LoadHistory reads the state file at path. A missing file or an empty path
// starts with no history.
func LoadHistory(path string) (*History, error) {
	h := &History{path: path}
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

func pruneTimes(ts []time.Time, cut time.Time) []time.Time {
	kept := ts[:0]
	for _, r := range ts {
		if r.After(cut) {
			kept = append(kept, r)
		}
	}
	return kept
}

func (h *History) record(t time.Time) error {
	h.Reinits = append(h.Reinits, t)
	// keep a week, plenty for the per-day limit
	h.Reinits = pruneTimes(h.Reinits, t.Add(-7*24*time.Hour))
	return h.save()
}

func (h *History) recordFailback(t time.Time) error {
	h.Failbacks = append(h.Failbacks, t)
	h.Failbacks = pruneTimes(h.Failbacks, t.Add(-7*24*time.Hour))
	h.HealthySince = time.Time{}
	return h.save()
}

func (h *History) setHealthySince(t time.Time) error {
	if h.HealthySince.Equal(t) {
		return nil
	}
	h.HealthySince = t
	return h.save()
}

func (h *History) lastFailback() time.Time {
	if len(h.Failbacks) == 0 {
		return time.Time{}
	}
	return h.Failbacks[len(h.Failbacks)-1]
}

func (h *History) save() error {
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

func (h *History) last() time.Time {
	if len(h.Reinits) == 0 {
		return time.Time{}
	}
	return h.Reinits[len(h.Reinits)-1]
}

func (h *History) since(t time.Time) int {
	n := 0
	for _, r := range h.Reinits {
		if r.After(t) {
			n++
		}
	}
	return n
}

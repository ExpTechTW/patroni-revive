// Package patroni is a small client for the Patroni REST API of the local member.
package patroni

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"strconv"
	"strings"
	"time"
)

// Status is the subset of Patroni's GET /patroni response this tool reads.
type Status struct {
	State            string `json:"state"`
	Role             string `json:"role"`
	ReplicationState string `json:"replication_state"`
	Pause            bool   `json:"pause"`
	Timeline         int    `json:"timeline"`
	Patroni          struct {
		Version string `json:"version"`
		Scope   string `json:"scope"`
		Name    string `json:"name"`
	} `json:"patroni"`
}

// Member is one entry of GET /cluster.
type Member struct {
	Name     string          `json:"name"`
	Role     string          `json:"role"`
	State    string          `json:"state"`
	Host     string          `json:"host"`
	Port     int             `json:"port"`
	APIURL   string          `json:"api_url"`
	Timeline int             `json:"timeline"`
	Lag      json.RawMessage `json:"lag"`
}

// Cluster is the subset of GET /cluster this tool reads.
type Cluster struct {
	Members []Member `json:"members"`
	Pause   bool     `json:"pause"`
}

// Member returns the member with the given name, if present.
func (c Cluster) Member(name string) (Member, bool) {
	for _, m := range c.Members {
		if m.Name == name {
			return m, true
		}
	}
	return Member{}, false
}

// LagBytes parses the replication lag in bytes from GET /cluster.
// Returns (0, false) when lag is missing, null, "unknown", or negative.
func (m Member) LagBytes() (int64, bool) {
	raw := bytes.TrimSpace(m.Lag)
	if len(raw) == 0 || bytes.Equal(raw, []byte("null")) {
		return 0, false
	}
	var n int64
	if err := json.Unmarshal(raw, &n); err != nil || n < 0 {
		return 0, false
	}
	return n, true
}

// Leader returns the running leader of the cluster, if any.
func (c Cluster) Leader() (Member, bool) {
	for _, m := range c.Members {
		if (m.Role == "leader" || m.Role == "standby_leader") && m.State == "running" {
			return m, true
		}
	}
	return Member{}, false
}

// Client talks to the REST API of the local Patroni member.
type Client struct {
	BaseURL        string
	User           string
	Password       string
	HTTP           *http.Client
	SwitchoverHTTP *http.Client
	Dial           func(ctx context.Context, network, addr string) (net.Conn, error)
}

// New returns a client for the Patroni REST API at baseURL, authenticating
// POST requests with user and password when user is set.
func New(baseURL, user, password string) *Client {
	d := &net.Dialer{Timeout: 3 * time.Second}
	return &Client{
		BaseURL:        strings.TrimRight(baseURL, "/"),
		User:           user,
		Password:       password,
		HTTP:           &http.Client{Timeout: 5 * time.Second},
		SwitchoverHTTP: &http.Client{Timeout: 45 * time.Second},
		Dial:           d.DialContext,
	}
}

// getJSON decodes the body whatever the status code: Patroni answers
// /patroni with 503 and a full JSON body when PostgreSQL is not running.
func (p *Client) getJSON(ctx context.Context, url string, v any) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return err
	}
	resp, err := p.HTTP.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return err
	}
	if err := json.Unmarshal(body, v); err != nil {
		return fmt.Errorf("GET %s: HTTP %d, undecodable body: %w", url, resp.StatusCode, err)
	}
	return nil
}

// Status returns the local member's view of itself.
func (p *Client) Status(ctx context.Context) (Status, error) {
	var s Status
	err := p.getJSON(ctx, p.BaseURL+"/patroni", &s)
	return s, err
}

// Cluster returns the cluster as the local member sees it in the DCS.
func (p *Client) Cluster(ctx context.Context) (Cluster, error) {
	var c Cluster
	err := p.getJSON(ctx, p.BaseURL+"/cluster", &c)
	return c, err
}

// CheckLeader confirms, from this host, that the leader really is a running
// primary and that its PostgreSQL port accepts connections: a reinitialize
// wipes the local data directory and copies it from the leader, so it must
// never start while the leader is unreachable (e.g. a network partition).
func (p *Client) CheckLeader(ctx context.Context, m Member) error {
	if m.APIURL == "" {
		return fmt.Errorf("leader %s has no api_url", m.Name)
	}
	var s Status
	if err := p.getJSON(ctx, m.APIURL, &s); err != nil {
		return fmt.Errorf("leader API: %w", err)
	}
	if s.State != "running" || (s.Role != "primary" && s.Role != "master" && s.Role != "standby_leader") {
		return fmt.Errorf("leader API says role=%q state=%q", s.Role, s.State)
	}
	if m.Host == "" || m.Port == 0 {
		return fmt.Errorf("leader %s has no host/port", m.Name)
	}
	conn, err := p.Dial(ctx, "tcp", net.JoinHostPort(m.Host, strconv.Itoa(m.Port)))
	if err != nil {
		return fmt.Errorf("leader PostgreSQL port: %w", err)
	}
	return conn.Close()
}

// Reinitialize asks the local member to wipe its data directory and clone
// it again from the leader (POST /reinitialize). Patroni itself refuses this
// on the leader.
func (p *Client) Reinitialize(ctx context.Context) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, p.BaseURL+"/reinitialize",
		bytes.NewReader([]byte(`{"force": false}`)))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	if p.User != "" {
		req.SetBasicAuth(p.User, p.Password)
	}
	resp, err := p.HTTP.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("POST /reinitialize: HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}
	return nil
}

// Switchover requests a planned switchover from leader to candidate via the
// local Patroni REST API (POST /switchover). Patroni handles this synchronously
// so SwitchoverHTTP uses a longer timeout than normal status queries.
func (p *Client) Switchover(ctx context.Context, leader, candidate string) error {
	payload, err := json.Marshal(struct {
		Leader    string `json:"leader"`
		Candidate string `json:"candidate"`
	}{Leader: leader, Candidate: candidate})
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, p.BaseURL+"/switchover", bytes.NewReader(payload))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	if p.User != "" {
		req.SetBasicAuth(p.User, p.Password)
	}
	cli := p.SwitchoverHTTP
	if cli == nil {
		cli = p.HTTP
	}
	resp, err := cli.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("POST /switchover: HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}
	return nil
}

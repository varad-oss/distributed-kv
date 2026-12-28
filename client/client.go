// Package client is a Go client for the store.
//
// Writes go through sessions, so the client can retry them across timeouts and
// leader changes and each still takes effect exactly once.
package client

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"
)

var (
	// ErrNotFound means the key does not exist.
	ErrNotFound = errors.New("dkv: key not found")
	// ErrUnknownOutcome means a write may or may not have been applied.
	ErrUnknownOutcome = errors.New("dkv: outcome unknown")
)

// VersionError reports a failed condition and the key's current version, 0 if
// it does not exist.
type VersionError struct{ Current uint64 }

func (e *VersionError) Error() string {
	return fmt.Sprintf("dkv: version does not match, key is at %d", e.Current)
}

// Item is a key with its value and version.
type Item struct {
	Key     string `json:"key"`
	Value   []byte `json:"value"`
	Version uint64 `json:"version"`
}

// Client is safe for concurrent use.
type Client struct {
	cfg       Config
	scheme    string
	endpoints []string
	http      *http.Client

	mu     sync.Mutex
	target string     // believed leader
	free   []*session // idle sessions; each carries one write at a time
}

type session struct{ id, seq uint64 }

// Config configures a Client.
type Config struct {
	Endpoints []string    // some or all nodes' host:port
	TLS       *tls.Config // if set, use https
	Token     string      // if set, sent as a bearer token
	// SpreadReads sends each read to a random endpoint instead of the leader.
	// Reads are linearizable either way.
	SpreadReads bool
}

// New returns a client for a cluster without TLS or tokens.
func New(endpoints ...string) *Client { return NewWithConfig(Config{Endpoints: endpoints}) }

// NewWithConfig returns a client. cfg.Endpoints must not be empty.
func NewWithConfig(cfg Config) *Client {
	tr := http.DefaultTransport.(*http.Transport).Clone()
	tr.MaxIdleConnsPerHost, tr.MaxIdleConns, tr.TLSClientConfig = 256, 0, cfg.TLS
	scheme := "http://"
	if cfg.TLS != nil {
		scheme = "https://"
	}
	return &Client{cfg: cfg, scheme: scheme, endpoints: cfg.Endpoints, target: cfg.Endpoints[0], http: &http.Client{
		Transport:     tr,
		Timeout:       6 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}}
}

func (c *Client) setTarget(from, to string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.target == from { // else another goroutine already moved on
		c.target = to
	}
}

type response struct {
	code   int
	header http.Header
	body   []byte
}

// do sends a request to the leader until it gets a definite answer. maybe
// reports whether an attempt failed in a way that left its outcome unknown.
func (c *Client) do(ctx context.Context, method, path string, h http.Header, body []byte) (r response, maybe bool, err error) {
	for wait := 5 * time.Millisecond; ; wait = min(2*wait, 250*time.Millisecond) {
		c.mu.Lock()
		target := c.target
		c.mu.Unlock()
		if c.cfg.SpreadReads && method == http.MethodGet {
			target = c.endpoints[rand.IntN(len(c.endpoints))]
		}
		req, err := http.NewRequestWithContext(ctx, method, c.scheme+target+path, bytes.NewReader(body))
		if err != nil {
			return r, maybe, err
		}
		req.Header = h.Clone()
		if c.cfg.Token != "" {
			req.Header.Set("Authorization", "Bearer "+c.cfg.Token)
		}
		resp, err := c.http.Do(req)
		if err == nil {
			r = response{code: resp.StatusCode, header: resp.Header}
			r.body, err = io.ReadAll(resp.Body)
			resp.Body.Close()
		}
		switch {
		case err != nil:
			maybe = true
			c.setTarget(target, c.endpoints[rand.IntN(len(c.endpoints))])
		case r.code == http.StatusTemporaryRedirect:
			if u, err := url.Parse(r.header.Get("Location")); err == nil && u.Host != "" {
				c.setTarget(target, u.Host)
				wait = 5 * time.Millisecond
			}
		case r.code == http.StatusServiceUnavailable:
			c.setTarget(target, c.endpoints[rand.IntN(len(c.endpoints))])
		case r.code == http.StatusTooManyRequests:
		case r.code == http.StatusGatewayTimeout:
			maybe = true
		default:
			return r, maybe, nil
		}
		select {
		case <-ctx.Done():
			return r, maybe, ctx.Err()
		case <-time.After(wait/2 + rand.N(wait)):
		}
	}
}

func (r *response) fail() error {
	var b struct{ Error string }
	json.Unmarshal(r.body, &b)
	return fmt.Errorf("dkv: HTTP %d: %s", r.code, b.Error)
}

func keyPath(key string) string {
	// Escape everything, including '/', so any key survives the trip.
	return "/v1/kv/" + strings.ReplaceAll(url.QueryEscape(key), "+", "%20")
}

// Get returns the current value of key.
func (c *Client) Get(ctx context.Context, key string) (Item, error) {
	r, _, err := c.do(ctx, http.MethodGet, keyPath(key), http.Header{}, nil)
	if err != nil {
		return Item{}, err
	}
	switch r.code {
	case http.StatusOK:
		v, err := strconv.ParseUint(strings.Trim(r.header.Get("ETag"), `"`), 10, 64)
		return Item{Key: key, Value: r.body, Version: v}, err
	case http.StatusNotFound:
		return Item{}, ErrNotFound
	}
	return Item{}, r.fail()
}

// Put sets key and returns its new version.
func (c *Client) Put(ctx context.Context, key string, value []byte) (uint64, error) {
	return c.write(ctx, http.MethodPut, key, value, http.Header{})
}

// PutIf sets key only if its version is still `version`; 0 means it must not
// exist. Otherwise it returns a *VersionError.
func (c *Client) PutIf(ctx context.Context, key string, value []byte, version uint64) (uint64, error) {
	return c.write(ctx, http.MethodPut, key, value, ifVersion(version))
}

// Delete removes key. Deleting a missing key succeeds.
func (c *Client) Delete(ctx context.Context, key string) error {
	_, err := c.write(ctx, http.MethodDelete, key, nil, http.Header{})
	return err
}

// DeleteIf removes key only if its version is still `version`.
func (c *Client) DeleteIf(ctx context.Context, key string, version uint64) error {
	_, err := c.write(ctx, http.MethodDelete, key, nil, ifVersion(version))
	return err
}

func ifVersion(v uint64) http.Header {
	if v == 0 {
		return http.Header{"If-None-Match": {"*"}}
	}
	return http.Header{"If-Match": {`"` + strconv.FormatUint(v, 10) + `"`}}
}

func (c *Client) acquire(ctx context.Context) (*session, error) {
	c.mu.Lock()
	if n := len(c.free); n > 0 {
		s := c.free[n-1]
		c.free = c.free[:n-1]
		c.mu.Unlock()
		return s, nil
	}
	c.mu.Unlock()
	r, _, err := c.do(ctx, http.MethodPost, "/v1/sessions", http.Header{}, nil)
	if err != nil {
		return nil, err
	}
	var b struct{ Session uint64 }
	if r.code != http.StatusOK || json.Unmarshal(r.body, &b) != nil {
		return nil, r.fail()
	}
	return &session{id: b.Session}, nil
}

func (c *Client) write(ctx context.Context, method, key string, value []byte, h http.Header) (uint64, error) {
	for {
		s, err := c.acquire(ctx)
		if err != nil {
			return 0, err // nothing was sent
		}
		s.seq++
		h.Set("X-Dkv-Session", strconv.FormatUint(s.id, 10))
		h.Set("X-Dkv-Seq", strconv.FormatUint(s.seq, 10))
		r, maybe, err := c.do(ctx, method, keyPath(key), h, value)
		if err != nil {
			// The session is dropped: a delayed copy of this request may
			// still arrive, and must not meet a reused sequence number.
			if maybe {
				return 0, errors.Join(ErrUnknownOutcome, err)
			}
			return 0, err
		}
		if r.code == http.StatusGone { // evicted by the server
			if maybe {
				return 0, ErrUnknownOutcome
			}
			continue
		}
		c.mu.Lock()
		c.free = append(c.free, s)
		c.mu.Unlock()
		var b struct{ Version uint64 }
		json.Unmarshal(r.body, &b)
		switch r.code {
		case http.StatusOK:
			return b.Version, nil
		case http.StatusPreconditionFailed:
			return 0, &VersionError{b.Version}
		}
		return 0, r.fail()
	}
}

// Scan returns up to limit items whose keys start with prefix and come after
// `after` (empty to start), and whether there are more.
func (c *Client) Scan(ctx context.Context, prefix, after string, limit int) (items []Item, more bool, err error) {
	q := url.Values{"prefix": {prefix}, "limit": {strconv.Itoa(limit)}}
	if after != "" {
		q.Set("after", after)
	}
	r, _, err := c.do(ctx, http.MethodGet, "/v1/kv?"+q.Encode(), http.Header{}, nil)
	if err != nil {
		return nil, false, err
	}
	var b struct {
		Items []Item
		More  bool
	}
	if r.code != http.StatusOK {
		return nil, false, r.fail()
	}
	err = json.Unmarshal(r.body, &b)
	return b.Items, b.More, err
}

// Member is a node of the cluster.
type Member struct {
	ID      uint64 `json:"id"`
	Raft    string `json:"raft"` // address for other nodes
	HTTP    string `json:"http"` // address for clients
	Learner bool   `json:"learner,omitempty"`
}

func (c *Client) membership(ctx context.Context, method, path string, body []byte) ([]Member, error) {
	r, maybe, err := c.do(ctx, method, path, http.Header{}, body)
	if err != nil {
		if maybe && method != http.MethodGet {
			return nil, errors.Join(ErrUnknownOutcome, err)
		}
		return nil, err
	}
	if r.code != http.StatusOK {
		return nil, r.fail()
	}
	var b struct{ Members []Member }
	err = json.Unmarshal(r.body, &b)
	return b.Members, err
}

// Members lists the nodes of the cluster.
func (c *Client) Members(ctx context.Context) ([]Member, error) {
	return c.membership(ctx, http.MethodGet, "/v1/members", nil)
}

// AddMember adds a node that was started with -join. It gets a copy of the data
// first and starts to vote once it has caught up.
func (c *Client) AddMember(ctx context.Context, m Member) ([]Member, error) {
	b, err := json.Marshal(m)
	if err != nil {
		return nil, err
	}
	return c.membership(ctx, http.MethodPost, "/v1/members", b)
}

// RemoveMember removes a node for good. Its ID cannot be used again.
func (c *Client) RemoveMember(ctx context.Context, id uint64) ([]Member, error) {
	return c.membership(ctx, http.MethodDelete, "/v1/members/"+strconv.FormatUint(id, 10), nil)
}

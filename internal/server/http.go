// Package server exposes a replica over HTTP.
package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/varad-oss/distributed-kv/internal/kv"
	"github.com/varad-oss/distributed-kv/internal/lsm"
	"github.com/varad-oss/distributed-kv/internal/metrics"
	"github.com/varad-oss/distributed-kv/internal/raft"
	"github.com/varad-oss/distributed-kv/internal/replica"
)

// Headers carrying a client session, which makes retried writes safe.
const (
	HeaderSession = "X-Dkv-Session"
	HeaderSeq     = "X-Dkv-Seq"
)

const (
	keyPrefix    = "/v1/kv/"
	maxScanLimit = 1000
)

// Options configures a Server.
type Options struct {
	Timeout  time.Duration
	Registry *metrics.Registry
	Log      *slog.Logger
	TLS      bool    // redirect to https
	Tokens   *Tokens // nil allows everyone everything
}

// Server handles client requests for one node.
type Server struct {
	Options
	node     *replica.Node
	log      *slog.Logger
	latency  map[string]*metrics.Histogram
	statuses map[string]*metrics.Counter
	mux      *http.ServeMux
}

// New returns a handler.
func New(node *replica.Node, o Options) *Server {
	s := &Server{Options: o, node: node, log: o.Log, latency: map[string]*metrics.Histogram{}, mux: http.NewServeMux()}
	reg := o.Registry
	help := "Client request latency by operation."
	for _, op := range []string{"get", "put", "delete", "scan", "session"} {
		s.latency[op] = reg.Histogram("dkv_request_seconds", help, fmt.Sprintf("op=%q", op), 50e-6, 18)
		help = "" // one header per metric name
	}
	s.statuses = reg.CounterVec("dkv_responses_total", "Client responses by outcome.", "outcome",
		"ok", "not_found", "precondition_failed", "redirect", "unavailable", "overloaded", "unknown", "bad_request", "denied", "internal")
	s.mux.HandleFunc("GET /v1/kv", s.timed("scan", s.scan))
	s.mux.HandleFunc("POST /v1/sessions", s.timed("session", s.session))
	s.mux.HandleFunc("GET /v1/status", s.status)
	s.mux.HandleFunc("GET /v1/members", s.members)
	s.mux.HandleFunc("POST /v1/members", s.addMember)
	s.mux.HandleFunc("DELETE /v1/members/{id}", s.removeMember)
	s.mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { io.WriteString(w, "ok\n") })
	s.mux.HandleFunc("GET /readyz", s.ready)
	s.mux.HandleFunc("GET /metrics", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4")
		reg.Write(w)
	})
	return s
}

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if !s.allowed(w, r) {
		return
	}
	// Handled before ServeMux, which would "clean" keys such as "a//b".
	raw, ok := strings.CutPrefix(r.URL.EscapedPath(), keyPrefix)
	if !ok {
		s.mux.ServeHTTP(w, r)
		return
	}
	key, err := url.PathUnescape(raw)
	switch {
	case err != nil || key == "" || !utf8.ValidString(key):
		s.fail(w, http.StatusBadRequest, "bad_request", "key must be non-empty valid UTF-8")
		return
	case len(key) > kv.MaxKeySize:
		s.fail(w, http.StatusBadRequest, "bad_request", fmt.Sprintf("key exceeds %d bytes", kv.MaxKeySize))
		return
	}
	switch r.Method {
	case http.MethodGet, http.MethodHead:
		s.timed("get", func(w http.ResponseWriter, r *http.Request) { s.get(w, r, key) })(w, r)
	case http.MethodPut:
		s.timed("put", func(w http.ResponseWriter, r *http.Request) { s.write(w, r, kv.OpPut, key) })(w, r)
	case http.MethodDelete:
		s.timed("delete", func(w http.ResponseWriter, r *http.Request) { s.write(w, r, kv.OpDelete, key) })(w, r)
	default:
		w.Header().Set("Allow", "GET, HEAD, PUT, DELETE")
		s.fail(w, http.StatusMethodNotAllowed, "bad_request", "method not allowed")
	}
}

func (s *Server) timed(op string, h http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		ctx, cancel := context.WithTimeout(r.Context(), s.Timeout)
		defer cancel()
		h(w, r.WithContext(ctx))
		s.latency[op].Since(start)
	}
}

func (s *Server) reply(w http.ResponseWriter, code int, outcome string, body any) {
	s.statuses[outcome].Inc()
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	json.NewEncoder(w).Encode(body)
}

func (s *Server) fail(w http.ResponseWriter, code int, outcome, msg string) {
	s.reply(w, code, outcome, map[string]string{"error": msg, "code": outcome})
}

// error maps a replica error to a response that tells the client whether the
// request can have taken effect.
func (s *Server) error(w http.ResponseWriter, r *http.Request, err error) {
	switch {
	case errors.Is(err, replica.ErrNotLeader), errors.Is(err, replica.ErrLost):
		st := s.node.Status()
		addr, scheme := "", "http://"
		if m := st.Members.Find(st.Leader); m != nil && st.Leader != st.ID {
			_, addr = SplitAddr(m.Addr)
		}
		if s.TLS {
			scheme = "https://"
		}
		if addr != "" {
			s.statuses["redirect"].Inc()
			w.Header().Set("Location", scheme+addr+r.URL.RequestURI())
			w.WriteHeader(http.StatusTemporaryRedirect)
			return
		}
		w.Header().Set("Retry-After", "1")
		s.fail(w, http.StatusServiceUnavailable, "unavailable", "no leader; the request was not applied")
	case errors.Is(err, replica.ErrOverloaded):
		w.Header().Set("Retry-After", "1")
		s.fail(w, http.StatusTooManyRequests, "overloaded", "overloaded; the request was not applied")
	case errors.Is(err, replica.ErrUnknown):
		s.fail(w, http.StatusGatewayTimeout, "unknown", "timed out; the request may or may not have been applied")
	case errors.Is(err, context.DeadlineExceeded), errors.Is(err, context.Canceled):
		s.fail(w, http.StatusServiceUnavailable, "unavailable", "timed out waiting for a quorum")
	default:
		s.log.Error("request failed", "path", r.URL.Path, "err", err)
		s.fail(w, http.StatusInternalServerError, "internal", "internal error")
	}
}

func etag(v uint64) string { return `"` + strconv.FormatUint(v, 10) + `"` }

// view returns the snapshot a read should use.
func (s *Server) view(r *http.Request) (*lsm.Snapshot, error) {
	if r.URL.Query().Get("consistency") == "stale" {
		return s.node.LocalSnapshot(), nil
	}
	return s.node.Snapshot(r.Context())
}

func (s *Server) get(w http.ResponseWriter, r *http.Request, key string) {
	snap, err := s.view(r)
	if err != nil {
		s.error(w, r, err)
		return
	}
	defer snap.Close()
	it, ok, err := kv.Get(snap, []byte(key))
	switch {
	case err != nil:
		s.error(w, r, err)
	case !ok:
		s.fail(w, http.StatusNotFound, "not_found", "key not found")
	default:
		s.statuses["ok"].Inc()
		h := w.Header()
		h.Set("ETag", etag(it.Version))
		h.Set("Content-Type", "application/octet-stream")
		h.Set("Content-Length", strconv.Itoa(len(it.Value)))
		w.Write(it.Value)
	}
}

// condition parses If-Match: "<version>" and If-None-Match: *.
func condition(h http.Header) (cond bool, version uint64, err error) {
	match, none := h.Get("If-Match"), h.Get("If-None-Match")
	switch {
	case match == "" && none == "":
		return false, 0, nil
	case match != "" && none != "":
		return false, 0, errors.New("use only one of If-Match and If-None-Match")
	case none != "":
		if none != "*" {
			return false, 0, errors.New("only If-None-Match: * is supported")
		}
		return true, 0, nil
	}
	version, err = strconv.ParseUint(strings.Trim(match, `"`), 10, 64)
	if err != nil || version == 0 {
		return false, 0, errors.New(`If-Match must be a version such as "42"`)
	}
	return true, version, nil
}

func (s *Server) write(w http.ResponseWriter, r *http.Request, op kv.Op, key string) {
	cmd := kv.Command{Op: op, Key: []byte(key)}
	var err error
	if cmd.Cond, cmd.CondVersion, err = condition(r.Header); err != nil {
		s.fail(w, http.StatusBadRequest, "bad_request", err.Error())
		return
	}
	if h := r.Header.Get(HeaderSession); h != "" {
		var err2 error
		cmd.Session, err = strconv.ParseUint(h, 10, 64)
		cmd.Seq, err2 = strconv.ParseUint(r.Header.Get(HeaderSeq), 10, 64)
		if err != nil || err2 != nil || cmd.Session == 0 || cmd.Seq == 0 {
			s.fail(w, http.StatusBadRequest, "bad_request", "session and sequence number must be positive integers")
			return
		}
	}
	// Refuse before reading a body that would only be thrown away.
	if st := s.node.Status(); st.Role != raft.Leader {
		s.error(w, r, replica.ErrNotLeader)
		return
	}
	if op == kv.OpPut {
		cmd.Value, err = io.ReadAll(http.MaxBytesReader(w, r.Body, kv.MaxValueSize))
		var tooBig *http.MaxBytesError
		if errors.As(err, &tooBig) {
			s.fail(w, http.StatusRequestEntityTooLarge, "bad_request", fmt.Sprintf("value exceeds %d bytes", kv.MaxValueSize))
			return
		} else if err != nil {
			s.fail(w, http.StatusBadRequest, "bad_request", "reading body failed")
			return
		}
	}
	res, err := s.node.Propose(r.Context(), cmd)
	if err != nil {
		s.error(w, r, err)
		return
	}
	switch res.Code {
	case kv.OK:
		w.Header().Set("ETag", etag(res.Version))
		s.reply(w, http.StatusOK, "ok", map[string]uint64{"version": res.Version})
	case kv.ConditionFailed:
		s.reply(w, http.StatusPreconditionFailed, "precondition_failed",
			map[string]any{"error": "version does not match", "code": "precondition_failed", "version": res.Version})
	case kv.SessionExpired:
		s.fail(w, http.StatusGone, "bad_request", "session expired")
	case kv.StaleSeq:
		s.fail(w, http.StatusConflict, "bad_request", "sequence number already superseded")
	}
}

func (s *Server) session(w http.ResponseWriter, r *http.Request) {
	res, err := s.node.Propose(r.Context(), kv.Command{Op: kv.OpRegister})
	if err != nil {
		s.error(w, r, err)
		return
	}
	s.reply(w, http.StatusOK, "ok", map[string]uint64{"session": res.Version})
}

// ScanItem is one element of a scan response. Value is base64 in JSON.
type ScanItem struct {
	Key     string `json:"key"`
	Value   []byte `json:"value"`
	Version uint64 `json:"version"`
}

// ScanResponse is the body of GET /v1/kv. If More is set, continue with
// after=<last key>.
type ScanResponse struct {
	Items []ScanItem `json:"items"`
	More  bool       `json:"more"`
}

func (s *Server) scan(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	limit := 100
	if l := q.Get("limit"); l != "" {
		n, err := strconv.Atoi(l)
		if err != nil || n < 1 || n > maxScanLimit {
			s.fail(w, http.StatusBadRequest, "bad_request", fmt.Sprintf("limit must be between 1 and %d", maxScanLimit))
			return
		}
		limit = n
	}
	var after []byte
	if q.Has("after") {
		after = []byte(q.Get("after"))
	}
	snap, err := s.view(r)
	if err != nil {
		s.error(w, r, err)
		return
	}
	defer snap.Close()
	items, more, err := kv.Scan(snap, []byte(q.Get("prefix")), after, limit)
	if err != nil {
		s.error(w, r, err)
		return
	}
	resp := ScanResponse{Items: make([]ScanItem, len(items)), More: more}
	for i, it := range items {
		resp.Items[i] = ScanItem{string(it.Key), it.Value, it.Version}
	}
	s.reply(w, http.StatusOK, "ok", resp)
}

func (s *Server) status(w http.ResponseWriter, _ *http.Request) {
	st := s.node.Status()
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]any{
		"id": st.ID, "role": st.Role.String(), "term": st.Term, "leader": st.Leader,
		"commit_index": st.Commit, "applied_index": st.Applied, "last_index": st.LastIndex,
		"first_index": st.FirstLog, "match": st.Match, "store": s.node.StoreStats(),
	})
}

func (s *Server) ready(w http.ResponseWriter, _ *http.Request) {
	if s.node.Status().Leader == 0 {
		http.Error(w, "no leader", http.StatusServiceUnavailable)
		return
	}
	io.WriteString(w, "ok\n")
}

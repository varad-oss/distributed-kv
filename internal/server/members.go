package server

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"strconv"
	"strings"

	"github.com/varad-oss/distributed-kv/internal/raft"
	"github.com/varad-oss/distributed-kv/internal/replica"
)

// Member is a node as shown by the API.
type Member struct {
	ID      uint64 `json:"id"`
	Raft    string `json:"raft"`
	HTTP    string `json:"http"`
	Learner bool   `json:"learner,omitempty"` // still catching up, does not vote
}

// JoinAddr and SplitAddr convert between a node's two addresses and the string
// stored in the membership.
func JoinAddr(raft, http string) string         { return raft + "/" + http }
func SplitAddr(addr string) (raft, http string) { raft, http, _ = strings.Cut(addr, "/"); return }
func validAddr(a string) bool {
	h, p, err := net.SplitHostPort(a)
	return err == nil && h != "" && p != "" && !strings.Contains(a, "/")
}

func (s *Server) members(w http.ResponseWriter, _ *http.Request) {
	out := []Member{}
	for _, m := range s.node.Status().Members.Members {
		r, h := SplitAddr(m.Addr)
		out = append(out, Member{m.ID, r, h, m.Learner})
	}
	s.reply(w, http.StatusOK, "ok", map[string]any{"members": out})
}

func (s *Server) addMember(w http.ResponseWriter, r *http.Request) {
	var m Member
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096)).Decode(&m); err != nil || m.ID == 0 || !validAddr(m.Raft) || !validAddr(m.HTTP) {
		s.fail(w, http.StatusBadRequest, "bad_request", `want {"id": 4, "raft": "host:port", "http": "host:port"}`)
		return
	}
	s.change(w, r, raft.Change{Op: raft.AddLearner, Member: raft.Member{ID: m.ID, Addr: JoinAddr(m.Raft, m.HTTP)}})
}

func (s *Server) removeMember(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.ParseUint(r.PathValue("id"), 10, 64)
	if err != nil {
		s.fail(w, http.StatusBadRequest, "bad_request", "bad node ID")
		return
	}
	s.change(w, r, raft.Change{Op: raft.Remove, Member: raft.Member{ID: id}})
}

func (s *Server) change(w http.ResponseWriter, r *http.Request, ch raft.Change) {
	ctx, cancel := context.WithTimeout(r.Context(), s.Timeout)
	defer cancel()
	err := s.node.ChangeMembership(ctx, ch)
	if errors.Is(err, raft.ErrRemoveLeader) {
		// Hand over, then send the client to whoever took over.
		s.node.TransferLeadership(ctx)
		err = replica.ErrNotLeader
	}
	switch {
	case err == nil:
		s.log.Info("membership changed", "op", ch.Op, "member", ch.Member.ID)
		s.members(w, r)
	case errors.Is(err, raft.ErrConfBusy), errors.Is(err, raft.ErrConfInvalid):
		s.fail(w, http.StatusConflict, "bad_request", err.Error())
	default:
		s.error(w, r, err)
	}
}

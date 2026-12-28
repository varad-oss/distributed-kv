package server

import (
	"bufio"
	"crypto/sha256"
	"crypto/subtle"
	"fmt"
	"io"
	"net/http"
	"strings"
)

// Role is what a token allows. Each role includes the ones before it.
type Role int

const (
	RoleNone  Role = iota
	RoleRead       // get, scan, status, metrics
	RoleWrite      // put, delete, sessions
	RoleAdmin      // change membership
)

// Tokens maps bearer tokens to roles. A nil *Tokens allows everything.
type Tokens struct {
	hashes [][sha256.Size]byte
	roles  []Role
}

// ParseTokens reads lines of the form "role token", where role is read, write
// or admin. Blank lines and lines starting with # are skipped.
func ParseTokens(r io.Reader) (*Tokens, error) {
	t := &Tokens{}
	sc := bufio.NewScanner(r)
	for n := 1; sc.Scan(); n++ {
		f := strings.Fields(sc.Text())
		if len(f) == 0 || f[0][0] == '#' {
			continue
		}
		role := map[string]Role{"read": RoleRead, "write": RoleWrite, "admin": RoleAdmin}[f[0]]
		if role == RoleNone || len(f) != 2 || len(f[1]) < 16 {
			// Do not quote the line: it may hold a secret.
			return nil, fmt.Errorf("tokens: line %d: want \"read|write|admin TOKEN\", TOKEN having at least 16 characters", n)
		}
		t.hashes, t.roles = append(t.hashes, sha256.Sum256([]byte(f[1]))), append(t.roles, role)
	}
	if sc.Err() == nil && len(t.roles) == 0 {
		return nil, fmt.Errorf("tokens: none defined")
	}
	return t, sc.Err()
}

func (t *Tokens) role(r *http.Request) Role {
	if t == nil {
		return RoleAdmin
	}
	tok, _ := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	h, role := sha256.Sum256([]byte(tok)), RoleNone
	for i := range t.hashes { // compare them all, in constant time
		if subtle.ConstantTimeCompare(h[:], t.hashes[i][:]) == 1 {
			role = max(role, t.roles[i])
		}
	}
	return role
}

// needs returns the role a request requires.
func needs(r *http.Request) Role {
	switch {
	case r.URL.Path == "/healthz" || r.URL.Path == "/readyz":
		return RoleNone
	case r.Method == http.MethodGet || r.Method == http.MethodHead:
		return RoleRead
	case strings.HasPrefix(r.URL.Path, keyPrefix) || r.URL.Path == "/v1/sessions":
		return RoleWrite
	}
	return RoleAdmin
}

// allowed checks the request's token, and answers it if it is not enough.
func (s *Server) allowed(w http.ResponseWriter, r *http.Request) bool {
	have, need := s.Tokens.role(r), needs(r)
	switch {
	case have >= need:
		return true
	case have == RoleNone:
		w.Header().Set("WWW-Authenticate", "Bearer")
		s.fail(w, http.StatusUnauthorized, "denied", "missing or unknown token")
	default:
		s.fail(w, http.StatusForbidden, "denied", "token does not allow this")
	}
	return false
}

package main

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"time"
)

type user struct {
	Username           *string `json:"username"`
	Role               string  `json:"role"`
	MustChangePassword bool    `json:"must_change_password"`
}

type remembered struct {
	until time.Time
	user  user
}

const challenge = `Basic realm="pubsub"`

// currentUser returns the signed-in user, or writes the error reply and returns false.
func (p *Producer) currentUser(w http.ResponseWriter, r *http.Request) (user, bool) {
	if !p.config.AuthEnabled {
		return user{Role: "admin"}, true
	}
	authorization := r.Header.Get("Authorization")
	if authorization == "" {
		w.Header().Set("WWW-Authenticate", challenge)
		fail(w, http.StatusUnauthorized, "Sign in first")
		return user{}, false
	}
	sum := sha256.Sum256([]byte(authorization))
	key := hex.EncodeToString(sum[:])
	p.verifiedMu.RLock()
	hit, ok := p.verified[key]
	p.verifiedMu.RUnlock()
	if ok && time.Now().Before(hit.until) {
		return hit.user, true // the usual case: no call, no waiting
	}

	request, err := http.NewRequestWithContext(r.Context(), http.MethodGet, p.config.AuthURL+"/verify", nil)
	if err != nil {
		fail(w, http.StatusServiceUnavailable, "The auth service is not reachable")
		return user{}, false
	}
	request.Header.Set("Authorization", authorization)
	response, err := p.httpClient.Do(request)
	if err != nil {
		fail(w, http.StatusServiceUnavailable, "The auth service is not reachable")
		return user{}, false
	}
	defer response.Body.Close()
	switch {
	case response.StatusCode == http.StatusTooManyRequests:
		fail(w, http.StatusTooManyRequests, "Too many wrong passwords. Wait a minute and try again.")
		return user{}, false
	case response.StatusCode != http.StatusOK:
		w.Header().Set("WWW-Authenticate", challenge)
		fail(w, http.StatusUnauthorized, "Wrong username or password, or the sign-in has expired")
		return user{}, false
	}
	var u user
	if err := json.NewDecoder(response.Body).Decode(&u); err != nil {
		fail(w, http.StatusServiceUnavailable, "The auth service gave an unreadable answer")
		return user{}, false
	}
	p.verifiedMu.Lock()
	if len(p.verified) > 5000 {
		p.verified = map[string]remembered{}
	}
	p.verified[key] = remembered{until: time.Now().Add(p.config.AuthCacheFor), user: u}
	p.verifiedMu.Unlock()
	return u, true
}

func (p *Producer) adminUser(w http.ResponseWriter, r *http.Request) bool {
	u, ok := p.currentUser(w, r)
	if !ok {
		return false
	}
	if u.Role != "admin" {
		fail(w, http.StatusForbidden, "Only administrators can do this")
		return false
	}
	return true
}

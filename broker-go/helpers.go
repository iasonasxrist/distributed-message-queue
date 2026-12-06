package main

import (
	"encoding/json"
	"fmt"
	"net/http"
	"regexp"
	"strconv"
)

// These helpers are shared by HTTP handlers and cluster coordination.
var topicNameRE = regexp.MustCompile(`^[A-Za-z0-9_-]{1,128}$`)

func reply(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(body)
}

func fail(w http.ResponseWriter, status int, detail any) {
	reply(w, status, map[string]any{"detail": detail})
}

func validTopic(w http.ResponseWriter, topic string) bool {
	if !topicNameRE.MatchString(topic) {
		fail(w, http.StatusBadRequest, "Invalid topic ID: use 1-128 letters, digits, '_' or '-'")
		return false
	}
	return true
}

func intArg(w http.ResponseWriter, r *http.Request, name string) (int64, bool) {
	value, err := strconv.ParseInt(r.PathValue(name), 10, 64)
	if err != nil {
		fail(w, http.StatusUnprocessableEntity, fmt.Sprintf("%s must be a whole number", name))
		return 0, false
	}
	return value, true
}

func without(items []string, remove ...string) []string {
	kept := []string{}
	for _, item := range items {
		drop := false
		for _, r := range remove {
			if item == r {
				drop = true
			}
		}
		if !drop {
			kept = append(kept, item)
		}
	}
	return kept
}

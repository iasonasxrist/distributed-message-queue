package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"sync"
	"time"

	"github.com/go-zookeeper/zk"
)

// Producer owns the request handlers and their per-instance caches.
// Startup supplies the connections and manages their lifetime.
type Producer struct {
	config     Config
	zkConn     *zk.Conn
	httpClient *http.Client
	verified   map[string]remembered
	verifiedMu sync.RWMutex
	topics     map[string]*topicMetadata
	watching   map[string]bool
	topicsMu   sync.RWMutex
}

func NewProducer(config Config, conn *zk.Conn, client *http.Client) *Producer {
	return &Producer{
		config:     config,
		zkConn:     conn,
		httpClient: client,
		verified:   make(map[string]remembered),
		topics:     make(map[string]*topicMetadata),
		watching:   make(map[string]bool),
	}
}

// Handler constructs the public API using this producer's dependencies.
func (p *Producer) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /create_topic/{topic}/{partitions}", p.createTopic)
	mux.HandleFunc("POST /write/{topic}", p.writeMessage)
	mux.HandleFunc("DELETE /delete_topic/{topic}", p.deleteTopic)
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		reply(w, http.StatusOK, map[string]string{"status": "ok", "implementation": "go"})
	})
	return mux
}

func reply(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(body)
}

func fail(w http.ResponseWriter, status int, detail string) {
	reply(w, status, map[string]string{"detail": detail})
}

func passThrough(w http.ResponseWriter, status int, body []byte) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	w.Write(body)
}

// keyText is Python's str(key) for the JSON values a key can sensibly be.
func keyText(key any) (string, bool) {
	switch k := key.(type) {
	case nil:
		return "", false
	case string:
		return k, true
	case json.Number:
		return k.String(), true
	case bool:
		if k {
			return "True", true
		}
		return "False", true
	default: // objects and arrays: use their JSON text (use string keys to be portable)
		text, _ := json.Marshal(k)
		return string(text), true
	}
}

// partitionOf is int(sha256(key).hexdigest(), 16) % partitions.
func partitionOf(key string, partitions int) int {
	sum := sha256.Sum256([]byte(key))
	n := new(big.Int).SetBytes(sum[:])
	return int(n.Mod(n, big.NewInt(int64(partitions))).Int64())
}

// --- handlers -------------------------------------------------------------------------

// neverReachedBroker is true when no connection could be made (refused, host
// gone, connect timeout). Only then is it safe to send the message again:
// after any other failure the broker may already have stored it.
func neverReachedBroker(err error) bool {
	var opErr *net.OpError
	return errors.As(err, &opErr) && opErr.Op == "dial"
}

func (p *Producer) post(ctx context.Context, target string, body []byte) (int, []byte, error) {
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, target, bytes.NewReader(body))
	if err != nil {
		return 0, nil, err
	}
	if body != nil {
		request.Header.Set("Content-Type", "application/json")
	}
	if p.config.InternalToken != "" {
		request.Header.Set("X-Internal-Token", p.config.InternalToken)
	}
	response, err := p.httpClient.Do(request)
	if err != nil {
		return 0, nil, err
	}
	defer response.Body.Close()
	answer, err := io.ReadAll(response.Body)
	return response.StatusCode, answer, err
}

func (p *Producer) createTopic(w http.ResponseWriter, r *http.Request) {
	if !p.adminUser(w, r) {
		return
	}
	target := fmt.Sprintf("%s/create_topic/%s/%s", p.config.BrokerURL, url.PathEscape(r.PathValue("topic")), url.PathEscape(r.PathValue("partitions")))
	if acks := r.URL.Query().Get("acks"); acks != "" {
		target += "?acks=" + url.QueryEscape(acks)
	}
	status, body, err := p.post(r.Context(), target, nil)
	if err != nil {
		fail(w, http.StatusServiceUnavailable, fmt.Sprintf("Broker unavailable: %v", err))
		return
	}
	passThrough(w, status, body)
}

func (p *Producer) writeMessage(w http.ResponseWriter, r *http.Request) {
	if _, ok := p.currentUser(w, r); !ok {
		return
	}
	topic := r.PathValue("topic")
	raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 16<<20))
	if err != nil {
		fail(w, http.StatusBadRequest, "The message could not be read")
		return
	}
	var message map[string]any
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	if err := decoder.Decode(&message); err != nil || message == nil {
		fail(w, http.StatusUnprocessableEntity, "The message must be a JSON object")
		return
	}
	// Use key-based hashing to determine partition
	key, ok := keyText(message["key"])
	if !ok {
		fail(w, http.StatusBadRequest, "Key is required for partition selection")
		return
	}

	// While a leader is being replaced the write is tried again for up to
	// PRODUCER_RETRY_SECONDS, so the caller sees one slower write instead of an error.
	deadline := time.Now().Add(p.config.RetryFor)
	delay := 100 * time.Millisecond
	for attempt := 0; ; attempt++ {
		metadata, err := p.metadataFor(topic, attempt > 0) // after a failed attempt, read it from ZooKeeper again
		if errors.Is(err, zk.ErrNoNode) {
			fail(w, http.StatusNotFound, "Topic not found")
			return
		}
		if err != nil {
			fail(w, http.StatusServiceUnavailable, fmt.Sprintf("Error accessing ZooKeeper: %v", err))
			return
		}
		if len(metadata.Partitions) == 0 {
			fail(w, http.StatusNotFound, "Topic not found")
			return
		}
		partitionID := partitionOf(key, len(metadata.Partitions))
		leader := metadata.Partitions[strconv.Itoa(partitionID)].Leader

		var problem string
		if leader == nil {
			problem = fmt.Sprintf("Partition %d has no leader", partitionID)
		} else {
			// Write message to leader broker (the original bytes: no need to encode them again)
			target := fmt.Sprintf("http://%s:5000/write/%s/%d", *leader, url.PathEscape(topic), partitionID)
			status, body, err := p.post(r.Context(), target, raw)
			switch {
			case err != nil && neverReachedBroker(err):
				// Connection refused or host gone: the message certainly was not stored, so try again
				problem = fmt.Sprintf("Leader %s of partition %d is unreachable", *leader, partitionID)
			case err != nil:
				// The broker may have stored the message before the connection broke.
				// Sending it again could store it twice, so the caller decides.
				fail(w, http.StatusGatewayTimeout, fmt.Sprintf("No confirmation from %s; the message may or may not have been stored", *leader))
				return
			case status != http.StatusConflict && status != http.StatusServiceUnavailable:
				passThrough(w, status, body)
				return
			default:
				// 409: that broker is no longer the leader. 503: no leader yet. Nothing was stored.
				problem = fmt.Sprintf("Partition %d is changing leader", partitionID)
			}
		}

		if time.Now().Add(delay).After(deadline) {
			fail(w, http.StatusServiceUnavailable, problem)
			return
		}
		select {
		case <-time.After(delay):
		case <-r.Context().Done():
			return // the caller went away
		}
		if delay *= 2; delay > time.Second {
			delay = time.Second
		}
	}
}

func (p *Producer) deleteTopic(w http.ResponseWriter, r *http.Request) {
	if !p.adminUser(w, r) {
		return
	}
	topic := r.PathValue("topic")
	err := p.zkConn.Delete(topicPath(topic), -1)
	if errors.Is(err, zk.ErrNoNode) {
		fail(w, http.StatusNotFound, "Topic not found")
		return
	}
	if err != nil {
		fail(w, http.StatusServiceUnavailable, fmt.Sprintf("Error accessing ZooKeeper: %v", err))
		return
	}
	reply(w, http.StatusOK, map[string]string{"status": fmt.Sprintf("Topic %s deleted", topic)})
}

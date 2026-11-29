package main

import (
	"os"
	"strconv"
	"strings"
	"time"
)

// Config holds the settings read once during application startup.
type Config struct {
	ZooKeeperHost  string
	ListenAddr     string
	BrokerURL      string
	RequestTimeout time.Duration
	ConnectTimeout time.Duration
	RetryFor       time.Duration
	InternalToken  string
	AuthEnabled    bool
	AuthURL        string
	AuthCacheFor   time.Duration
}

func env(name, fallback string) string {
	if v := os.Getenv(name); v != "" {
		return v
	}
	return fallback
}

func envSeconds(name string, fallback float64) time.Duration {
	v, err := strconv.ParseFloat(env(name, ""), 64)
	if err != nil {
		v = fallback
	}
	return time.Duration(v * float64(time.Second))
}

func isOff(v string) bool {
	switch strings.ToLower(v) {
	case "0", "false", "no", "":
		return true
	}
	return false
}

func loadConfig() Config {
	return Config{
		ZooKeeperHost:  env("ZOOKEEPER_HOST", "zookeeper:2181"),
		ListenAddr:     env("LISTEN_ADDR", ":5000"),
		BrokerURL:      env("BROKER_URL", "http://broker:5000"), // any broker, for creating topics
		RequestTimeout: envSeconds("BROKER_REQUEST_TIMEOUT", 10),
		ConnectTimeout: envSeconds("BROKER_CONNECT_TIMEOUT", 2),
		RetryFor:       envSeconds("PRODUCER_RETRY_SECONDS", 15),
		InternalToken:  os.Getenv("INTERNAL_TOKEN"),
		AuthEnabled:    !isOff(env("AUTH_ENABLED", "1")),
		AuthURL:        env("AUTH_URL", "http://auth:7000"),
		AuthCacheFor:   envSeconds("AUTH_CACHE_SECONDS", 30),
	}
}

package main

import (
	"os"
	"strconv"
	"time"
)

// Config is read once by startup and supplied to the broker.
type Config struct {
	BrokerID       string
	ZooKeeperHost  string
	ListenAddr     string
	DataDir        string
	RequestTimeout time.Duration
	SessionTimeout time.Duration
	SegmentMax     int64
	RetentionHours float64
	RetentionEvery time.Duration
	RejoinEvery    time.Duration
	DefaultAcks    string
	BatchMessages  int
	InternalToken  string
}

var validAcks = map[string]bool{"all": true, "majority": true, "leader": true}

func env(name, fallback string) string {
	if v := os.Getenv(name); v != "" {
		return v
	}
	return fallback
}

func envFloat(name string, fallback float64) float64 {
	v, err := strconv.ParseFloat(os.Getenv(name), 64)
	if err != nil {
		return fallback
	}
	return v
}

func seconds(v float64) time.Duration { return time.Duration(v * float64(time.Second)) }

func loadConfig() Config {
	return Config{
		BrokerID:       env("HOSTNAME", "localhost"),
		ZooKeeperHost:  env("ZOOKEEPER_HOST", "zookeeper:2181"),
		ListenAddr:     env("LISTEN_ADDR", ":5000"),
		DataDir:        env("BROKER_DATA_DIR", "./data"),
		RequestTimeout: seconds(envFloat("BROKER_REQUEST_TIMEOUT", 5)),
		SessionTimeout: seconds(envFloat("ZOOKEEPER_SESSION_TIMEOUT", 4)),
		SegmentMax:     int64(envFloat("SEGMENT_MAX_MESSAGES", 1000)),
		RetentionHours: envFloat("RETENTION_HOURS", 720),
		RetentionEvery: seconds(envFloat("RETENTION_CHECK_SECONDS", 60)),
		RejoinEvery:    seconds(envFloat("REJOIN_CHECK_SECONDS", 10)),
		DefaultAcks:    env("DEFAULT_ACKS", "all"),
		BatchMessages:  int(envFloat("REPLICATION_BATCH_MESSAGES", 500)),
		InternalToken:  os.Getenv("INTERNAL_TOKEN"),
	}
}

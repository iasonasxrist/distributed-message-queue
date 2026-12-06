// Producer, Go implementation.
//
// Same public API and behaviour as producer/producer.py, so either can stand in
// for the other:
//
//	POST   /create_topic/{topic}/{partitions}[?acks=all|majority|leader]   (admin)
//	POST   /write/{topic}                                                  (any user)
//	DELETE /delete_topic/{topic}                                           (admin)
//
// It picks the partition from the message key, forwards the message to that
// partition's leader, and retries while the partition changes leader, but only
// when the message certainly was not stored.
package main

import (
	"fmt"
	"log"
	"net"
	"net/http"
	"strings"
	"time"

	"github.com/go-zookeeper/zk"
)

// run assembles dependencies and releases them when the server returns.
func run() error {
	config := loadConfig()
	conn, _, err := zk.Connect(strings.Split(config.ZooKeeperHost, ","), 10*time.Second, zk.WithLogInfo(false))
	if err != nil {
		return fmt.Errorf("cannot connect to ZooKeeper at %s: %w", config.ZooKeeperHost, err)
	}
	defer conn.Close()

	client := &http.Client{
		Timeout: config.RequestTimeout,
		Transport: &http.Transport{
			DialContext:         (&net.Dialer{Timeout: config.ConnectTimeout, KeepAlive: 30 * time.Second}).DialContext,
			MaxIdleConns:        512,
			MaxIdleConnsPerHost: 256,
			IdleConnTimeout:     90 * time.Second,
		},
	}
	defer client.CloseIdleConnections()

	producer := NewProducer(config, conn, client)
	log.Printf("Go producer listening on %s (sign-in %v)", config.ListenAddr, config.AuthEnabled)
	return http.ListenAndServe(config.ListenAddr, producer.Handler())
}

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

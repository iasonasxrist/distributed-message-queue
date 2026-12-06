// Broker, Go implementation.
//
// Same HTTP API, same files on disk and same ZooKeeper data as broker/broker.py,
// so the producer, consumer and console cannot tell which one is running:
//
//	POST /create_topic/{topic}/{partitions}[?acks=]
//	POST /write/{topic}/{partition}              leader: store, then copy to followers
//	POST /replicate/{topic}/{partition}          follower: store what the leader sends
//	GET  /read/{topic}/{partition}[/offset/{n}]
//	GET  /offsets/{topic}/{partition}
//
// Startup assembles dependencies here. broker.go holds HTTP handlers, config.go
// the settings, and helpers.go shared pure functions. cluster.go holds everything
// that involves ZooKeeper (membership, elections, rejoining, retention) and
// log.go the partition log.
package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net"
	"net/http"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/go-zookeeper/zk"
)

// run assembles the broker and owns the HTTP client and ZooKeeper connection.
func run() error {
	config := loadConfig()
	if !validAcks[config.DefaultAcks] {
		return fmt.Errorf("DEFAULT_ACKS must be one of all, majority, leader (got %q)", config.DefaultAcks)
	}
	conn, events, err := zk.Connect(strings.Split(config.ZooKeeperHost, ","), config.SessionTimeout, zk.WithLogInfo(false))
	if err != nil {
		return fmt.Errorf("cannot connect to ZooKeeper at %s: %w", config.ZooKeeperHost, err)
	}
	defer conn.Close()
	// Connect is asynchronous. Wait for a session before registration uses it.
	ready := time.NewTimer(30 * time.Second)
	defer ready.Stop()
	for conn.State() != zk.StateHasSession {
		select {
		case _, open := <-events:
			if !open {
				return errors.New("ZooKeeper connection closed before startup completed")
			}
		case <-ready.C:
			return errors.New("timed out waiting for a ZooKeeper session")
		}
	}
	client := &http.Client{
		Timeout: config.RequestTimeout,
		Transport: &http.Transport{
			DialContext:         (&net.Dialer{Timeout: config.RequestTimeout, KeepAlive: 30 * time.Second}).DialContext,
			MaxIdleConns:        512,
			MaxIdleConnsPerHost: 256,
			IdleConnTimeout:     90 * time.Second,
		},
	}
	defer client.CloseIdleConnections()

	broker := NewBroker(config, conn, client)
	if err := broker.joinCluster(events); err != nil {
		return err
	}
	server := &http.Server{Addr: config.ListenAddr, Handler: broker.Handler()}
	stop, cancel := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer cancel()
	go func() {
		<-stop.Done()
		conn.Close()
		// Allow writes in flight to get a clean response while leadership changes.
		time.Sleep(300 * time.Millisecond)
		ctx, done := context.WithTimeout(context.Background(), 5*time.Second)
		defer done()
		server.Shutdown(ctx)
	}()
	log.Printf("Go broker %s listening on %s", config.BrokerID, config.ListenAddr)
	if err := server.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

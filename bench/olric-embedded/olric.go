package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"strconv"
	"time"

	"github.com/olric-data/olric"
	"github.com/olric-data/olric/config"
)

const (
	loopback        = "127.0.0.1"
	startTimeout    = 30 * time.Second
	shutdownTimeout = 10 * time.Second
	// portAttempts bounds the search for a port free for both TCP and UDP.
	portAttempts = 16
)

// olricStore is a DMap of an Olric node embedded in this process.
type olricStore struct {
	db *olric.Olric
	dm olric.DMap
}

// startOlric starts a single embedded Olric node on free loopback ports and
// waits until it accepts operations.
func startOlric() (*olricStore, error) {
	serverPort, gossipPort, err := freePorts(net.ListenPacket)
	if err != nil {
		return nil, fmt.Errorf("find free ports: %w", err)
	}
	c := config.New("local")
	c.BindAddr = loopback
	c.BindPort = serverPort
	c.MemberlistConfig.BindAddr = loopback
	c.MemberlistConfig.BindPort = gossipPort
	c.MemberlistConfig.AdvertisePort = gossipPort
	c.Logger = log.New(io.Discard, "", 0)
	c.LogLevel = config.LogLevelError
	ready := make(chan struct{})
	c.Started = func() { close(ready) }

	db, err := olric.New(c)
	if err != nil {
		return nil, fmt.Errorf("create olric: %w", err)
	}
	s := &olricStore{db: db}
	failed := make(chan error, 1)
	go func() { failed <- db.Start() }()

	select {
	case <-ready:
	case err = <-failed:
		err = fmt.Errorf("start olric: %w", err)
	case <-time.After(startTimeout):
		err = fmt.Errorf("olric is not ready after %s", startTimeout)
	}
	if err == nil {
		s.dm, err = db.NewEmbeddedClient().NewDMap("bench")
	}
	if err != nil {
		return nil, errors.Join(err, s.shutdown())
	}
	return s, nil
}

// read gets a key and its value bytes. Olric hands the value out as a view of
// its storage, so the value is not copied.
func (s *olricStore) read(ctx context.Context, key string) (bool, error) {
	_, hit, err := s.value(ctx, key)
	return hit, err
}

// value is the bytes Olric holds under key, and whether the key is there. The
// slice aliases Olric's storage and is not to be written to.
func (s *olricStore) value(ctx context.Context, key string) ([]byte, bool, error) {
	response, err := s.dm.Get(ctx, key)
	if errors.Is(err, olric.ErrKeyNotFound) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	value, err := response.Byte()
	if err != nil {
		return nil, false, err
	}
	return value, true, nil
}

// write puts a value under a key.
func (s *olricStore) write(ctx context.Context, key string, value []byte) error {
	return s.dm.Put(ctx, key, value)
}

// shutdown stops the node.
func (s *olricStore) shutdown() error {
	ctx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer cancel()
	if err := s.db.Shutdown(ctx); err != nil {
		return fmt.Errorf("shut olric down: %w", err)
	}
	return nil
}

// packetListener opens a datagram socket, as net.ListenPacket does.
type packetListener func(network, address string) (net.PacketConn, error)

// freePorts picks two distinct loopback ports that are free at the time of the
// call: server for TCP, and gossip for both TCP and UDP, which memberlist binds.
func freePorts(listenPacket packetListener) (server, gossip int, err error) {
	// Every probe stays open until both ports are picked, so no port repeats.
	var probes []io.Closer
	defer func() {
		for _, probe := range probes {
			_ = probe.Close()
		}
	}()
	listenTCP := func() (int, error) {
		listener, err := net.Listen("tcp", net.JoinHostPort(loopback, "0"))
		if err != nil {
			return 0, err
		}
		probes = append(probes, listener)
		return listener.Addr().(*net.TCPAddr).Port, nil
	}
	for attempt := 1; ; attempt++ {
		port, err := listenTCP()
		if err != nil {
			return 0, 0, err
		}
		packet, err := listenPacket("udp", net.JoinHostPort(loopback, strconv.Itoa(port)))
		if err == nil {
			probes = append(probes, packet)
			gossip = port
			break
		}
		if attempt == portAttempts {
			return 0, 0, fmt.Errorf("no port is free for TCP and UDP after %d tries: %w", attempt, err)
		}
	}
	server, err = listenTCP()
	if err != nil {
		return 0, 0, err
	}
	return server, gossip, nil
}

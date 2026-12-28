package main

import (
	"bytes"
	"context"
	"errors"
	"net"
	"slices"
	"strconv"
	"testing"
)

func TestOlricStoreReadsWhatItWritesAndShutsDown(t *testing.T) {
	s, err := startOlric()
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if hit, err := s.read(ctx, "absent"); hit || err != nil {
		t.Errorf("read of a missing key = %t, %v", hit, err)
	}
	if err := s.write(ctx, keyFor(1), valueFor(1, 8)); err != nil {
		t.Errorf("write: %v", err)
	}
	if hit, err := s.read(ctx, keyFor(1)); !hit || err != nil {
		t.Errorf("read = %t, %v", hit, err)
	}
	if err := s.shutdown(); err != nil {
		t.Errorf("shutdown: %v", err)
	}
}

func TestOlricStoreValueIsAViewOfOlricsStorage(t *testing.T) {
	s, err := startOlric()
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := s.shutdown(); err != nil {
			t.Errorf("shutdown: %v", err)
		}
	}()
	ctx := context.Background()
	if value, hit, err := s.value(ctx, "absent"); value != nil || hit || err != nil {
		t.Errorf("value of a missing key = %v, %t, %v", value, hit, err)
	}
	want := valueFor(1, 64)
	if err := s.write(ctx, keyFor(1), want); err != nil {
		t.Fatal(err)
	}
	first, hit, err := s.value(ctx, keyFor(1))
	if !hit || err != nil || !bytes.Equal(first, want) {
		t.Fatalf("value = %v, %t, %v", first, hit, err)
	}
	second, hit, err := s.value(ctx, keyFor(1))
	if !hit || err != nil || !bytes.Equal(second, want) {
		t.Fatalf("value = %v, %t, %v", second, hit, err)
	}
	// Two reads share one backing array: a read copies nothing.
	if &first[0] != &second[0] {
		t.Error("two reads of one key return separate copies")
	}
}

func TestFreePortsAreFreeForWhatBindsThem(t *testing.T) {
	server, gossip, err := freePorts(net.ListenPacket)
	if err != nil {
		t.Fatal(err)
	}
	if server <= 0 || gossip <= 0 || server == gossip {
		t.Fatalf("server %d, gossip %d", server, gossip)
	}
	for _, port := range []int{server, gossip} {
		listener, err := net.Listen("tcp", net.JoinHostPort(loopback, strconv.Itoa(port)))
		if err != nil {
			t.Fatal(err)
		}
		defer listener.Close()
	}
	packet, err := net.ListenPacket("udp", net.JoinHostPort(loopback, strconv.Itoa(gossip)))
	if err != nil {
		t.Fatal(err)
	}
	defer packet.Close()
}

func TestFreePortsTriesAnotherPortWhenUDPIsTaken(t *testing.T) {
	var tried []string
	var flaky packetListener = func(network, address string) (net.PacketConn, error) {
		tried = append(tried, address)
		if len(tried) < 3 {
			return nil, errFake
		}
		return net.ListenPacket(network, address)
	}
	_, gossip, err := freePorts(flaky)
	if err != nil {
		t.Fatal(err)
	}
	if len(tried) != 3 || tried[2] != net.JoinHostPort(loopback, strconv.Itoa(gossip)) {
		t.Errorf("gossip %d after %q", gossip, tried)
	}
	slices.Sort(tried)
	if len(slices.Compact(tried)) != 3 {
		t.Errorf("a port is tried twice: %q", tried)
	}
}

func TestFreePortsGivesUpAfterItsAttempts(t *testing.T) {
	tries := 0
	_, _, err := freePorts(func(string, string) (net.PacketConn, error) {
		tries++
		return nil, errFake
	})
	if !errors.Is(err, errFake) || tries != portAttempts {
		t.Errorf("%d tries, %v", tries, err)
	}
}

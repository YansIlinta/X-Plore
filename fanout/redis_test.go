package fanout

import (
	"testing"
)

func TestRedisSubchannelsStableAcrossBootAndIsolated(t *testing.T) {
	transport, err := NewRedisTransport(RedisOptions{Addr: "127.0.0.1:1", Environment: "test", Subchannels: 8})
	if err != nil {
		t.Fatal(err)
	}
	defer transport.Close()
	target := Target{EdgeID: "edge", EdgeBoot: "before", Lane: 2}
	channel := transport.Channel("room", target)
	target.EdgeBoot = "after"
	if got := transport.Channel("room", target); got != channel {
		t.Fatalf("restart changed stable group: %s != %s", got, channel)
	}
	if transport.Channel("another-room", target) == channel {
		t.Fatal("room channels collided")
	}
	other, err := NewRedisTransport(RedisOptions{Addr: "127.0.0.1:1", Environment: "another-env", Subchannels: 8})
	if err != nil {
		t.Fatal(err)
	}
	defer other.Close()
	if other.Channel("room", target) == channel {
		t.Fatal("environment channels collided")
	}
	defaultGroups, err := NewRedisTransport(RedisOptions{Addr: "127.0.0.1:1", Environment: "test"})
	if err != nil {
		t.Fatal(err)
	}
	defer defaultGroups.Close()
	if got := defaultGroups.Channel("room", target); got != RedisChannel("test", "room", "0") {
		t.Fatalf("default subchannel=%s", got)
	}
}

func TestRedisOptionsRejectInvalidExternalConfig(t *testing.T) {
	for _, options := range []RedisOptions{{}, {Addr: "127.0.0.1:1"}, {Addr: "127.0.0.1:1", Environment: "test", Subchannels: -1}} {
		if transport, err := NewRedisTransport(options); err == nil {
			transport.Close()
			t.Fatalf("accepted invalid options: %+v", options)
		}
	}
}

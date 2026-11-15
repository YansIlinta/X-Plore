package fanout

import (
	"context"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/YansIlinta/X-Plore/api"
)

func integrationRedis(t *testing.T, sharded bool, groups int) *RedisTransport {
	t.Helper()
	addr := os.Getenv("XPLORE_REDIS_ADDR")
	if addr == "" {
		t.Skip("XPLORE_REDIS_ADDR required for real Redis integration")
	}
	transport, err := NewRedisTransport(RedisOptions{Addr: addr, Environment: fmt.Sprintf("fanout-test-%d", time.Now().UnixNano()), Sharded: sharded, Subchannels: groups})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { transport.Close() })
	return transport
}

func TestRedisIntegrationBroadcastAllSubchannels(t *testing.T) {
	for _, sharded := range []bool{false, true} {
		t.Run(fmt.Sprintf("sharded=%t", sharded), func(t *testing.T) {
			transport := integrationRedis(t, sharded, 3)
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			groups := map[string]Target{}
			for n := 0; n < 100 && len(groups) < 3; n++ {
				target := Target{EdgeID: fmt.Sprintf("edge-%d", n), EdgeBoot: "boot"}
				groups[transport.Channel("r", target)] = target
			}
			if len(groups) != 3 {
				t.Fatalf("found subchannels=%d", len(groups))
			}
			var streams []Stream
			for _, target := range groups {
				stream, err := transport.Open(ctx, OpenRequest{Room: "r", ViewEpoch: 10, Targets: []Target{target}, CreditBytes: 4096})
				if err != nil {
					t.Fatal(err)
				}
				defer stream.Close()
				streams = append(streams, stream)
			}
			for _, event := range []api.Event{httpEvent(10, 0), httpEvent(1001, 10), httpEvent(1002, 1001)} {
				if err := transport.Publish(ctx, event); err != nil {
					t.Fatal(err)
				}
				for _, stream := range streams {
					delivery, err := stream.Recv(ctx)
					if err != nil || delivery.Event.Seq != event.Seq || delivery.Event.PrevSeq != event.PrevSeq {
						t.Fatalf("delivery=%+v err=%v", delivery, err)
					}
					if err := stream.Grant(DeliveryBytes(delivery)); err != nil {
						t.Fatal(err)
					}
				}
			}
			if err := streams[0].Grant(1); err == nil {
				t.Fatal("accepted grant above budget")
			}
			t.Log("real Redis subchannels=3 accepted=3 delivered=9 ordering_violations=0 duplicate_violations=0")
		})
	}
}

func TestRedisIntegrationGapCreditCancelAndClose(t *testing.T) {
	transport := integrationRedis(t, false, 1)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	open := func(credit uint64) Stream {
		t.Helper()
		stream, err := transport.Open(ctx, OpenRequest{Room: "r", ViewEpoch: 10, Targets: []Target{{EdgeID: "edge", EdgeBoot: "boot"}}, CreditBytes: credit})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { stream.Close() })
		return stream
	}
	gap, credit := open(4096), open(1)
	if err := transport.Publish(ctx, httpEvent(2, 1)); err != nil {
		t.Fatal(err)
	}
	for _, stream := range []Stream{gap, credit} {
		_, err := stream.Recv(ctx)
		var status *api.StatusError
		if !errors.As(err, &status) || status.Code != api.CodeNeedReplay {
			t.Fatalf("gap error=%v", err)
		}
	}
	credit = open(1)
	if err := transport.Publish(ctx, httpEvent(1, 0)); err != nil {
		t.Fatal(err)
	}
	_, err := credit.Recv(ctx)
	var status *api.StatusError
	if !errors.As(err, &status) || status.Code != api.CodeNeedReplay {
		t.Fatalf("credit error=%v", err)
	}
	duplicate := open(4096)
	for _, event := range []api.Event{httpEvent(1, 0), httpEvent(1, 0), httpEvent(2, 1)} {
		if err := transport.Publish(ctx, event); err != nil {
			t.Fatal(err)
		}
	}
	for _, want := range []uint64{1, 2} {
		delivery, err := duplicate.Recv(ctx)
		if err != nil || delivery.Event.Seq != want {
			t.Fatalf("duplicate suppression delivery=%+v err=%v", delivery, err)
		}
	}
	for _, closeExplicitly := range []bool{false, true} {
		stream := open(4096)
		recvCtx, stop := context.WithCancel(ctx)
		done := make(chan error, 1)
		go func() { _, err := stream.Recv(recvCtx); done <- err }()
		if closeExplicitly {
			if err := stream.Close(); err != nil {
				t.Fatal(err)
			}
		} else {
			stop()
		}
		select {
		case err := <-done:
			if err == nil {
				t.Fatal("closed idle Recv succeeded")
			}
		case <-time.After(time.Second):
			t.Fatal("idle Recv leaked after cancellation/close")
		}
		stop()
	}
}

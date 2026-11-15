package edge

import (
	"fmt"
	"math/rand"
	"reflect"
	"sort"
	"sync"
	"testing"
)

func subscriptionImplementations(t *testing.T, test func(*testing.T, SubscriptionIndex)) {
	t.Helper()
	for _, impl := range []string{"gomap", "hotring"} {
		t.Run(impl, func(t *testing.T) {
			idx, err := NewSubscriptionIndex(impl, 4)
			if err != nil {
				t.Fatal(err)
			}
			test(t, idx)
		})
	}
}

func TestSubscriptionIndexContract(t *testing.T) {
	subscriptionImplementations(t, func(t *testing.T, idx SubscriptionIndex) {
		a, b := &Connection{UID: "same"}, &Connection{UID: "same"}
		idx.Remove("absent", a)
		if len(idx.Snapshot("absent")) != 0 || len(idx.Rooms(a)) != 0 {
			t.Fatal("absent room or connection has members")
		}
		idx.Add("r", a)
		idx.Add("r", a)
		idx.Add("r", b)
		idx.Add("other", a)
		snapshot := idx.Snapshot("r")
		if len(snapshot) != 2 || len(idx.Rooms(a)) != 2 {
			t.Fatal("duplicate add, connection identity or reverse index failed")
		}
		snapshot[0] = nil
		for _, c := range idx.Snapshot("r") {
			if c == nil {
				t.Fatal("snapshot aliases index storage")
			}
		}
		rooms := idx.Rooms(a)
		rooms[0] = "tampered"
		for _, room := range idx.Rooms(a) {
			if room == "tampered" {
				t.Fatal("reverse snapshot aliases index storage")
			}
		}
		before := idx.Snapshot("r")
		idx.Remove("r", a)
		idx.Remove("r", a)
		if got := idx.Snapshot("r"); len(got) != 1 || got[0] != b || len(before) != 2 {
			t.Fatal("removal affected another connection or an earlier snapshot")
		}
		idx.Remove("other", a)
		idx.Remove("r", b)
		if len(idx.Rooms(a)) != 0 || len(idx.Rooms(b)) != 0 || len(idx.Snapshot("r")) != 0 {
			t.Fatal("complete removal leaked members")
		}
	})
}

func TestSubscriptionIndexRandomOracle(t *testing.T) {
	const seed, operations = 504, 3000
	subscriptionImplementations(t, func(t *testing.T, idx SubscriptionIndex) {
		rng := rand.New(rand.NewSource(seed))
		connections := make([]*Connection, 8)
		for j := range connections {
			connections[j] = &Connection{UID: fmt.Sprint(j % 2)}
		}
		oracle := make(map[string]map[*Connection]bool)
		for op := 0; op < operations; op++ {
			room := fmt.Sprintf("room-%02d", rng.Intn(24))
			c := connections[rng.Intn(len(connections))]
			if rng.Intn(2) == 0 {
				idx.Add(room, c)
				if oracle[room] == nil {
					oracle[room] = make(map[*Connection]bool)
				}
				oracle[room][c] = true
			} else {
				idx.Remove(room, c)
				delete(oracle[room], c)
			}
			got := idx.Snapshot(room)
			if len(got) != len(oracle[room]) {
				t.Fatalf("seed=%d op=%d room=%s got=%d want=%d", seed, op, room, len(got), len(oracle[room]))
			}
			seen := make(map[*Connection]bool)
			for _, member := range got {
				if !oracle[room][member] || seen[member] {
					t.Fatalf("seed=%d op=%d unexpected or duplicate member", seed, op)
				}
				seen[member] = true
			}
			wantRooms := make([]string, 0)
			for name, members := range oracle {
				if members[c] {
					wantRooms = append(wantRooms, name)
				}
			}
			gotRooms := idx.Rooms(c)
			sort.Strings(wantRooms)
			sort.Strings(gotRooms)
			if !reflect.DeepEqual(gotRooms, wantRooms) {
				t.Fatalf("seed=%d op=%d reverse got=%v want=%v", seed, op, gotRooms, wantRooms)
			}
		}
	})
}

func TestSubscriptionIndexConcurrentMutationAndSampling(t *testing.T) {
	subscriptionImplementations(t, func(t *testing.T, idx SubscriptionIndex) {
		shared := &Connection{UID: "same"}
		anchor := &Connection{UID: "same"}
		for room := 0; room < 16; room++ {
			idx.Add(fmt.Sprint(room), anchor)
		}
		for round := 0; round < 12; round++ {
			var wg sync.WaitGroup
			for worker := 0; worker < 8; worker++ {
				wg.Add(1)
				go func(worker int) {
					defer wg.Done()
					for op := 0; op < 160; op++ {
						room := fmt.Sprint((op + worker) % 16)
						if (op+worker)%3 == 0 {
							idx.Remove(room, shared)
						} else {
							idx.Add(room, shared)
						}
						idx.Snapshot(room)
						idx.Rooms(shared)
						// 房间反复创建/清空覆盖采样期间节点脱链。
						idx.Add("ephemeral", shared)
						idx.Snapshot("ephemeral")
						idx.Remove("ephemeral", shared)
					}
				}(worker)
			}
			wg.Wait()
			for _, c := range []*Connection{shared, anchor} {
				reverse := make(map[string]bool)
				for _, room := range idx.Rooms(c) {
					reverse[room] = true
				}
				for j := 0; j < 17; j++ {
					room := fmt.Sprint(j)
					if j == 16 {
						room = "ephemeral"
					}
					found := false
					for _, member := range idx.Snapshot(room) {
						found = found || member == c
					}
					if found != reverse[room] {
						t.Fatalf("round=%d room=%s forward=%v reverse=%v", round, room, found, reverse[room])
					}
				}
			}
		}
	})
}

func TestSubscriptionIndexFactory(t *testing.T) {
	idx, err := NewSubscriptionIndex("", 1)
	if _, ok := idx.(*mapIndex); err != nil || !ok {
		t.Fatalf("default=%T err=%v", idx, err)
	}
	for _, impl := range []string{"", "gomap", "hotring", "unknown"} {
		for _, buckets := range []int{0, -1} {
			if _, err := NewSubscriptionIndex(impl, buckets); err == nil {
				t.Fatalf("accepted impl=%q buckets=%d", impl, buckets)
			}
		}
	}
	if _, err := NewSubscriptionIndex("unknown", 1); err == nil {
		t.Fatal("accepted unknown implementation")
	}
}

package config

import (
	"bytes"
	"encoding/json"
	"errors"
	"math"
	"os"
	"strings"
	"testing"

	"github.com/YansIlinta/X-Plore/api"
)

func requireCode(t *testing.T, err error, code api.Code) {
	t.Helper()
	var status *api.StatusError
	if !errors.As(err, &status) || status.Code != code {
		t.Fatalf("got %v; want %s", err, code)
	}
}

func TestMemoryRoundTrip(t *testing.T) {
	c := Memory()
	b, err := json.Marshal(c)
	if err != nil {
		t.Fatal(err)
	}
	got, err := Load(bytes.NewReader(b))
	if err != nil {
		t.Fatal(err)
	}
	if got != c {
		t.Fatal("configuration changed")
	}
	if err = CheckCapabilities(got); err != nil {
		t.Fatal(err)
	}
	if !bytes.Contains(b, []byte(`"host_bytes":"268435456"`)) {
		t.Fatal("uint64 budget not encoded as string")
	}
}
func TestLoadRejectsInput(t *testing.T) {
	b, _ := json.Marshal(Memory())
	for name, input := range map[string]string{
		"unknown field":   strings.Replace(string(b), `"schema":1`, `"unknown":1,"schema":1`, 1),
		"unknown enum":    strings.Replace(string(b), `"planner":"memory"`, `"planner":"imaginary"`, 1),
		"numeric uint64":  strings.Replace(string(b), `"host_bytes":"268435456"`, `"host_bytes":268435456`, 1),
		"overflow uint64": strings.Replace(string(b), `"host_bytes":"268435456"`, `"host_bytes":"18446744073709551616"`, 1),
		"missing bool":    strings.Replace(string(b), `"head_move":false,`, "", 1),
		"missing struct":  strings.Replace(string(b), `"cache":{"backend":"memory"},`, "", 1),
		"null bool":       strings.Replace(string(b), `"head_move":false`, `"head_move":null`, 1),
		"null budget":     strings.Replace(string(b), `"host_bytes":"268435456"`, `"host_bytes":null`, 1),
		"null struct":     strings.Replace(string(b), `"cache":{"backend":"memory"}`, `"cache":null`, 1),
		"leading zero":    strings.Replace(string(b), `"like_flush_ms":"1000"`, `"like_flush_ms":"01000"`, 1),
		"plus sign":       strings.Replace(string(b), `"like_flush_ms":"1000"`, `"like_flush_ms":"+1000"`, 1),
		"negative uint":   strings.Replace(string(b), `"like_flush_ms":"1000"`, `"like_flush_ms":"-1"`, 1),
		"trailing JSON":   string(b) + ` {}`,
	} {
		t.Run(name, func(t *testing.T) {
			_, err := Load(strings.NewReader(input))
			requireCode(t, err, api.CodeInvalidConfig)
		})
	}
}
func TestDefaultIsPlanOnly(t *testing.T) {
	c := Default()
	if c.Fanout.Transport != "redis_pubsub" || c.Fanout.RedisSubchannels != 1 || c.Archive.Store != "mysql" || c.Counters.Backend != "redis" {
		t.Fatal("planning defaults changed")
	}
	if err := Validate(c); err != nil {
		t.Fatal(err)
	}
	requireCode(t, CheckCapabilities(c), api.CodeUnsupported)
}
func TestMissingAdapters(t *testing.T) {
	cases := map[string]func(*Config){
		"direct tree":      func(c *Config) { c.Fanout.Transport = "direct_tree"; c.Fanout.Overlay = "explicit_tree" },
		"online room move": func(c *Config) { c.Raft.OnlineRoomMove = true },
		"pipeline":         func(c *Config) { c.Raft.Pipeline = 2 },
		"SFAR":             func(c *Config) { c.Fanout.Planner = "sfar" },
	}
	for name, change := range cases {
		t.Run(name, func(t *testing.T) {
			c := Memory()
			change(&c)
			if err := Validate(c); err != nil {
				t.Fatal(err)
			}
			requireCode(t, CheckCapabilities(c), api.CodeUnsupported)
		})
	}
}
func TestInvalidCombinations(t *testing.T) {
	cases := map[string]func(*Config){
		"zero Redis subchannels": func(c *Config) { c.Fanout.RedisSubchannels = 0 },
		"overlay on Redis":       func(c *Config) { c.Fanout.Transport = "redis_pubsub"; c.Fanout.Overlay = "plumtree" },
		"topology on Redis": func(c *Config) {
			c.Fanout.Transport = "redis_pubsub"
			c.Fanout.Planner = "sfar"
			c.Fanout.CompareTopology = true
		},
		"Kafka shared group":   func(c *Config) { c.Fanout.Transport = "kafka"; c.Fanout.Subscription = "shared_consumer_group" },
		"Streams shared group": func(c *Config) { c.Fanout.Transport = "redis_streams"; c.Fanout.Subscription = "shared_consumer_group" },
		"Kafka partition":      func(c *Config) { c.Fanout.Transport = "kafka"; c.Fanout.RoomPartitionFixed = false },
		"lease guarantees":     func(c *Config) { c.Raft.ReadMode = "lease" },
		"fake in real":         func(c *Config) { c.Profile = "lab16g_real"; c.GuaranteeProfile = "durable_barrier" },
		"memory budget":        func(c *Config) { c.Resources.Memory.RoomBytes = c.Resources.Memory.HostBytes },
		"disk budget": func(c *Config) {
			c.Resources.Disk.RaftBytes = c.Resources.Disk.HostBytes
			c.Resources.Disk.ArchiveBytes = 1
		},
		"overflow budget": func(c *Config) {
			c.Resources.Memory.HostBytes = math.MaxUint64
			c.Resources.Memory.RoomBytes = math.MaxUint64
		},
		"negative penalty":    func(c *Config) { c.SFAR.ChurnPenalty = -1 },
		"pipeline enum":       func(c *Config) { c.Raft.Pipeline = 3 },
		"gossip missing mode": func(c *Config) { c.Heat.Transport = "gossip" },
	}
	for name, change := range cases {
		t.Run(name, func(t *testing.T) {
			c := Memory()
			change(&c)
			requireCode(t, Validate(c), api.CodeInvalidConfig)
			requireCode(t, CheckCapabilities(c), api.CodeInvalidConfig)
		})
	}
}
func TestLeaseProfileExplicitButNotImplemented(t *testing.T) {
	c := Default()
	c.GuaranteeProfile = "bounded_clock_lease"
	c.Raft.ReadMode = "lease"
	c.Raft.LeaseMaxClockDriftMS = 10
	c.Raft.LeaseMaxPauseMS = 100
	if err := Validate(c); err != nil {
		t.Fatal(err)
	}
	requireCode(t, CheckCapabilities(c), api.CodeUnsupported)
}
func TestEmbeddedContracts(t *testing.T) {
	for name, b := range map[string][]byte{"schema": SchemaJSON(), "capabilities": CapabilitiesJSON()} {
		if !json.Valid(b) {
			t.Errorf("invalid %s JSON", name)
		}
	}
	var table struct {
		Fields               []CapabilityField `json:"fields"`
		FirstLiveAlternative string            `json:"first_live_alternative"`
	}
	if err := json.Unmarshal(CapabilitiesJSON(), &table); err != nil {
		t.Fatal(err)
	}
	if table.FirstLiveAlternative != "direct" {
		t.Fatal("direct baseline missing")
	}
	for _, f := range table.Fields {
		if f.Key == "counters.backend" {
			if f.Options["local"].State != "available_fake" || f.Options["redis"].State != "available_lab" {
				t.Fatal("counter capability overclaim")
			}
		}
	}
}

func TestMemoryFixture(t *testing.T) {
	f, err := os.Open("testdata/memory.json")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	c, err := Load(f)
	if err != nil {
		t.Fatal(err)
	}
	if c != Memory() {
		t.Fatal("memory fixture differs from Memory()")
	}
	if err := CheckCapabilities(c); err != nil {
		t.Fatal(err)
	}
}

func TestRedisComponentsAvailable(t *testing.T) {
	c := Memory()
	c.Fanout.Transport = "redis_pubsub"
	c.Fanout.RedisSharded = true
	c.Fanout.RedisSubchannels = 3
	c.Counters.Backend = "redis"
	if err := CheckCapabilities(c); err != nil {
		t.Fatal(err)
	}
}

func TestDefaultPlanFixture(t *testing.T) {
	f, err := os.Open("../deploy/lab16g/config.plan.json")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	c, err := Load(f)
	if err != nil {
		t.Fatal(err)
	}
	if c != Default() {
		t.Fatal("lab16g plan differs from Default()")
	}
}

func TestIndexSelections(t *testing.T) {
	if Default().Index.Impl != "gomap" || Memory().Index.Impl != "gomap" {
		t.Fatal("default index must remain gomap")
	}
	for _, impl := range []string{"gomap", "hotring"} {
		t.Run(impl, func(t *testing.T) {
			c := Memory()
			c.Index.Impl = impl
			data, err := json.Marshal(c)
			if err != nil {
				t.Fatal(err)
			}
			got, err := Load(bytes.NewReader(data))
			if err != nil || got != c {
				t.Fatalf("index configuration did not round trip: got=%+v err=%v", got.Index, err)
			}
			if err := CheckCapabilities(got); err != nil {
				t.Fatal(err)
			}
			c.Archive.Store = "undecided"
			requireCode(t, CheckCapabilities(c), api.CodeUnsupported)
		})
	}
}

func TestIndexLoadRejectsInvalidInput(t *testing.T) {
	data, err := json.Marshal(Memory())
	if err != nil {
		t.Fatal(err)
	}
	for name, replacement := range map[string]string{
		"unknown":       `"index":{"impl":"other"},`,
		"empty":         `"index":{"impl":""},`,
		"missing index": "",
		"missing impl":  `"index":{},`,
		"null index":    `"index":null,`,
		"null impl":     `"index":{"impl":null},`,
		"unknown field": `"index":{"impl":"gomap","other":true},`,
	} {
		t.Run(name, func(t *testing.T) {
			input := strings.Replace(string(data), `"index":{"impl":"gomap"},`, replacement, 1)
			_, err := Load(strings.NewReader(input))
			requireCode(t, err, api.CodeInvalidConfig)
		})
	}
}

func TestArchiveAdapterCapabilities(t *testing.T) {
	for _, store := range []string{"mysql", "postgres"} {
		c := Memory()
		c.Archive.MQ, c.Archive.Store = "kafka", store
		if err := CheckCapabilities(c); err != nil {
			t.Fatal(err)
		}
	}
}

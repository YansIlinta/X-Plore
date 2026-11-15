// Package config 描述候选配置；通过结构校验不代表运行时适配器已经交付。
package config

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"reflect"
	"regexp"
	"strings"

	"github.com/YansIlinta/X-Plore/api"
)

type Config struct {
	Schema           int        `json:"schema"`
	Profile          string     `json:"profile"`
	GuaranteeProfile string     `json:"guarantee_profile"`
	Fanout           Fanout     `json:"fanout"`
	Index            Index      `json:"index"`
	SFAR             SFAR       `json:"sfar"`
	Cache            Cache      `json:"cache"`
	Heat             Heat       `json:"heat"`
	Membership       Membership `json:"membership"`
	Gossip           Gossip     `json:"gossip"`
	Raft             Raft       `json:"raft"`
	Archive          Archive    `json:"archive"`
	Counters         Counters   `json:"counters"`
	Resources        Resources  `json:"resources"`
}

type Index struct {
	Impl string `json:"impl"`
}

type Fanout struct {
	Planner            string `json:"planner"`
	Transport          string `json:"transport"`
	Overlay            string `json:"overlay"`
	Subscription       string `json:"subscription"`
	RoomPartitionFixed bool   `json:"room_partition_fixed"`
	RedisSharded       bool   `json:"redis_sharded"`
	RedisSubchannels   int    `json:"redis_subchannels"`
	// 非 direct_tree 不能把目标计划复用报告为 SFAR 网络拓扑收益。
	CompareTopology bool `json:"compare_topology"`
}
type SFAR struct {
	Heat         string  `json:"heat"`
	Drift        string  `json:"drift"`
	HeadMove     bool    `json:"head_move"`
	SplitMerge   bool    `json:"split_merge"`
	ChurnPenalty float64 `json:"churn_penalty"`
	CooldownMS   uint64  `json:"cooldown_ms,string"`
}
type Cache struct {
	Backend string `json:"backend"`
}
type Heat struct {
	Transport string `json:"transport"`
}
type Membership struct {
	Detector string `json:"detector"`
}
type Gossip struct {
	Mode string `json:"mode"`
}
type Raft struct {
	Runtime              string `json:"runtime"`
	Groups               int    `json:"groups"`
	Placement            string `json:"placement"`
	OnlineRoomMove       bool   `json:"online_room_move"`
	Prevote              bool   `json:"prevote"`
	CheckQuorum          bool   `json:"check_quorum"`
	Batch                bool   `json:"batch"`
	Pipeline             int    `json:"pipeline"`
	ReadMode             string `json:"read_mode"`
	LeaseMaxClockDriftMS uint64 `json:"lease_max_clock_drift_ms,string"`
	LeaseMaxPauseMS      uint64 `json:"lease_max_pause_ms,string"`
}
type Archive struct {
	MQ        string `json:"mq"`
	Store     string `json:"store"`
	Analytics string `json:"analytics"`
}
type Counters struct {
	Backend     string `json:"backend"`
	LikeFlushMS uint64 `json:"like_flush_ms,string"`
	OnlineTTLMS uint64 `json:"online_ttl_ms,string"`
}
type Resources struct {
	Memory MemoryBudget `json:"memory"`
	Disk   DiskBudget   `json:"disk"`
}
type MemoryBudget struct {
	HostBytes    uint64 `json:"host_bytes,string"`
	RoomBytes    uint64 `json:"room_bytes,string"`
	EdgeBytes    uint64 `json:"edge_bytes,string"`
	FanoutBytes  uint64 `json:"fanout_bytes,string"`
	ArchiveBytes uint64 `json:"archive_bytes,string"`
	CacheBytes   uint64 `json:"cache_bytes,string"`
	CounterBytes uint64 `json:"counter_bytes,string"`
}
type DiskBudget struct {
	HostBytes    uint64 `json:"host_bytes,string"`
	RaftBytes    uint64 `json:"raft_bytes,string"`
	ArchiveBytes uint64 `json:"archive_bytes,string"`
}

// Default 返回规划架构；完整归档等组件尚未装配，不能当作可运行配置。
func Default() Config {
	return Config{
		Schema: 1, Profile: "lab16g_real", GuaranteeProfile: "durable_barrier",
		Index:  Index{Impl: "gomap"},
		Fanout: Fanout{Planner: "fixed_hash", Transport: "redis_pubsub", Overlay: "none", Subscription: "broadcast", RoomPartitionFixed: true, RedisSubchannels: 1},
		SFAR:   SFAR{Heat: "off", Drift: "off"}, Cache: Cache{Backend: "none"},
		Heat: Heat{Transport: "direct"}, Membership: Membership{Detector: "stream_heartbeat"}, Gossip: Gossip{Mode: "none"},
		Raft:      Raft{Runtime: "raft", Groups: 1, Placement: "hash_fixed", Prevote: true, CheckQuorum: true, Pipeline: 1, ReadMode: "barrier"},
		Archive:   Archive{MQ: "kafka", Store: "mysql", Analytics: "off"},
		Counters:  Counters{Backend: "redis", LikeFlushMS: 1000, OnlineTTLMS: 5000},
		Resources: Resources{Memory: MemoryBudget{HostBytes: 16 << 30, RoomBytes: 1 << 30, EdgeBytes: 1 << 30, FanoutBytes: 1 << 30, ArchiveBytes: 1 << 30, CacheBytes: 32 << 20, CounterBytes: 32 << 20}, Disk: DiskBudget{HostBytes: 16 << 30, RaftBytes: 2 << 30, ArchiveBytes: 4 << 30}},
	}
}

// Memory 是单测接口假实现组合，不声明拥有 Raft、网络或持久性保证。
func Memory() Config {
	c := Default()
	c.Profile = "host3_micro"
	c.GuaranteeProfile = "fake_model"
	c.Fanout = Fanout{Planner: "memory", Transport: "memory", Overlay: "none", Subscription: "broadcast", RoomPartitionFixed: true, RedisSubchannels: 1}
	c.Cache.Backend = "memory"
	c.Heat.Transport = "memory"
	c.Membership.Detector = "memory"
	c.Raft.Runtime = "memory"
	c.Raft.Prevote = false
	c.Raft.CheckQuorum = false
	c.Archive.MQ = "memory"
	c.Archive.Store = "memory"
	c.Counters.Backend = "local"
	c.Resources = Resources{Memory: MemoryBudget{HostBytes: 256 << 20, RoomBytes: 32 << 20, EdgeBytes: 32 << 20, FanoutBytes: 32 << 20, ArchiveBytes: 32 << 20, CacheBytes: 32 << 20, CounterBytes: 16 << 20}, Disk: DiskBudget{HostBytes: 64 << 20}}
	return c
}

func invalid(format string, args ...any) error {
	return &api.StatusError{Code: api.CodeInvalidConfig, Message: fmt.Sprintf(format, args...)}
}
func unsupported(format string, args ...any) error {
	return &api.StatusError{Code: api.CodeUnsupported, Message: fmt.Sprintf(format, args...)}
}

// Load 拒绝未知字段和尾随 JSON；保留 UNSUPPORTED 候选供规划工具使用。
func Load(r io.Reader) (Config, error) {
	var c Config
	d := json.NewDecoder(r)
	var raw json.RawMessage
	if err := d.Decode(&raw); err != nil {
		return c, invalid("decode config: %v", err)
	}
	var extra any
	if err := d.Decode(&extra); err != io.EOF {
		return c, invalid("config must contain exactly one JSON object")
	}
	if err := checkWireObject(raw, reflect.TypeOf(c), "config"); err != nil {
		return c, err
	}
	d = json.NewDecoder(bytes.NewReader(raw))
	d.DisallowUnknownFields()
	if err := d.Decode(&c); err != nil {
		return c, invalid("decode config: %v", err)
	}
	return c, Validate(c)
}

var unsignedDecimal = regexp.MustCompile(`^(0|[1-9][0-9]*)$`)

// 仅在输入边界从 Config 的字段声明检查完整性，避免缺字段或 null 被 Go 零值吞掉。
func checkWireObject(raw json.RawMessage, typ reflect.Type, path string) error {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil {
		return invalid("%s: object required: %v", path, err)
	}
	if fields == nil {
		return invalid("%s: object required", path)
	}
	for i := 0; i < typ.NumField(); i++ {
		field := typ.Field(i)
		name, _, _ := strings.Cut(field.Tag.Get("json"), ",")
		value, ok := fields[name]
		fieldPath := path + "." + name
		if !ok || bytes.Equal(bytes.TrimSpace(value), []byte("null")) {
			return invalid("%s: required non-null field", fieldPath)
		}
		switch field.Type.Kind() {
		case reflect.Struct:
			if err := checkWireObject(value, field.Type, fieldPath); err != nil {
				return err
			}
		case reflect.Uint64:
			var decimal string
			if err := json.Unmarshal(value, &decimal); err != nil || !unsignedDecimal.MatchString(decimal) {
				return invalid("%s: canonical unsigned decimal string required", fieldPath)
			}
		}
	}
	return nil
}

func selections(c Config) map[string]string {
	return map[string]string{
		"profile": c.Profile, "guarantee_profile": c.GuaranteeProfile, "index.impl": c.Index.Impl,
		"fanout.planner": c.Fanout.Planner, "fanout.transport": c.Fanout.Transport, "fanout.overlay": c.Fanout.Overlay, "fanout.subscription": c.Fanout.Subscription,
		"sfar.heat": c.SFAR.Heat, "sfar.drift": c.SFAR.Drift, "cache.backend": c.Cache.Backend,
		"heat.transport": c.Heat.Transport, "membership.detector": c.Membership.Detector, "gossip.mode": c.Gossip.Mode,
		"raft.runtime": c.Raft.Runtime, "raft.placement": c.Raft.Placement, "raft.read_mode": c.Raft.ReadMode,
		"archive.mq": c.Archive.MQ, "archive.store": c.Archive.Store, "archive.analytics": c.Archive.Analytics, "counters.backend": c.Counters.Backend,
	}
}

// Validate 仅检查结构、预算和组合关系，不隐式替换适配器。
func Validate(c Config) error {
	if c.Schema != 1 {
		return invalid("schema must be 1")
	}
	selected := selections(c)
	for _, field := range capabilityFields {
		if _, ok := field.Options[selected[field.Key]]; !ok {
			return invalid("%s: unknown value %q", field.Key, selected[field.Key])
		}
	}
	if c.Fanout.RedisSubchannels < 1 {
		return invalid("fanout.redis_subchannels must be positive")
	}
	if c.Raft.Groups < 1 {
		return invalid("raft.groups must be positive")
	}
	if c.Raft.Pipeline != 1 && c.Raft.Pipeline != 2 && c.Raft.Pipeline != 4 {
		return invalid("raft.pipeline must be 1, 2 or 4")
	}
	if c.SFAR.ChurnPenalty < 0 || math.IsNaN(c.SFAR.ChurnPenalty) || math.IsInf(c.SFAR.ChurnPenalty, 0) {
		return invalid("sfar.churn_penalty must be finite and nonnegative")
	}
	if c.Counters.LikeFlushMS == 0 || c.Counters.OnlineTTLMS == 0 {
		return invalid("counter flush and expiry intervals must be positive")
	}
	if c.Fanout.Transport != "direct_tree" && c.Fanout.Overlay != "none" {
		return invalid("fanout.overlay requires direct_tree")
	}
	if c.Fanout.CompareTopology && (c.Fanout.Transport != "direct_tree" || c.Fanout.Planner != "sfar") {
		return invalid("SFAR topology comparison requires sfar and direct_tree")
	}
	if (c.Fanout.Transport == "kafka" || c.Fanout.Transport == "redis_streams") && c.Fanout.Subscription != "broadcast" {
		return invalid("live broadcast cannot share a competing consumer group")
	}
	if c.Fanout.Transport == "kafka" && !c.Fanout.RoomPartitionFixed {
		return invalid("Kafka live requires a fixed partition per room")
	}
	if c.Heat.Transport == "gossip" && c.Gossip.Mode != "scuttlebutt_delta" {
		return invalid("gossip heat requires scuttlebutt_delta")
	}
	if c.Heat.Transport != "gossip" && c.Gossip.Mode != "none" {
		return invalid("gossip.mode requires gossip heat transport")
	}
	if c.Raft.ReadMode == "lease" {
		if c.GuaranteeProfile != "bounded_clock_lease" || c.Raft.LeaseMaxClockDriftMS == 0 || c.Raft.LeaseMaxPauseMS == 0 {
			return invalid("lease requires bounded_clock_lease and explicit positive clock drift/pause bounds")
		}
	} else if c.GuaranteeProfile == "bounded_clock_lease" {
		return invalid("bounded_clock_lease requires lease read mode")
	}
	if c.Profile == "host3_micro" && c.GuaranteeProfile != "fake_model" {
		return invalid("host3_micro requires fake_model guarantee profile")
	}
	if c.Profile == "lab16g_real" {
		if c.GuaranteeProfile == "fake_model" {
			return invalid("lab16g_real cannot claim fake_model")
		}
		for key, value := range selected {
			if value == "memory" {
				return invalid("%s memory fake requires host3_micro", key)
			}
		}
	}
	m := c.Resources.Memory
	if !within(m.HostBytes, m.RoomBytes, m.EdgeBytes, m.FanoutBytes, m.ArchiveBytes, m.CacheBytes, m.CounterBytes) {
		return invalid("memory allocations exceed positive host budget")
	}
	d := c.Resources.Disk
	if !within(d.HostBytes, d.RaftBytes, d.ArchiveBytes) {
		return invalid("disk retention exceeds positive host budget")
	}
	return nil
}
func within(host uint64, parts ...uint64) bool {
	if host == 0 {
		return false
	}
	remaining := host
	for _, part := range parts {
		if part > remaining {
			return false
		}
		remaining -= part
	}
	return true
}

// CheckCapabilities 检查 R00 已交付接口模型，成功也不表示 daemon 或网络已经实现。
func CheckCapabilities(c Config) error {
	if err := Validate(c); err != nil {
		return err
	}
	if c.Raft.OnlineRoomMove {
		return unsupported("raft.online_room_move has no transfer protocol")
	}
	selected := selections(c)
	for _, field := range capabilityFields {
		option := field.Options[selected[field.Key]]
		if option.State == "planned" {
			return unsupported("%s=%s: %s", field.Key, selected[field.Key], option.Notes)
		}
	}
	if c.Raft.Pipeline != 1 || c.Raft.Batch || c.Raft.Prevote || c.Raft.CheckQuorum {
		return unsupported("Raft runtime options have no R00 implementation")
	}
	if c.Raft.Groups != 1 || c.SFAR.Heat != "off" || c.SFAR.Drift != "off" || c.SFAR.HeadMove || c.SFAR.SplitMerge || c.SFAR.ChurnPenalty != 0 || c.SFAR.CooldownMS != 0 {
		return unsupported("R00 memory model does not implement Raft groups or SFAR controls")
	}
	return nil
}

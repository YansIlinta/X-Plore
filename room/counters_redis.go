package room

import (
	"context"
	"encoding/base64"
	"fmt"
	"math"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
)

// RedisCounterStore 的连接独立于实时订阅；计数失败不能阻塞接纳或触发重复 INCRBY。
type RedisCounterStore struct {
	client  *redis.Client
	prefix  string
	timeout time.Duration
}

func NewRedisCounterStore(options *redis.Options, prefix string, timeout time.Duration) *RedisCounterStore {
	opts := *options
	opts.MaxRetries = -1
	opts.ContextTimeoutEnabled = true
	opts.DialTimeout = timeout
	opts.ReadTimeout = timeout
	opts.WriteTimeout = timeout
	return &RedisCounterStore{client: redis.NewClient(&opts), prefix: prefix, timeout: timeout}
}

func (s *RedisCounterStore) Close() error { return s.client.Close() }

func (s *RedisCounterStore) keys(room string) []string {
	// 编码避免房间名中的 {} 改写 hash tag；分量与期限在同一 Redis slot 原子更新。
	base := s.prefix + ":counter:{" + base64.RawURLEncoding.EncodeToString([]byte(room)) + "}"
	return []string{base + ":likes", base + ":online", base + ":expiry"}
}

func (s *RedisCounterStore) AddLikes(ctx context.Context, room string, delta uint64) error {
	if delta > math.MaxInt64 {
		return fmt.Errorf("like delta exceeds Redis signed integer range: %d", delta)
	}
	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	return s.client.IncrBy(ctx, s.keys(room)[0], int64(delta)).Err()
}

// Redis 7 没有 hash field TTL；每个 boot 的期限独立存在 ZSET，不能靠整张 hash 续期。
const pruneOnlineLua = `
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local expired = redis.call('ZRANGEBYSCORE', KEYS[3], '-inf', now)
for _, boot in ipairs(expired) do
  redis.call('HDEL', KEYS[2], boot)
end
redis.call('ZREMRANGEBYSCORE', KEYS[3], '-inf', now)
`

var setOnlineRedis = redis.NewScript(pruneOnlineLua + `
if ARGV[2] == '0' then
  redis.call('HDEL', KEYS[2], ARGV[1])
  redis.call('ZREM', KEYS[3], ARGV[1])
else
  redis.call('HSET', KEYS[2], ARGV[1], ARGV[2])
  redis.call('ZADD', KEYS[3], now + tonumber(ARGV[3]), ARGV[1])
end
local last = redis.call('ZREVRANGE', KEYS[3], 0, 0, 'WITHSCORES')
if #last > 0 then
  redis.call('PEXPIREAT', KEYS[2], last[2])
  redis.call('PEXPIREAT', KEYS[3], last[2])
end
return 1
`)

func (s *RedisCounterStore) SetOnline(ctx context.Context, room, edgeBoot string, n uint64, ttl time.Duration) error {
	if ttl < time.Millisecond {
		return fmt.Errorf("online TTL must be at least one millisecond")
	}
	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	return setOnlineRedis.Run(ctx, s.client, s.keys(room), edgeBoot, strconv.FormatUint(n, 10), ttl.Milliseconds()).Err()
}

var readCountersRedis = redis.NewScript(pruneOnlineLua + `
local result = {redis.call('GET', KEYS[1]) or '0'}
for _, count in ipairs(redis.call('HVALS', KEYS[2])) do
  result[#result + 1] = count
end
return result
`)

func (s *RedisCounterStore) Read(ctx context.Context, room string) (CounterSnapshot, error) {
	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	values, err := readCountersRedis.Run(ctx, s.client, s.keys(room)).StringSlice()
	if err != nil {
		return CounterSnapshot{}, err
	}
	var out CounterSnapshot
	for i, value := range values {
		n, err := strconv.ParseUint(value, 10, 64)
		if err != nil {
			return CounterSnapshot{}, fmt.Errorf("invalid Redis counter: %w", err)
		}
		if i == 0 {
			out.Likes = n
		} else {
			if math.MaxUint64-out.Online < n {
				return CounterSnapshot{}, fmt.Errorf("online counter sum overflows uint64")
			}
			out.Online += n
		}
	}
	return out, nil
}

var _ CounterStore = (*RedisCounterStore)(nil)

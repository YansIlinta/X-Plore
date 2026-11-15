package room

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"fmt"

	bolt "go.etcd.io/bbolt"
)

const snapshotVersion = 1

type stateSnapshot struct {
	Version int
	Index   uint64
	Buckets []snapshotBucket
}
type snapshotBucket struct {
	Name     []byte
	Sequence uint64
	Entries  []snapshotEntry
	Buckets  []snapshotBucket
}
type snapshotEntry struct{ Key, Value []byte }

// Snapshot 在一个只读事务中获取水位及全部数据；不能分别读取水位和正文。
// 包括已 published 正文，只有未来归档证明协议才能决定回收。
func (f *FSM) Snapshot() (uint64, []byte, error) {
	var snapshot stateSnapshot
	snapshot.Version = snapshotVersion
	err := f.db.View(func(tx *bolt.Tx) error {
		if value := tx.Bucket(metaBucket).Get(appliedKey); value != nil {
			snapshot.Index = binary.BigEndian.Uint64(value)
		}
		return tx.ForEach(func(name []byte, bucket *bolt.Bucket) error {
			copy, err := snapshotBucketCopy(name, bucket)
			if err != nil {
				return err
			}
			snapshot.Buckets = append(snapshot.Buckets, copy)
			return nil
		})
	})
	if err != nil {
		return 0, nil, err
	}
	data, err := json.Marshal(snapshot)
	return snapshot.Index, data, err
}

func snapshotBucketCopy(name []byte, bucket *bolt.Bucket) (snapshotBucket, error) {
	result := snapshotBucket{Name: bytes.Clone(name), Sequence: bucket.Sequence()}
	err := bucket.ForEach(func(key, value []byte) error {
		if value != nil {
			result.Entries = append(result.Entries, snapshotEntry{bytes.Clone(key), bytes.Clone(value)})
			return nil
		}
		child, err := snapshotBucketCopy(key, bucket.Bucket(key))
		if err != nil {
			return err
		}
		result.Buckets = append(result.Buckets, child)
		return nil
	})
	return result, err
}

// Restore 由 Raft 暂停 apply 后调用；解析或写入失败时原状态保持不变。
func (f *FSM) Restore(index uint64, data []byte) error {
	var snapshot stateSnapshot
	if err := json.Unmarshal(data, &snapshot); err != nil {
		return fmt.Errorf("room: snapshot decode: %w", err)
	}
	if snapshot.Version != snapshotVersion || snapshot.Index != index {
		return fmt.Errorf("room: snapshot version/index mismatch: version=%d index=%d want=%d", snapshot.Version, snapshot.Index, index)
	}
	if err := validateSnapshotBuckets(snapshot.Buckets); err != nil {
		return err
	}
	buckets := make(map[string]snapshotBucket, len(snapshot.Buckets))
	for _, bucket := range snapshot.Buckets {
		buckets[string(bucket.Name)] = bucket
	}
	for _, name := range [][]byte{metaBucket, roomsBucket, scopesBucket, controlsBucket, resultsBucket, dedupeBucket, eventsBucket, outboxBucket, roomEventsBucket, viewsBucket} {
		if _, ok := buckets[string(name)]; !ok {
			return fmt.Errorf("room: snapshot missing bucket %q", name)
		}
	}
	var applied uint64
	for _, entry := range buckets[string(metaBucket)].Entries {
		if bytes.Equal(entry.Key, appliedKey) {
			if len(entry.Value) != 8 {
				return fmt.Errorf("room: invalid snapshot applied index")
			}
			applied = binary.BigEndian.Uint64(entry.Value)
		}
	}
	if applied != index {
		return fmt.Errorf("room: snapshot applied index %d differs from %d", applied, index)
	}
	var incoming Config
	for _, entry := range buckets[string(metaBucket)].Entries {
		if bytes.Equal(entry.Key, configKey) {
			if err := json.Unmarshal(entry.Value, &incoming); err != nil {
				return err
			}
		}
	}
	err := f.db.Update(func(tx *bolt.Tx) error {
		var current Config
		if err := read(tx, metaBucket, configKey, &current); err != nil {
			return err
		}
		if incoming != current {
			return fmt.Errorf("room: snapshot group config mismatch")
		}
		// 先收集名称，避免边遍历 cursor 边删除而漏掉旧 bucket。
		var names [][]byte
		if err := tx.ForEach(func(name []byte, _ *bolt.Bucket) error { names = append(names, bytes.Clone(name)); return nil }); err != nil {
			return err
		}
		for _, name := range names {
			if err := tx.DeleteBucket(name); err != nil {
				return err
			}
		}
		for _, bucket := range snapshot.Buckets {
			target, err := tx.CreateBucket(bucket.Name)
			if err != nil {
				return err
			}
			if err := restoreSnapshotBucket(target, bucket); err != nil {
				return err
			}
		}
		return nil
	})
	if err == nil {
		f.notifyCommitted()
	}
	return err
}

func validateSnapshotBuckets(buckets []snapshotBucket) error {
	names := make(map[string]bool, len(buckets))
	for _, bucket := range buckets {
		if len(bucket.Name) == 0 || names[string(bucket.Name)] {
			return fmt.Errorf("room: invalid or duplicate snapshot bucket %q", bucket.Name)
		}
		names[string(bucket.Name)] = true
		keys := make(map[string]bool, len(bucket.Entries)+len(bucket.Buckets))
		for _, entry := range bucket.Entries {
			if len(entry.Key) == 0 || keys[string(entry.Key)] {
				return fmt.Errorf("room: invalid or duplicate snapshot key")
			}
			keys[string(entry.Key)] = true
		}
		for _, child := range bucket.Buckets {
			if keys[string(child.Name)] {
				return fmt.Errorf("room: snapshot bucket/key collision")
			}
		}
		if err := validateSnapshotBuckets(bucket.Buckets); err != nil {
			return err
		}
	}
	return nil
}

func restoreSnapshotBucket(target *bolt.Bucket, bucket snapshotBucket) error {
	if err := target.SetSequence(bucket.Sequence); err != nil {
		return err
	}
	for _, entry := range bucket.Entries {
		if err := target.Put(entry.Key, entry.Value); err != nil {
			return err
		}
	}
	for _, child := range bucket.Buckets {
		dest, err := target.CreateBucket(child.Name)
		if err != nil {
			return err
		}
		if err := restoreSnapshotBucket(dest, child); err != nil {
			return err
		}
	}
	return nil
}

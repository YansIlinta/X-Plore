package raft

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
)

const snapshotChunkSize = 64 * 1024

type Snapshot struct {
	Index, Term uint64
	Data        []byte
}

func cloneSnapshot(s Snapshot) Snapshot { s.Data = append([]byte(nil), s.Data...); return s }
func snapshotChecksum(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

type snapshotTransfer struct {
	from     string
	term     uint64
	snapshot Snapshot
	checksum string
}

func (s *Storage) RecoverSnapshot() Snapshot { return cloneSnapshot(s.snapshot) }

// 快照、任期投票、提交水位和保留后缀放进同一个检查点文件，rename 是唯一版本切换点。
// 临时文件不参与恢复，崩溃后只可能看到旧 WAL 或完整新 WAL。
func (s *Storage) checkpoint(snap Snapshot, hs HardState, entries []Entry) (err error) {
	if s.failed != nil {
		return s.failed
	}
	if snap.Index == 0 || snap.Term == 0 || snap.Index < s.snapshot.Index || snap.Term > hs.Term || snap.Index > hs.Commit || hs.Term < s.hardState.Term || hs.Commit < s.hardState.Commit || (hs.Term == s.hardState.Term && s.hardState.Vote != "" && hs.Vote != s.hardState.Vote) {
		return errors.New("raft: invalid checkpoint")
	}
	candidate := &Storage{snapshot: snap}
	if _, _, err = candidate.applyTransaction(walTransaction{HardState: &hs, Entries: entries}); err != nil {
		return err
	}
	frame, err := encodeTransaction(walTransaction{Snapshot: &snap, HardState: &hs, Entries: entries})
	if err != nil {
		return err
	}
	f, err := os.CreateTemp(filepath.Dir(s.path), filepath.Base(s.path)+".snapshot-*")
	if err != nil {
		return err
	}
	defer func() {
		if err != nil {
			s.failed = err
		}
		if f != nil {
			err = errors.Join(err, f.Close())
		}
	}()
	hook := func(stage string) error {
		if s.checkpointHook != nil {
			return s.checkpointHook(stage)
		}
		return nil
	}
	// 分开写两半，使崩溃测试能覆盖真实的不完整文件，而非仅模拟返回错误。
	half := len(frame) / 2
	if _, err = f.Write(frame[:half]); err != nil {
		return err
	}
	if err = hook("half-written"); err != nil {
		return err
	}
	if _, err = f.Write(frame[half:]); err != nil {
		return err
	}
	if err = f.Sync(); err != nil {
		return err
	}
	if err = hook("before-rename"); err != nil {
		return err
	}
	if err = os.Rename(f.Name(), s.path); err != nil {
		return err
	}
	if err = hook("after-rename"); err != nil {
		return err
	}
	dir, err := os.Open(filepath.Dir(s.path))
	if err != nil {
		return err
	}
	err = errors.Join(dir.Sync(), dir.Close())
	if err != nil {
		return err
	}
	if err = hook("directory-synced"); err != nil {
		return err
	}
	if err = s.file.Close(); err != nil {
		return err
	}
	s.file = f
	f = nil
	s.offset = int64(len(frame))
	s.snapshot = cloneSnapshot(snap)
	s.hardState = hs
	s.entries = cloneEntries(entries)
	return nil
}

func (s *Storage) SaveSnapshot(snap Snapshot) error {
	if snap.Index <= s.snapshot.Index || snap.Index > s.hardState.Commit {
		return errors.New("raft: snapshot outside committed suffix")
	}
	offset := snap.Index - s.snapshot.Index
	if s.entries[offset-1].Term != snap.Term {
		return errors.New("raft: snapshot term mismatch")
	}
	return s.checkpoint(snap, s.hardState, s.entries[offset:])
}

// Compact 只能在该快照已持久化后调用；状态机必须精确停在相同应用水位。
func (n *Node) Compact(snap Snapshot) error {
	if n.blocked() {
		return ErrReadyPending
	}
	if snap.Index <= n.log.base || snap.Index != n.applied || n.log.term(snap.Index) != snap.Term {
		return errors.New("raft: invalid local snapshot")
	}
	n.log.entries = cloneEntries(n.log.entries[snap.Index-n.log.base:])
	n.log.base, n.log.baseTerm = snap.Index, snap.Term
	n.snapshot = cloneSnapshot(snap)
	n.snapshotHash = snapshotChecksum(snap.Data)
	// 丢弃旧发送窗口，下一次探测会从新基址决定是否安装快照。
	for peer, p := range n.progress {
		if peer != n.id {
			p.inflight = false
			p.offset = 0
		}
	}
	return nil
}

func (n *Node) sendSnapshot(peer string) {
	p := n.progress[peer]
	snap := n.snapshot
	if p.offset > uint64(len(snap.Data)) {
		p.offset = 0
	}
	end := min(p.offset+snapshotChunkSize, uint64(len(snap.Data)))
	n.sequence++
	p.request = n.sequence
	p.sentLast = snap.Index
	p.inflight = true
	p.sent = Message{Type: InstallSnapshot, To: peer, RequestID: p.request, Snapshot: &Snapshot{Index: snap.Index, Term: snap.Term}, Checksum: n.snapshotHash, Offset: p.offset, Chunk: append([]byte(nil), snap.Data[p.offset:end]...), Done: end == uint64(len(snap.Data))}
	n.send(p.sent)
}
func (n *Node) receiveSnapshot(m Message) error {
	if m.Snapshot == nil || m.Snapshot.Index == 0 || m.Snapshot.Term == 0 || m.Snapshot.Term > m.Term || len(m.Chunk) > snapshotChunkSize || len(m.Checksum) != 64 {
		return errors.New("raft: invalid snapshot chunk")
	}
	n.follower(m.Term, m.From)
	response := Message{Type: SnapshotResponse, To: m.From, RequestID: m.RequestID}
	if m.Snapshot.Index <= n.hs.Commit {
		response.Success = true
		response.NextOffset = m.Offset + uint64(len(m.Chunk))
		n.send(response)
		return nil
	}
	t := n.installing
	same := t != nil && t.from == m.From && t.term == m.Term && t.snapshot.Index == m.Snapshot.Index && t.snapshot.Term == m.Snapshot.Term && t.checksum == m.Checksum
	if m.Offset == 0 && !same {
		t = &snapshotTransfer{from: m.From, term: m.Term, snapshot: *m.Snapshot, checksum: m.Checksum}
		t.snapshot.Data = nil
		n.installing = t
		same = true
	}
	if !same {
		n.send(response)
		return nil
	}
	size := uint64(len(t.snapshot.Data))
	if m.Offset < size {
		response.NextOffset = size
		response.Success = true
		n.send(response)
		return nil
	}
	if m.Offset != size {
		response.NextOffset = size
		n.send(response)
		return nil
	}
	t.snapshot.Data = append(t.snapshot.Data, m.Chunk...)
	response.NextOffset = uint64(len(t.snapshot.Data))
	if m.Done {
		if snapshotChecksum(t.snapshot.Data) != t.checksum {
			n.installing = nil
			return errors.New("raft: snapshot checksum mismatch")
		}
		snap := cloneSnapshot(t.snapshot)
		var suffix []Entry
		if snap.Index <= n.log.last() && n.log.term(snap.Index) == snap.Term {
			suffix = cloneEntries(n.log.entries[snap.Index-n.log.base:])
		}
		n.log = raftLog{entries: suffix, base: snap.Index, baseTerm: snap.Term}
		n.snapshot = snap
		n.snapshotHash = t.checksum
		n.restore = &snap
		n.applied = snap.Index
		n.hs.Commit = snap.Index
		n.dirty = 0
		n.installing = nil
	}
	response.Success = true
	n.send(response)
	return nil
}
func (n *Node) snapshotResponse(m Message) error {
	if n.role != Leader {
		return nil
	}
	p := n.progress[m.From]
	if !p.inflight || p.sent.Type != InstallSnapshot || m.RequestID != p.request {
		return nil
	}
	p.active = true
	p.inflight = false
	if !m.Success {
		p.offset = 0
		n.sendSnapshot(m.From)
		return nil
	}
	expected := p.sent.Offset + uint64(len(p.sent.Chunk))
	if m.NextOffset != expected {
		p.offset = 0
		n.sendSnapshot(m.From)
		return nil
	}
	if p.sent.Done {
		p.match = max(p.match, p.sentLast)
		p.next = p.match + 1
		p.offset = 0
		n.maybeCommit()
		n.sendAppend(m.From)
	} else {
		p.offset = m.NextOffset
		n.sendSnapshot(m.From)
	}
	return nil
}

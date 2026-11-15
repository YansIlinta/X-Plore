package raft

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
)

const walHeaderSize = 20

var walCRC = crc32.MakeTable(crc32.Castagnoli)

// 独立校验头部，避免损坏的长度把中段损坏伪装成可丢弃的尾帧。
type walTransaction struct {
	Snapshot     *Snapshot `json:",omitempty"`
	HardState    *HardState
	TruncateFrom uint64
	Entries      []Entry
}

type storageFile interface {
	io.ReaderAt
	io.WriterAt
	Stat() (os.FileInfo, error)
	Truncate(int64) error
	Sync() error
	Close() error
}

// Storage 单线程使用。Save 成功是发送 Ready.Messages 和应用提交项的屏障；
// 写入失败后必须停节点并重开，不能继续使用可能已有部分写入的实例。
// 普通事务只追加；快照用原子检查点替换 WAL，并保留快照后的完整后缀。
type Storage struct {
	path           string
	snapshot       Snapshot
	checkpointHook func(string) error
	file           storageFile
	offset         int64
	hardState      HardState
	entries        []Entry
	failed         error
}

// OpenStorage 的 path 是 WAL 文件路径，父目录必须已存在。
func OpenStorage(path string) (*Storage, error) {
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0600)
	if err != nil {
		return nil, err
	}
	// 每次打开都同步目录，覆盖前次在创建文件后、同步目录前崩溃的情况。
	dir, err := os.Open(filepath.Dir(path))
	if err == nil {
		err = dir.Sync()
		closeErr := dir.Close()
		if err == nil {
			err = closeErr
		}
	}
	if err != nil {
		return nil, errors.Join(err, f.Close())
	}
	s, err := recoverStorage(f)
	if err != nil {
		return nil, errors.Join(err, f.Close())
	}
	s.path = path
	return s, nil
}

func recoverStorage(f storageFile) (*Storage, error) {
	info, err := f.Stat()
	if err != nil {
		return nil, err
	}
	s := &Storage{file: f}
	for s.offset < info.Size() {
		remaining := info.Size() - s.offset
		if remaining < walHeaderSize {
			return s.repairTail()
		}
		var header [walHeaderSize]byte
		if _, err := f.ReadAt(header[:], s.offset); err != nil {
			return nil, err
		}
		if binary.LittleEndian.Uint32(header[16:]) != crc32.Checksum(header[:16], walCRC) {
			zero, err := zeroTail(f, s.offset, info.Size())
			if err != nil {
				return nil, err
			}
			if zero {
				return s.repairTail()
			}
			return nil, fmt.Errorf("raft: WAL header CRC mismatch at %d", s.offset)
		}
		if string(header[:4]) != "RWAL" || binary.LittleEndian.Uint32(header[4:8]) != 1 {
			return nil, fmt.Errorf("raft: unsupported WAL format at %d", s.offset)
		}
		length := binary.LittleEndian.Uint64(header[8:16])
		if length > uint64(remaining-walHeaderSize) || uint64(remaining-walHeaderSize)-length < 4 {
			return s.repairTail()
		}
		payload := make([]byte, int(length))
		if _, err := f.ReadAt(payload, s.offset+walHeaderSize); err != nil {
			return nil, err
		}
		var checksum [4]byte
		if _, err := f.ReadAt(checksum[:], s.offset+walHeaderSize+int64(length)); err != nil {
			return nil, err
		}
		// 完整尾帧 CRC 错也停服：它可能包含已经向对端确认的投票。
		if binary.LittleEndian.Uint32(checksum[:]) != crc32.Checksum(payload, walCRC) {
			return nil, fmt.Errorf("raft: WAL payload CRC mismatch at %d", s.offset)
		}
		var tx walTransaction
		if err := json.Unmarshal(payload, &tx); err != nil {
			return nil, fmt.Errorf("raft: WAL decode at %d: %w", s.offset, err)
		}
		if tx.Snapshot != nil {
			if s.offset != 0 || tx.Snapshot.Index == 0 || tx.Snapshot.Term == 0 || tx.HardState == nil || tx.Snapshot.Term > tx.HardState.Term || tx.Snapshot.Index > tx.HardState.Commit {
				return nil, errors.New("raft: invalid snapshot checkpoint")
			}
			s.snapshot = cloneSnapshot(*tx.Snapshot)
		}
		hs, entries, err := s.applyTransaction(tx)
		if err != nil {
			return nil, fmt.Errorf("raft: WAL transaction at %d: %w", s.offset, err)
		}
		s.hardState, s.entries = hs, entries
		s.offset += walHeaderSize + int64(length) + 4
	}
	// 完整帧也可能只在崩溃进程的页缓存里；恢复后先同步，再允许无变更回复。
	if err := f.Sync(); err != nil {
		return nil, err
	}
	return s, nil
}

// 扩展文件长度先落盘、数据未落盘可能留下全零尾巴；非零损坏仍停服。
func zeroTail(f storageFile, offset, size int64) (bool, error) {
	var buf [4096]byte
	for offset < size {
		chunk := min(int64(len(buf)), size-offset)
		if _, err := f.ReadAt(buf[:chunk], offset); err != nil {
			return false, err
		}
		for _, b := range buf[:chunk] {
			if b != 0 {
				return false, nil
			}
		}
		offset += chunk
	}
	return true, nil
}

func (s *Storage) repairTail() (*Storage, error) {
	if err := s.file.Truncate(s.offset); err != nil {
		return nil, err
	}
	if err := s.file.Sync(); err != nil {
		return nil, err
	}
	return s, nil
}

// Recover 返回独立副本；OpenStorage 已完成扫描与不完整尾帧修复。
func (s *Storage) Recover() (HardState, []Entry) { return s.hardState, cloneEntries(s.entries) }

// 此处同时校验磁盘反序列化边界，避免格式正确却语义损坏的事务进入恢复状态。
func (s *Storage) applyTransaction(tx walTransaction) (HardState, []Entry, error) {
	hs := s.hardState
	if tx.HardState != nil {
		hs = *tx.HardState
	}
	if hs.Term < s.hardState.Term || hs.Commit < s.hardState.Commit || (hs.Term == 0 && hs.Vote != "") ||
		(hs.Term == s.hardState.Term && s.hardState.Vote != "" && hs.Vote != s.hardState.Vote) {
		return HardState{}, nil, errors.New("invalid hard state transition")
	}
	base := s.snapshot.Index
	keep := base + uint64(len(s.entries))
	if tx.TruncateFrom != 0 {
		if tx.TruncateFrom <= max(s.hardState.Commit, base) || tx.TruncateFrom > keep+1 {
			return HardState{}, nil, errors.New("invalid log truncation")
		}
		keep = tx.TruncateFrom - 1
	}
	previousTerm := s.snapshot.Term
	if keep > base {
		previousTerm = s.entries[keep-base-1].Term
	}
	for i, e := range tx.Entries {
		if e.Index != keep+uint64(i)+1 || e.Term == 0 || e.Term < previousTerm || e.Term > hs.Term || (e.Type != EntryCommand && e.Type != EntryBarrier) {
			return HardState{}, nil, errors.New("invalid log entry")
		}
		previousTerm = e.Term
	}
	if hs.Commit > keep+uint64(len(tx.Entries)) {
		return HardState{}, nil, errors.New("commit beyond log")
	}
	// 前缀正文不可变，只复制条目引用；新增正文与 Ready 隔离。
	entries := make([]Entry, int(keep-base), int(keep-base)+len(tx.Entries))
	copy(entries, s.entries[:keep-base])
	entries = append(entries, cloneEntries(tx.Entries)...)
	return hs, entries, nil
}

func encodeTransaction(tx walTransaction) ([]byte, error) {
	payload, err := json.Marshal(tx)
	if err != nil {
		return nil, err
	}
	frame := make([]byte, walHeaderSize+len(payload)+4)
	copy(frame, "RWAL")
	binary.LittleEndian.PutUint32(frame[4:8], 1)
	binary.LittleEndian.PutUint64(frame[8:16], uint64(len(payload)))
	binary.LittleEndian.PutUint32(frame[16:20], crc32.Checksum(frame[:16], walCRC))
	copy(frame[walHeaderSize:], payload)
	binary.LittleEndian.PutUint32(frame[len(frame)-4:], crc32.Checksum(payload, walCRC))
	return frame, nil
}

// Save 将截断、追加和 term/vote/commit 作为单个 WAL 事务同步。
// 无持久变更的 Ready 不写 WAL；它仍必须在此前所有 Save 成功后才放行。
func (s *Storage) Save(r Ready) error {
	if s.failed != nil {
		return s.failed
	}
	if r.Snapshot != nil {
		hs := s.hardState
		if r.HardState != nil {
			hs = *r.HardState
		}
		return s.checkpoint(*r.Snapshot, hs, r.Entries)
	}
	if r.HardState == nil && r.TruncateFrom == 0 && len(r.Entries) == 0 {
		return nil
	}
	tx := walTransaction{HardState: r.HardState, TruncateFrom: r.TruncateFrom, Entries: r.Entries}
	hs, entries, err := s.applyTransaction(tx)
	if err != nil {
		return err
	}
	frame, err := encodeTransaction(tx)
	if err != nil {
		return err
	}
	n, err := s.file.WriteAt(frame, s.offset)
	if err == nil && n != len(frame) {
		err = io.ErrShortWrite
	}
	if err == nil {
		err = s.file.Sync()
	}
	if err != nil {
		s.failed = err
		return err
	}
	s.offset += int64(len(frame))
	s.hardState, s.entries = hs, entries
	return nil
}

func (s *Storage) Close() error {
	s.failed = os.ErrClosed
	return s.file.Close()
}

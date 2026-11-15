package raft

import (
	"bytes"
	"errors"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"
)

type walMemoryFile struct {
	data, durable                  []byte
	writeLimit                     int
	writeErr, syncErr, truncateErr error
	syncs, truncates, writes       int
}

func newWALMemory(data []byte) *walMemoryFile {
	return &walMemoryFile{data: append([]byte(nil), data...), durable: append([]byte(nil), data...), writeLimit: -1}
}
func (f *walMemoryFile) ReadAt(p []byte, off int64) (int, error) {
	if off >= int64(len(f.data)) {
		return 0, io.EOF
	}
	n := copy(p, f.data[off:])
	if n != len(p) {
		return n, io.EOF
	}
	return n, nil
}
func (f *walMemoryFile) WriteAt(p []byte, off int64) (int, error) {
	f.writes++
	n := len(p)
	if f.writeLimit >= 0 && n > f.writeLimit {
		n = f.writeLimit
	}
	end := int(off) + n
	if end > len(f.data) {
		f.data = append(f.data, make([]byte, end-len(f.data))...)
	}
	copy(f.data[off:], p[:n])
	return n, f.writeErr
}
func (f *walMemoryFile) Sync() error {
	f.syncs++
	if f.syncErr != nil {
		return f.syncErr
	}
	f.durable = append([]byte(nil), f.data...)
	return nil
}
func (f *walMemoryFile) Truncate(size int64) error {
	f.truncates++
	if f.truncateErr != nil {
		return f.truncateErr
	}
	f.data = f.data[:size]
	return nil
}
func (f *walMemoryFile) Close() error               { return nil }
func (f *walMemoryFile) Stat() (os.FileInfo, error) { return walFileInfo(len(f.data)), nil }

type walFileInfo int

func (i walFileInfo) Name() string       { return "wal" }
func (i walFileInfo) Size() int64        { return int64(i) }
func (i walFileInfo) Mode() os.FileMode  { return 0600 }
func (i walFileInfo) ModTime() time.Time { return time.Time{} }
func (i walFileInfo) IsDir() bool        { return false }
func (i walFileInfo) Sys() any           { return nil }

func walOpenMemory(t *testing.T, f *walMemoryFile) *Storage {
	t.Helper()
	s, err := recoverStorage(f)
	if err != nil {
		t.Fatal(err)
	}
	return s
}
func walSave(t *testing.T, s *Storage, r Ready) {
	t.Helper()
	if err := s.Save(r); err != nil {
		t.Fatal(err)
	}
}
func walAssertState(t *testing.T, s *Storage, hs HardState, entries []Entry) {
	t.Helper()
	gotHS, gotEntries := s.Recover()
	if gotHS != hs || !reflect.DeepEqual(gotEntries, entries) {
		t.Fatalf("recovered (%+v,%+v), want (%+v,%+v)", gotHS, gotEntries, hs, entries)
	}
}
func walCrashCases() []struct {
	name       string
	base, next Ready
} {
	initial := []Entry{{Index: 1, Term: 1, Type: EntryCommand, Command: []byte("committed"), RequestID: "one"}, {Index: 2, Term: 1, Type: EntryCommand, Command: []byte("old-tail")}}
	return []struct {
		name       string
		base, next Ready
	}{
		{"vote", Ready{HardState: &HardState{Term: 1}}, Ready{HardState: &HardState{Term: 2, Vote: "b"}}},
		{"append", Ready{HardState: &HardState{Term: 1, Commit: 1}, Entries: initial}, Ready{HardState: &HardState{Term: 2, Commit: 3}, TruncateFrom: 3, Entries: []Entry{{Index: 3, Term: 2, Type: EntryCommand, Command: []byte("append"), RequestID: "three"}}}},
		{"truncate_replace", Ready{HardState: &HardState{Term: 1, Commit: 1}, Entries: initial}, Ready{HardState: &HardState{Term: 2, Commit: 2}, TruncateFrom: 2, Entries: []Entry{{Index: 2, Term: 2, Type: EntryCommand, Command: []byte("replacement")}}}},
		{"truncate_only", Ready{HardState: &HardState{Term: 1, Commit: 1}, Entries: initial}, Ready{TruncateFrom: 2}},
	}
}

func TestStorageEveryByteCrash(t *testing.T) {
	for _, tc := range walCrashCases() {
		t.Run(tc.name, func(t *testing.T) {
			f := newWALMemory(nil)
			s := walOpenMemory(t, f)
			walSave(t, s, tc.base)
			before := append([]byte(nil), f.durable...)
			oldHS, oldEntries := s.Recover()
			walSave(t, s, tc.next)
			after := append([]byte(nil), f.durable...)
			newHS, newEntries := s.Recover()
			frameLen := len(after) - len(before)
			for cut := 0; cut <= frameLen; cut++ {
				disk := newWALMemory(after[:len(before)+cut])
				restored := walOpenMemory(t, disk)
				if cut == frameLen {
					walAssertState(t, restored, newHS, newEntries)
				} else {
					walAssertState(t, restored, oldHS, oldEntries)
				}
				if cut > 0 && cut < frameLen && (disk.truncates != 1 || disk.syncs != 1 || !bytes.Equal(disk.durable, before)) {
					t.Fatalf("cut %d: tail repair not durable", cut)
				}
				// 修复后仍能继续追加；旧逻辑截断事务不影响已提交前缀。
				if cut < frameLen {
					walSave(t, restored, tc.next)
					walAssertState(t, walOpenMemory(t, newWALMemory(disk.durable)), newHS, newEntries)
				}
			}
			t.Logf("checked %d byte crash boundaries", frameLen+1)
		})
	}
}

func TestStorageUnsyncedLossAndSyncSuccess(t *testing.T) {
	for _, tc := range walCrashCases() {
		t.Run(tc.name, func(t *testing.T) {
			f := newWALMemory(nil)
			s := walOpenMemory(t, f)
			walSave(t, s, tc.base)
			before := append([]byte(nil), f.durable...)
			oldHS, oldEntries := s.Recover()
			injected := errors.New("injected sync failure")
			f.syncErr = injected
			if err := s.Save(tc.next); !errors.Is(err, injected) {
				t.Fatal(err)
			}
			walAssertState(t, s, oldHS, oldEntries)
			walAssertState(t, walOpenMemory(t, newWALMemory(f.durable)), oldHS, oldEntries)
			// sync 返回错误时完整帧也可能实际落盘，恢复必须接纳整个事务。
			survived := walOpenMemory(t, newWALMemory(f.data))
			newHS, newEntries := survived.Recover()
			writes := f.writes
			if err := s.Save(Ready{}); !errors.Is(err, injected) || f.writes != writes {
				t.Fatal("failed storage accepted more writes", err)
			}
			f2 := newWALMemory(before)
			s2 := walOpenMemory(t, f2)
			walSave(t, s2, tc.next)
			walAssertState(t, walOpenMemory(t, newWALMemory(f2.durable)), newHS, newEntries)
		})
	}
}

func TestStoragePartialWriteFailures(t *testing.T) {
	for _, tc := range walCrashCases() {
		t.Run(tc.name, func(t *testing.T) {
			frame, err := encodeTransaction(walTransaction{HardState: tc.next.HardState, TruncateFrom: tc.next.TruncateFrom, Entries: tc.next.Entries})
			if err != nil {
				t.Fatal(err)
			}
			for cut := 0; cut < len(frame); cut++ {
				f := newWALMemory(nil)
				s := walOpenMemory(t, f)
				walSave(t, s, tc.base)
				hs, entries := s.Recover()
				syncs := f.syncs
				f.writeLimit = cut
				if err := s.Save(tc.next); !errors.Is(err, io.ErrShortWrite) {
					t.Fatalf("cut %d: %v", cut, err)
				}
				if f.syncs != syncs {
					t.Fatal("sync after partial write")
				}
				walAssertState(t, s, hs, entries)
				walAssertState(t, walOpenMemory(t, newWALMemory(f.data)), hs, entries)
			}
			f := newWALMemory(nil)
			s := walOpenMemory(t, f)
			f.writeErr = errors.New("write failed")
			if err := s.Save(tc.base); !errors.Is(err, f.writeErr) {
				t.Fatal(err)
			}
		})
	}
}

func TestStorageCorruptionStopsRecovery(t *testing.T) {
	f := newWALMemory(nil)
	s := walOpenMemory(t, f)
	walSave(t, s, Ready{HardState: &HardState{Term: 1, Vote: "a"}})
	split := len(f.data)
	walSave(t, s, Ready{HardState: &HardState{Term: 2, Vote: "b"}})
	for _, offset := range []int{0, 8, 16, walHeaderSize, split - 1, split, split + 8, split + walHeaderSize, len(f.data) - 1} {
		broken := append([]byte(nil), f.data...)
		broken[offset] ^= 0x80
		disk := newWALMemory(broken)
		if _, err := recoverStorage(disk); err == nil || !strings.Contains(err.Error(), "CRC") {
			t.Fatalf("offset %d: %v", offset, err)
		}
		if disk.truncates != 0 || disk.syncs != 0 || !bytes.Equal(disk.data, broken) {
			t.Fatal("corruption silently repaired")
		}
	}
}

func TestStorageTailRepairErrors(t *testing.T) {
	for _, operation := range []string{"truncate", "sync"} {
		t.Run(operation, func(t *testing.T) {
			f := newWALMemory([]byte("RWA"))
			injected := errors.New(operation + " failed")
			if operation == "truncate" {
				f.truncateErr = injected
			} else {
				f.syncErr = injected
			}
			if _, err := recoverStorage(f); !errors.Is(err, injected) {
				t.Fatal(err)
			}
		})
	}
}

func TestStorageRealFileRecovery(t *testing.T) {
	path := filepath.Join(t.TempDir(), "raft.wal")
	s, err := OpenStorage(path)
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range []Ready{walCrashCases()[2].base, walCrashCases()[2].next} {
		walSave(t, s, r)
	}
	hs, entries := s.Recover()
	entries[0].Command[0] = 'X'
	_, original := s.Recover()
	if bytes.Equal(entries[0].Command, original[0].Command) {
		t.Fatal("Recover exposed owned bytes")
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if err := s.Save(Ready{}); !errors.Is(err, os.ErrClosed) {
		t.Fatal(err)
	}
	f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0600)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = f.Write([]byte("RWA")); err != nil {
		t.Fatal(err)
	}
	if err = f.Close(); err != nil {
		t.Fatal(err)
	}
	restored, err := OpenStorage(path)
	if err != nil {
		t.Fatal(err)
	}
	defer restored.Close()
	walAssertState(t, restored, hs, original)
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if info.Size() != restored.offset {
		t.Fatal("tail not truncated")
	}
}

func TestStorageInvalidDurableTransitions(t *testing.T) {
	for _, r := range []Ready{
		{HardState: &HardState{Term: 0}},
		{HardState: &HardState{Term: 1, Vote: "b", Commit: 1}},
		{HardState: &HardState{Term: 2, Commit: 3}},
		{TruncateFrom: 1},
		{TruncateFrom: 4},
		{Entries: []Entry{{Index: 4, Term: 1, Type: EntryCommand}}},
	} {
		f := newWALMemory(nil)
		s := walOpenMemory(t, f)
		walSave(t, s, Ready{HardState: &HardState{Term: 1, Vote: "a", Commit: 1}, Entries: walCrashCases()[2].base.Entries})
		writes := f.writes
		if err := s.Save(r); err == nil {
			t.Fatalf("accepted %+v", r)
		}
		if f.writes != writes {
			t.Fatal("invalid state written")
		}
	}
}

func TestStorageRecoverySyncsCompleteUnsyncedFrame(t *testing.T) {
	f := newWALMemory(nil)
	s := walOpenMemory(t, f)
	walSave(t, s, Ready{HardState: &HardState{Term: 1}})
	f.syncErr = errors.New("sync interrupted")
	if err := s.Save(Ready{HardState: &HardState{Term: 2, Vote: "b"}}); err == nil {
		t.Fatal("expected sync failure")
	}
	// 进程崩溃后保留页缓存，模拟新进程打开同一个文件。
	f.syncErr = nil
	recovered := walOpenMemory(t, f)
	if err := recovered.Save(Ready{}); err != nil {
		t.Fatal(err)
	}
	// 第二次机器掉电只保留已同步数据。
	walAssertState(t, walOpenMemory(t, newWALMemory(f.durable)), HardState{Term: 2, Vote: "b"}, nil)
	f.syncErr = errors.New("recovery sync failed")
	if _, err := recoverStorage(f); !errors.Is(err, f.syncErr) {
		t.Fatal(err)
	}
}

func TestStorageZeroFilledTailRecovery(t *testing.T) {
	f := newWALMemory(nil)
	s := walOpenMemory(t, f)
	hs := HardState{Term: 7, Vote: "b"}
	walSave(t, s, Ready{HardState: &hs})
	prefix := append([]byte(nil), f.data...)
	for _, zeros := range []int{1, 19, 20, 21, 4096, 9000} {
		f := newWALMemory(append(append([]byte(nil), prefix...), make([]byte, zeros)...))
		recovered := walOpenMemory(t, f)
		walAssertState(t, recovered, hs, nil)
		if !bytes.Equal(f.data, prefix) || !bytes.Equal(f.durable, prefix) {
			t.Fatalf("zero tail %d not repaired and synced", zeros)
		}
	}
	// 全零头后仍有非零数据，不得伪装成断电残尾。
	damaged := append(append([]byte(nil), prefix...), make([]byte, 9000)...)
	damaged[len(damaged)-1] = 1
	bad := newWALMemory(damaged)
	if _, err := recoverStorage(bad); err == nil || !strings.Contains(err.Error(), "header CRC mismatch") {
		t.Fatalf("nonzero tail accepted: %v", err)
	}
	if bad.truncates != 0 || !bytes.Equal(bad.data, damaged) {
		t.Fatal("corrupt tail was modified")
	}
}

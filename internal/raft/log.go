package raft

// EntryType 区分业务命令和当前任期的提交屏障。
type EntryType uint8

const (
	EntryCommand EntryType = 1
	EntryBarrier EntryType = 2
)

type Entry struct {
	Index     uint64
	Term      uint64
	Type      EntryType
	Command   []byte
	RequestID string
}

type raftLog struct {
	entries        []Entry
	base, baseTerm uint64
}

func cloneEntries(entries []Entry) []Entry {
	out := append([]Entry(nil), entries...)
	for i := range out {
		out[i].Command = append([]byte(nil), out[i].Command...)
	}
	return out
}
func (l *raftLog) last() uint64 { return l.base + uint64(len(l.entries)) }
func (l *raftLog) term(index uint64) uint64 {
	if index == l.base {
		return l.baseTerm
	}
	return l.entries[index-l.base-1].Term
}
func (l *raftLog) conflict(index uint64) (uint64, uint64) {
	if index < l.base {
		return 0, l.base + 1
	}
	if index > l.last() {
		return 0, l.last() + 1
	}
	term := l.term(index)
	for index > l.base+1 && l.term(index-1) == term {
		index--
	}
	return term, index
}

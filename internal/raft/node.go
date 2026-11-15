package raft

import (
	"errors"
	"fmt"
	"math/rand"
	"sort"
)

type Role uint8

const (
	Follower Role = iota
	Candidate
	Leader
)

type MessageType uint8

const (
	RequestVote MessageType = iota + 1
	VoteResponse
	AppendEntries
	AppendResponse
	InstallSnapshot
	SnapshotResponse
)

// RequestID 与 PrevIndex 必须带回响应，防止迟到回复推进错误的复制窗口。
// Entries 与 prev 字段同时用于心跳匹配。
type Message struct {
	Snapshot                                *Snapshot
	Chunk                                   []byte
	Checksum                                string
	Offset, NextOffset                      uint64
	Done                                    bool
	Type                                    MessageType
	From, To                                string
	Term                                    uint64
	RequestID                               uint64
	LastIndex, LastTerm                     uint64
	PrevIndex, PrevTerm                     uint64
	Entries                                 []Entry
	Commit                                  uint64
	VoteGranted, Success                    bool
	PreVote                                 bool
	MatchIndex, ConflictTerm, ConflictIndex uint64
}

type HardState struct {
	Term   uint64
	Vote   string
	Commit uint64
}

type Config struct {
	ID               string
	Peers            []string // 包含自身，创建后不可变。
	ElectionTick     int      // 每次重置在 [ElectionTick, 2*ElectionTick) 取值。
	HeartbeatTick    int
	Seed             int64
	MaxAppendEntries int // 零值使用64条。
	MaxAppendBytes   int // 零值使用64KiB；单个超限条目仍单独发送以保证追赶。
}

// Ready 是一个不可拆分的处理批次：先持久化 TruncateFrom（非零时）和
// Entries，再持久化 HardState；全部 sync 成功后才可发送 Messages、按序
// 应用 CommittedEntries，最后 Advance(ID)。崩溃一致的 WAL 批次由 Storage 实现。
// Node 不执行 IO；Runtime 通过 Storage.Save 建立 fsync 屏障。
type Ready struct {
	Snapshot         *Snapshot
	ID               uint64
	HardState        *HardState
	TruncateFrom     uint64
	Entries          []Entry
	Messages         []Message
	CommittedEntries []Entry
}

type Status struct {
	ID, Leader                       string
	Role                             Role
	Term, Commit, Applied, LastIndex uint64
}

var (
	ErrReadyPending = errors.New("raft: advance pending Ready first")
	ErrNotLeader    = errors.New("raft: not leader")
)

type progress struct {
	match, next, request, sentLast uint64
	offset                         uint64
	inflight                       bool
	sent                           Message
	active                         bool
}

type Node struct {
	snapshot                                      Snapshot
	snapshotHash                                  string
	installing                                    *snapshotTransfer
	restore                                       *Snapshot
	id                                            string
	peers                                         []string
	members                                       map[string]bool
	role                                          Role
	leader                                        string
	hs, stable                                    HardState
	log                                           raftLog
	applied                                       uint64
	dirty                                         uint64
	messages                                      []Message
	votes                                         map[string]bool
	progress                                      map[string]*progress
	rng                                           *rand.Rand
	electionTick, heartbeatTick, elapsed, timeout int
	sequence, batch                               uint64
	pending                                       *Ready
	preElection                                   bool
	quorumElapsed                                 int
	maxAppendEntries, maxAppendBytes              int
}

// New 恢复完整未压缩日志。applied 必须来自持久 FSM 的应用水位，不能把
// 未提交尾部当作已应用；Commit 必须是已持久化的提交水位。
func New(c Config, hs HardState, entries []Entry, applied uint64) (*Node, error) {
	return NewWithSnapshot(c, hs, entries, applied, Snapshot{})
}

func NewWithSnapshot(c Config, hs HardState, entries []Entry, applied uint64, snap Snapshot) (*Node, error) {
	members := make(map[string]bool, len(c.Peers))
	for _, peer := range c.Peers {
		if peer == "" || members[peer] {
			return nil, errors.New("raft: empty or duplicate member")
		}
		members[peer] = true
	}
	if !members[c.ID] || c.HeartbeatTick < 1 || c.ElectionTick <= c.HeartbeatTick {
		return nil, errors.New("raft: invalid membership or tick configuration")
	}
	if (snap.Index == 0) != (snap.Term == 0) || (hs.Vote != "" && !members[hs.Vote]) || (hs.Term == 0 && hs.Vote != "") || applied > hs.Commit || hs.Commit > snap.Index+uint64(len(entries)) || applied < snap.Index || snap.Term > hs.Term || snap.Index > hs.Commit {
		return nil, errors.New("raft: invalid recovered hard state")
	}
	lastTerm := snap.Term
	for i, e := range entries {
		if e.Index != snap.Index+uint64(i+1) || e.Term == 0 || e.Term < lastTerm || e.Term > hs.Term || (e.Type != EntryCommand && e.Type != EntryBarrier) {
			return nil, fmt.Errorf("raft: invalid recovered entry at index %d", i+1)
		}
		lastTerm = e.Term
	}
	if c.MaxAppendEntries < 0 || c.MaxAppendBytes < 0 {
		return nil, errors.New("raft: invalid append limits")
	}
	if c.MaxAppendEntries == 0 {
		c.MaxAppendEntries = 64
	}
	if c.MaxAppendBytes == 0 {
		c.MaxAppendBytes = 64 * 1024
	}
	n := &Node{maxAppendEntries: c.MaxAppendEntries, maxAppendBytes: c.MaxAppendBytes, id: c.ID, peers: append([]string(nil), c.Peers...), members: members, hs: hs, stable: hs, snapshot: cloneSnapshot(snap), snapshotHash: snapshotChecksum(snap.Data), log: raftLog{entries: cloneEntries(entries), base: snap.Index, baseTerm: snap.Term}, applied: applied, rng: rand.New(rand.NewSource(c.Seed)), electionTick: c.ElectionTick, heartbeatTick: c.HeartbeatTick}
	n.resetTimer()
	return n, nil
}

func (n *Node) Status() Status {
	return Status{n.id, n.leader, n.role, n.hs.Term, n.hs.Commit, n.applied, n.log.last()}
}
func (n *Node) resetTimer()   { n.elapsed = 0; n.timeout = n.electionTick + n.rng.Intn(n.electionTick) }
func (n *Node) quorum() int   { return len(n.peers)/2 + 1 }
func (n *Node) blocked() bool { return n.pending != nil }

func (n *Node) Tick() error {
	if n.blocked() {
		return ErrReadyPending
	}
	n.elapsed++
	if n.role == Leader {
		n.quorumElapsed++
		if n.quorumElapsed >= n.electionTick {
			active := 1
			for _, peer := range n.peers {
				if peer != n.id && n.progress[peer].active {
					active++
				}
			}
			if active < n.quorum() {
				n.follower(n.hs.Term, "")
				return nil
			}
			n.quorumElapsed = 0
			for _, p := range n.progress {
				p.active = false
			}
		}
		if n.elapsed >= n.heartbeatTick {
			n.elapsed = 0
			for _, peer := range n.peers {
				if peer == n.id {
					continue
				}
				p := n.progress[peer]
				if p.inflight {
					// 重传同一个有界请求，迟到响应仍可释放窗口。
					n.send(p.sent)
				} else {
					n.sendAppend(peer)
				}
			}
		}
	} else if n.elapsed >= n.timeout {
		n.preCampaign()
	}
	return nil
}

func (n *Node) preCampaign() {
	n.role = Follower
	n.leader = ""
	n.preElection = true
	n.votes = map[string]bool{n.id: true}
	n.resetTimer()
	if n.quorum() == 1 {
		n.campaign()
		return
	}
	for _, peer := range n.peers {
		if peer != n.id {
			n.send(Message{Type: RequestVote, PreVote: true, Term: n.hs.Term + 1, To: peer, LastIndex: n.log.last(), LastTerm: n.log.term(n.log.last())})
		}
	}
}

func (n *Node) campaign() {
	n.preElection = false
	n.role = Candidate
	n.leader = ""
	n.hs.Term++
	n.hs.Vote = n.id
	n.votes = map[string]bool{n.id: true}
	n.resetTimer()
	if n.quorum() == 1 {
		n.becomeLeader()
		return
	}
	for _, peer := range n.peers {
		if peer != n.id {
			n.send(Message{Type: RequestVote, To: peer, LastIndex: n.log.last(), LastTerm: n.log.term(n.log.last())})
		}
	}
}
func (n *Node) follower(term uint64, leader string) {
	if term > n.hs.Term {
		n.hs.Term = term
		n.hs.Vote = ""
	}
	n.role = Follower
	n.preElection = false
	n.leader = leader
	n.votes = nil
	n.progress = nil
	n.resetTimer()
}
func (n *Node) becomeLeader() {
	n.role = Leader
	n.leader = n.id
	n.elapsed = 0
	n.quorumElapsed = 0
	n.progress = make(map[string]*progress, len(n.peers))
	for _, peer := range n.peers {
		n.progress[peer] = &progress{next: n.log.last() + 1}
	}
	// 当前任期屏障让旧任期前缀随多数复制安全提交。
	n.appendLocal(EntryBarrier, nil, "")
	n.broadcast()
}
func (n *Node) appendLocal(kind EntryType, command []byte, requestID string) uint64 {
	index := n.log.last() + 1
	n.markDirty(index)
	n.log.entries = append(n.log.entries, Entry{index, n.hs.Term, kind, append([]byte(nil), command...), requestID})
	n.progress[n.id].match = index
	n.progress[n.id].next = index + 1
	n.maybeCommit()
	return index
}
func (n *Node) Propose(kind EntryType, command []byte, requestID string) (uint64, error) {
	if n.blocked() {
		return 0, ErrReadyPending
	}
	if n.role != Leader {
		return 0, ErrNotLeader
	}
	if kind != EntryCommand && kind != EntryBarrier {
		return 0, errors.New("raft: invalid entry type")
	}
	index := n.appendLocal(kind, command, requestID)
	n.broadcast()
	return index, nil
}
func (n *Node) markDirty(index uint64) {
	if n.dirty == 0 || index < n.dirty {
		n.dirty = index
	}
}
func (n *Node) send(m Message) {
	m.From = n.id
	if !m.PreVote {
		m.Term = n.hs.Term
	}
	n.messages = append(n.messages, m)
}
func (n *Node) broadcast() {
	for _, peer := range n.peers {
		if peer != n.id {
			n.sendAppend(peer)
		}
	}
}
func (n *Node) sendAppend(peer string) {
	p := n.progress[peer]
	if p.inflight {
		return
	}
	if p.next <= n.log.base {
		n.sendSnapshot(peer)
		return
	}
	end := p.next - 1
	size := 0
	for end < n.log.last() && end-(p.next-1) < uint64(n.maxAppendEntries) {
		e := n.log.entries[end-n.log.base]
		// 以条目固定字段和正文估算批次；此限制不代表 JSON 编码后的字节上限。
		entrySize := 64 + len(e.Command) + len(e.RequestID)
		if size > 0 && size+entrySize > n.maxAppendBytes {
			break
		}
		size += entrySize
		end++
	}
	n.sequence++
	p.request = n.sequence
	p.sentLast = end
	p.inflight = true
	p.sent = Message{Type: AppendEntries, To: peer, RequestID: p.request, PrevIndex: p.next - 1, PrevTerm: n.log.term(p.next - 1), Entries: cloneEntries(n.log.entries[p.next-1-n.log.base : end-n.log.base]), Commit: n.hs.Commit}
	n.send(p.sent)
}
func (n *Node) maybeCommit() bool {
	matches := make([]uint64, 0, len(n.peers))
	for _, peer := range n.peers {
		matches = append(matches, n.progress[peer].match)
	}
	sort.Slice(matches, func(i, j int) bool { return matches[i] > matches[j] })
	index := matches[n.quorum()-1]
	if index > n.hs.Commit && n.log.term(index) == n.hs.Term {
		n.hs.Commit = index
		return true
	}
	return false
}

func (n *Node) Step(m Message) error {
	if n.blocked() {
		return ErrReadyPending
	}
	if m.To != n.id || !n.members[m.From] || m.From == n.id || m.Type < RequestVote || m.Type > SnapshotResponse {
		return errors.New("raft: invalid message envelope")
	}
	// 预投票不写任期/投票，也不重置选举计时；隔离节点不能抬高健康集群任期。
	if m.PreVote {
		if m.Type == RequestVote {
			lastTerm := n.log.term(n.log.last())
			fresh := m.LastTerm > lastTerm || (m.LastTerm == lastTerm && m.LastIndex >= n.log.last())
			lease := n.role == Leader || (n.leader != "" && n.elapsed < n.electionTick)
			grant := m.Term >= n.hs.Term+1 && fresh && !lease
			term := n.hs.Term
			if grant {
				term = m.Term
			}
			n.send(Message{Type: VoteResponse, PreVote: true, Term: term, To: m.From, RequestID: m.RequestID, VoteGranted: grant})
		} else if m.Type == VoteResponse {
			if !m.VoteGranted && m.Term > n.hs.Term {
				n.follower(m.Term, "")
			}
			if n.preElection && m.VoteGranted && m.Term == n.hs.Term+1 {
				n.votes[m.From] = true
				if len(n.votes) >= n.quorum() {
					n.campaign()
				}
			}
		} else {
			return errors.New("raft: invalid pre-vote message")
		}
		return nil
	}
	// 即便 RPC 已过期，更高任期仍必须先令当前 leader 退位。
	if m.Term > n.hs.Term {
		n.follower(m.Term, "")
	}
	if m.Term < n.hs.Term {
		if m.Type == RequestVote {
			n.send(Message{Type: VoteResponse, To: m.From, RequestID: m.RequestID})
		}
		if m.Type == InstallSnapshot {
			n.send(Message{Type: SnapshotResponse, To: m.From, RequestID: m.RequestID})
		}
		if m.Type == AppendEntries {
			n.send(Message{Type: AppendResponse, To: m.From, RequestID: m.RequestID})
		}
		return nil
	}
	switch m.Type {
	case RequestVote:
		lastTerm := n.log.term(n.log.last())
		upToDate := m.LastTerm > lastTerm || (m.LastTerm == lastTerm && m.LastIndex >= n.log.last())
		grant := (n.hs.Vote == "" || n.hs.Vote == m.From) && upToDate
		if grant {
			n.hs.Vote = m.From
			n.resetTimer()
		}
		n.send(Message{Type: VoteResponse, To: m.From, RequestID: m.RequestID, VoteGranted: grant})
	case VoteResponse:
		if n.role == Candidate && m.VoteGranted {
			n.votes[m.From] = true
			if len(n.votes) >= n.quorum() {
				n.becomeLeader()
			}
		}
	case InstallSnapshot:
		return n.receiveSnapshot(m)
	case SnapshotResponse:
		return n.snapshotResponse(m)
	case AppendEntries:
		return n.receiveAppend(m)
	case AppendResponse:
		if n.role != Leader {
			return nil
		}
		p := n.progress[m.From]
		if m.RequestID == 0 || m.RequestID != p.request || !p.inflight {
			return nil
		}
		p.active = true
		if m.Success {
			// 旧成功回复仍证明同任期前缀，允许高延迟链路推进。
			if m.MatchIndex != p.sentLast {
				return errors.New("raft: append response match differs from request")
			}
			p.inflight = false
			if m.MatchIndex > p.match {
				p.match = m.MatchIndex
				p.next = p.match + 1
			}
			if n.maybeCommit() {
				n.broadcast()
			}
			if p.next <= n.log.last() || p.sent.Commit < n.hs.Commit {
				n.sendAppend(m.From)
			}
		} else {
			// 只接受仍对应当前探测位置的拒绝，避免心跳使高延迟拒绝永久过期。
			if m.PrevIndex != p.next-1 || m.PrevIndex < p.match {
				return nil
			}
			next := m.ConflictIndex
			if m.ConflictTerm != 0 {
				for i := n.log.last(); i > n.log.base; i-- {
					if n.log.term(i) == m.ConflictTerm {
						next = i + 1
						break
					}
				}
			}
			if next == 0 {
				next = 1
			}
			if next >= p.next {
				next = p.next - 1
			}
			if next <= p.match {
				next = p.match + 1
			}
			p.next = next
			p.inflight = false
			n.sendAppend(m.From)
		}
	}
	return nil
}
func (n *Node) receiveAppend(m Message) error {
	// 传输解码后仍须验证日志形状，否则无法安全交给持久层。
	previousTerm := m.PrevTerm
	for i, e := range m.Entries {
		if e.Index != m.PrevIndex+uint64(i)+1 || e.Term == 0 || e.Term < previousTerm || e.Term > m.Term || (e.Type != EntryCommand && e.Type != EntryBarrier) {
			return errors.New("raft: invalid append entries")
		}
		previousTerm = e.Term
	}
	n.follower(m.Term, m.From)
	r := Message{Type: AppendResponse, To: m.From, RequestID: m.RequestID, PrevIndex: m.PrevIndex}
	if m.PrevIndex < n.log.base || m.PrevIndex > n.log.last() || n.log.term(m.PrevIndex) != m.PrevTerm {
		r.ConflictTerm, r.ConflictIndex = n.log.conflict(m.PrevIndex)
		n.send(r)
		return nil
	}
	for i, e := range m.Entries {
		if e.Index > n.log.last() || n.log.term(e.Index) != e.Term {
			if e.Index <= n.hs.Commit {
				return errors.New("raft: append conflicts with committed prefix")
			}
			n.markDirty(e.Index)
			n.log.entries = append(n.log.entries[:e.Index-1-n.log.base], cloneEntries(m.Entries[i:])...)
			break
		}
	}
	// 不能用本地尾部推进 commit：短 RPC 未证明 leader 匹配该尾部。
	matched := m.PrevIndex + uint64(len(m.Entries))
	commit := min(m.Commit, matched)
	if commit > n.hs.Commit {
		n.hs.Commit = commit
	}
	r.Success = true
	r.MatchIndex = matched
	n.send(r)
	return nil
}

func cloneReady(r Ready) Ready {
	if r.Snapshot != nil {
		snap := cloneSnapshot(*r.Snapshot)
		r.Snapshot = &snap
	}
	if r.HardState != nil {
		hs := *r.HardState
		r.HardState = &hs
	}
	r.Entries = cloneEntries(r.Entries)
	r.CommittedEntries = cloneEntries(r.CommittedEntries)
	r.Messages = append([]Message(nil), r.Messages...)
	for i := range r.Messages {
		r.Messages[i].Entries = cloneEntries(r.Messages[i].Entries)
		r.Messages[i].Chunk = append([]byte(nil), r.Messages[i].Chunk...)
		if r.Messages[i].Snapshot != nil {
			snap := cloneSnapshot(*r.Messages[i].Snapshot)
			r.Messages[i].Snapshot = &snap
		}
	}
	return r
}

// Ready 返回 ID=0 表示没有待处理工作。非空批次在 Advance 前保持不变。
func (n *Node) Ready() Ready {
	if n.pending != nil {
		return cloneReady(*n.pending)
	}
	if n.restore == nil && n.hs == n.stable && n.dirty == 0 && len(n.messages) == 0 && n.applied == n.hs.Commit {
		return Ready{}
	}
	n.batch++
	r := Ready{Snapshot: n.restore, ID: n.batch, Messages: n.messages, CommittedEntries: cloneEntries(n.log.entries[n.applied-n.log.base : n.hs.Commit-n.log.base])}
	if n.hs != n.stable {
		hs := n.hs
		r.HardState = &hs
	}
	if n.restore != nil {
		r.Entries = cloneEntries(n.log.entries)
	}
	if n.dirty != 0 {
		r.TruncateFrom = n.dirty
		r.Entries = cloneEntries(n.log.entries[n.dirty-1-n.log.base:])
	}
	n.pending = &r
	return cloneReady(r)
}

// Advance 确认整个批次已持久化、消息已交给传输、提交项已应用。
// IO 失败时不能 Advance；应停节点，恢复持久状态后再创建 Node。
func (n *Node) Advance(id uint64) error {
	if n.pending == nil || n.pending.ID != id {
		return errors.New("raft: invalid Ready acknowledgement")
	}
	n.restore = nil
	n.stable = n.hs
	n.applied = n.hs.Commit
	n.dirty = 0
	n.messages = nil
	n.pending = nil
	return nil
}

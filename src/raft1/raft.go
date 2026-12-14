package raft

// The file ../raftapi/raftapi.go defines the interface that raft must
// expose to servers (or the tester), but see comments below for each
// of these functions for more details.
//
// In addition,  Make() creates a new raft peer that implements the
// raft interface.


import (
	"bytes"
	"math/rand"
	"sync"
	"time"

	"6.5840/labgob"
	"6.5840/labrpc"
	"6.5840/raftapi"
	"6.5840/tester1"
)

const (
	FOLLOWER = 0
	CANDIDATE = 1
	LEADER = 2
)

// A Go object implementing a single Raft peer.
type Raft struct {
	mu        sync.Mutex          // Lock to protect shared access to this peer's state
	peers     []*labrpc.ClientEnd // RPC end points of all peers
	persister *tester.Persister   // Object to hold this peer's persisted state
	me        int                 // this peer's index into peers[]

	// Your data here (3A, 3B, 3C).
	//presistent state on all servers
	currentTerm int
	votedFor    int
	// 3B
	log         []LogEntry
	applyCh chan raftapi.ApplyMsg
    snapshotCh chan raftapi.ApplyMsg

	//volatile state on all servers
	commitIndex int
	lastApplied int

	//volatile state on leaders
	nextIndex  []int
	matchIndex []int

	state int // 0 for follower, 1 for candidate, 2 for leader

	electionTimeout time.Duration
	heartbeatTimeout time.Duration
	electionResetTime time.Time

    lastIncludedIndex int
    lastIncludedTerm  int

    snapshot []byte

	// Look at the paper's Figure 2 for a description of what
	// state a Raft server must maintain.

}

func (rf *Raft) lastLogIndexLocked() int {
    return rf.lastIncludedIndex + len(rf.log) - 1
}

func (rf *Raft) getLogIndexLocked(index int) int {
    return index - rf.lastIncludedIndex
}

func (rf *Raft) getLogEntryLocked(index int) LogEntry {
    return rf.log[index-rf.lastIncludedIndex]
}

func (rf *Raft) getLastLogIndexLocked() int {
    return rf.lastIncludedIndex + len(rf.log) - 1
}

// return currentTerm and whether this server
// believes it is the leader.
func (rf *Raft) GetState() (int, bool) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	var term int
	var isleader bool
	// Your code here (3A).
	term = rf.currentTerm
	isleader = (rf.state == LEADER)

	return term, isleader
}

// save Raft's persistent state to stable storage,
// where it can later be retrieved after a crash and restart.
// see paper's Figure 2 for a description of what should be persistent.
// before you've implemented snapshots, you should pass nil as the
// second argument to persister.Save().
// after you've implemented snapshots, pass the current snapshot
// (or nil if there's not yet a snapshot).
func (rf *Raft) persist() {
	// Your code here (3C).
	// Example:
	w := new(bytes.Buffer)
	e := labgob.NewEncoder(w)
	// e.Encode(rf.xxx)
	// e.Encode(rf.yyy)
    if err := e.Encode(rf.currentTerm); err != nil {
        panic(err)
    }

    if err := e.Encode(rf.votedFor); err != nil {
        panic(err)
    }

    if err := e.Encode(rf.log); err != nil {
        panic(err)
    }

    if err := e.Encode(rf.lastIncludedIndex); err != nil {
        panic(err)
    }

    if err := e.Encode(rf.lastIncludedTerm); err != nil {
        panic(err)
    }

    raftstate := w.Bytes()
	rf.persister.Save(raftstate, rf.snapshot)
}


// restore previously persisted state.
func (rf *Raft) readPersist(data []byte) {
	if data == nil || len(data) < 1 { // bootstrap without any state?
		return
	}
	// Your code here (3C).
	// Example:
	r := bytes.NewBuffer(data)
	d := labgob.NewDecoder(r)
	// var xxx
	// var yyy
    var currentTerm int
    var votedFor int
    var log []LogEntry
    var lastIncludedIndex int
    var lastIncludedTerm int

    if err := d.Decode(&currentTerm); err != nil {
        panic(err)
    }

    if err := d.Decode(&votedFor); err != nil {
        panic(err)
    }

    if err := d.Decode(&log); err != nil {
        panic(err)
    }

    if err := d.Decode(&lastIncludedIndex); err != nil {
        panic(err)
    }

    if err := d.Decode(&lastIncludedTerm); err != nil {
        panic(err)
    }

    rf.lastIncludedIndex = lastIncludedIndex
    rf.lastIncludedTerm = lastIncludedTerm

    rf.currentTerm = currentTerm
    rf.votedFor = votedFor
    rf.log = log
	// if d.Decode(&xxx) != nil ||
	//    d.Decode(&yyy) != nil {
	//   error...
	// } else {
	//   rf.xxx = xxx
	//   rf.yyy = yyy
	// }
}

// how many bytes in Raft's persisted log?
func (rf *Raft) PersistBytes() int {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	return rf.persister.RaftStateSize()
}


// the service says it has created a snapshot that has
// all info up to and including index. this means the
// service no longer needs the log through (and including)
// that index. Raft should now trim its log as much as possible.
func (rf *Raft) Snapshot(index int, snapshot []byte) {
	// Your code here (3D).
    rf.mu.Lock()
    defer rf.mu.Unlock()
    
    if index <= rf.lastIncludedIndex {
        return
    }

    if index > rf.lastApplied || index > rf.commitIndex {
        return
    }

    pos := index - rf.lastIncludedIndex

    if pos < 0 || pos >= len(rf.log) {
        return
    }

    term := rf.log[pos].Term
    
    // 4. 复制保留的日志，释放旧底层数组
    newLog := make([]LogEntry, 1, len(rf.log)-pos)
    newLog[0] = LogEntry{Term: term}
    newLog = append(newLog, rf.log[pos+1:]...)

    rf.log = newLog

    // 5. 更新 Snapshot 边界
    rf.lastIncludedIndex = index
    rf.lastIncludedTerm = term

    // 6. 持久化
    rf.snapshot = append([]byte(nil), snapshot...)
    rf.persist()

}

type InstallSnapshotArgs struct {
    Term              int
    LeaderId          int
    LastIncludedIndex int
    LastIncludedTerm  int
    Data              []byte
}

type InstallSnapshotReply struct {
    Term int
}



type LogEntry struct {
	Term    int
	Command interface{}
}

// example RequestVote RPC arguments structure.
// field names must start with capital letters!
type RequestVoteArgs struct {
	// Your data here (3A, 3B).
	Term         int
	CandidateId  int
	LastLogIndex int
	LastLogTerm  int
}

// example RequestVote RPC reply structure.
// field names must start with capital letters!
type RequestVoteReply struct {
	// Your data here (3A).
	Term        int
	VoteGranted bool
}

func (rf *Raft) RequestVote(args *RequestVoteArgs, reply *RequestVoteReply) {
    rf.mu.Lock()
    defer rf.mu.Unlock()

    // 1. Reject if candidate's term is stale
    if args.Term < rf.currentTerm {
        reply.Term = rf.currentTerm
        reply.VoteGranted = false
        return
    }

    // 2. If candidate's term is newer, update current term
    if args.Term > rf.currentTerm {
        rf.currentTerm = args.Term
        rf.votedFor = -1
        rf.state = FOLLOWER
        rf.persist()
    }

    reply.Term = rf.currentTerm

    // 3. Get receiver's last log entry
    lastLogIndex := rf.getLastLogIndexLocked()
    lastLogTerm := rf.getLogEntryLocked(lastLogIndex).Term

    // 4. Check whether candidate's log is at least as up-to-date
    candidateUpToDate :=
        args.LastLogTerm > lastLogTerm ||
            (args.LastLogTerm == lastLogTerm &&
                args.LastLogIndex >= lastLogIndex)

    // 5. Grant vote only if both conditions are satisfied
    if (rf.votedFor == -1 || rf.votedFor == args.CandidateId) &&
        candidateUpToDate {

        rf.votedFor = args.CandidateId
        reply.VoteGranted = true

        rf.persist()

        // Reset election timeout after granting vote
        rf.electionResetTime = time.Now()
    } else {
        reply.VoteGranted = false
    }
}

// example code to send a RequestVote RPC to a server.
// server is the index of the target server in rf.peers[].
// expects RPC arguments in args.
// fills in *reply with RPC reply, so caller should
// pass &reply.
// the types of the args and reply passed to Call() must be
// the same as the types of the arguments declared in the
// handler function (including whether they are pointers).
//
// The labrpc package simulates a lossy network, in which servers
// may be unreachable, and in which requests and replies may be lost.
// Call() sends a request and waits for a reply. If a reply arrives
// within a timeout interval, Call() returns true; otherwise
// Call() returns false. Thus Call() may not return for a while.
// A false return can be caused by a dead server, a live server that
// can't be reached, a lost request, or a lost reply.
//
// Call() is guaranteed to return (perhaps after a delay) *except* if the
// handler function on the server side does not return.  Thus there
// is no need to implement your own timeouts around Call().
//
// look at the comments in ../labrpc/labrpc.go for more details.
//
// if you're having trouble getting RPC to work, check that you've
// capitalized all field names in structs passed over RPC, and
// that the caller passes the address of the reply struct with &, not
// the struct itself.
func (rf *Raft) sendRequestVote(server int, args *RequestVoteArgs, reply *RequestVoteReply) bool {
	ok := rf.peers[server].Call("Raft.RequestVote", args, reply)
	return ok
}


// the service using Raft (e.g. a k/v server) wants to start
// agreement on the next command to be appended to Raft's log. if this
// server isn't the leader, returns false. otherwise start the
// agreement and return immediately. there is no guarantee that this
// command will ever be committed to the Raft log, since the leader
// may fail or lose an election.
//
// the first return value is the index that the command will appear at
// if it's ever committed. the second return value is the current
// term. the third return value is true if this server believes it is
// the leader.
func (rf *Raft) Start(command interface{}) (int, int, bool) {
	// index := -1
	// term := -1
	// isLeader := true

	// Your code here (3B).
	rf.mu.Lock()
	

	if rf.state != LEADER {
		term := rf.currentTerm
		rf.mu.Unlock()
		return -1, term, false
	}

	term := rf.currentTerm
	
	rf.log = append(rf.log, LogEntry{Term: term, Command: command})
    rf.persist()
	index := rf.getLastLogIndexLocked()

	rf.matchIndex[rf.me] = index
	rf.nextIndex[rf.me] = index + 1
    rf.advanceCommitIndexLocked()
	rf.mu.Unlock()

	go rf.broadcastAppendEntries()

	return index, term, true
}

func (rf *Raft) heartbeatTicker() {
    ticker := time.NewTicker(100 * time.Millisecond)
    defer ticker.Stop()

    for range ticker.C {
        rf.mu.Lock()
        isLeader := rf.state == LEADER
        rf.mu.Unlock()

        if isLeader {
            rf.broadcastAppendEntries()
        }
    }
}

type AppendEntriesArgs struct {
    Term         int
    LeaderId     int
    PrevLogIndex int
    PrevLogTerm  int
    Entries      []LogEntry
    LeaderCommit int
}

type AppendEntriesReply struct {
    Term    int
    Success bool

    ConflictTerm  int
    ConflictIndex int
}

func (rf *Raft) AppendEntries(
    args *AppendEntriesArgs,
    reply *AppendEntriesReply,
) {
    rf.mu.Lock()
    defer rf.mu.Unlock()

    // 1. Reject stale term
    if args.Term < rf.currentTerm {
        reply.Term = rf.currentTerm
        reply.Success = false
        return
    }

    // 2. Update term and become follower
    if args.Term > rf.currentTerm {
        rf.currentTerm = args.Term
        rf.votedFor = -1
        rf.persist()
    }

    rf.state = FOLLOWER
    rf.electionResetTime = time.Now()

    reply.Term = rf.currentTerm

    lastLogIndex := rf.getLastLogIndexLocked()

    // Follower 的日志不够长
    if args.PrevLogIndex > lastLogIndex {
        reply.Success = false
        reply.ConflictTerm = -1
        reply.ConflictIndex = lastLogIndex + 1
        return
    }

    //follower 的日志已经被 snapshot 截断了，无法匹配 PrevLogIndex, 让leader 判断要不要发送snapshot
    if args.PrevLogIndex < rf.lastIncludedIndex {
        reply.Success = false
        reply.ConflictTerm = -1
        reply.ConflictIndex = rf.lastIncludedIndex + 1
        return
    }

    // 4. Check PrevLogTerm
    prevEntry := rf.getLogEntryLocked(args.PrevLogIndex)

    // PrevLogIndex 存在，但是 term 不匹配
    if prevEntry.Term != args.PrevLogTerm {
        reply.Success = false

        conflictTerm := rf.getLogEntryLocked(args.PrevLogIndex).Term
        reply.ConflictTerm = conflictTerm

        // 找到 Follower 中该 term 第一次出现的位置
        conflictIndex := args.PrevLogIndex
        for conflictIndex > rf.lastIncludedIndex &&
            rf.getLogEntryLocked(conflictIndex-1).Term == conflictTerm {
            conflictIndex--
        }

        reply.ConflictIndex = conflictIndex
        return
    }

    logChanged := false
    // 5. Find conflicting entries and append
    for i, entry := range args.Entries {
        index := args.PrevLogIndex + 1 + i

        if index > rf.getLastLogIndexLocked() {
            rf.log = append(rf.log, args.Entries[i:]...)
            logChanged = true
            break
        }

        // 将绝对 index 转换为 rf.log 的切片下标
        sliceIndex := rf.getLogIndexLocked(index)

        if rf.log[sliceIndex].Term != entry.Term {
			//先截断，在尾部增加
            rf.log = rf.log[:sliceIndex]
            rf.log = append(rf.log, args.Entries[i:]...)
            logChanged = true
            break
        }
    }

    if logChanged {
        rf.persist()
    }

    // 6. Update commitIndex
    lastLogIndex = rf.getLastLogIndexLocked()

    if args.LeaderCommit > rf.commitIndex {
        rf.commitIndex = min(args.LeaderCommit, lastLogIndex)
    }

    reply.Success = true
}

func (rf *Raft) sendAppendEntries(
    server int,
    args *AppendEntriesArgs,
    reply *AppendEntriesReply,
) bool {
    return rf.peers[server].Call(
        "Raft.AppendEntries",
        args,
        reply,
    )
}

// leader 发送 InstallSnapshot RPC 给 follower
func (rf *Raft) sendInstallSnapshot(server int) {
    rf.mu.Lock()

    args := InstallSnapshotArgs{
        Term:              rf.currentTerm,
        LeaderId:          rf.me,
        LastIncludedIndex: rf.lastIncludedIndex,
        LastIncludedTerm:  rf.lastIncludedTerm,
        Data:              append([]byte(nil), rf.snapshot...),
    }

    term := rf.currentTerm

    rf.mu.Unlock()

    var reply InstallSnapshotReply

    ok := rf.peers[server].Call(
        "Raft.InstallSnapshot",
        &args,
        &reply,
    )

    if !ok {
        return
    }

    rf.mu.Lock()
    defer rf.mu.Unlock()

    if rf.currentTerm != term || rf.state != LEADER {
        return
    }

    if reply.Term > rf.currentTerm {
        rf.currentTerm = reply.Term
        rf.votedFor = -1
        rf.state = FOLLOWER
        rf.persist()
        return
    }
    // 安装 Snapshot 成功后，更新 nextIndex 和 matchIndex
    if rf.nextIndex[server] <= args.LastIncludedIndex {
        rf.matchIndex[server] = max(
            rf.matchIndex[server],
            args.LastIncludedIndex,
        )

        rf.nextIndex[server] = max(
            rf.nextIndex[server],
            args.LastIncludedIndex+1,
        )
    }
}

func (rf *Raft) InstallSnapshot(
    args *InstallSnapshotArgs,
    reply *InstallSnapshotReply,
) {
    rf.mu.Lock()
    

    termChanged := false

    reply.Term = rf.currentTerm

    if args.Term < rf.currentTerm {
        rf.mu.Unlock()
        return
    }

    if args.Term > rf.currentTerm {
        rf.currentTerm = args.Term
        rf.votedFor = -1
        termChanged = true
    }

    rf.state = FOLLOWER
    rf.electionResetTime = time.Now()

    reply.Term = rf.currentTerm

    // 判断snapshot是否过期
    if args.LastIncludedIndex <= rf.lastIncludedIndex {
        if termChanged {
            rf.persist()
        }
        rf.mu.Unlock()
        return
    }

    // 后面处理日志保留、Snapshot 安装
    //dummy entry
    newLog := []LogEntry{
        {Term: args.LastIncludedTerm},
    }

    //oldindex 之前的日志可以丢弃，保留 oldindex 之后的日志
    oldIndex := args.LastIncludedIndex - rf.lastIncludedIndex

    if oldIndex >= 0 && oldIndex < len(rf.log) {
        if rf.log[oldIndex].Term == args.LastIncludedTerm {
            newLog = append(newLog, rf.log[oldIndex+1:]...)
        }
    }

    rf.log = newLog
    // 更新 Snapshot 边界
    rf.lastIncludedIndex = args.LastIncludedIndex
    rf.lastIncludedTerm = args.LastIncludedTerm

    rf.snapshot = append([]byte(nil), args.Data...)

    // 安装snapshot后，follwer 已经拥有了lastIncludedIndex的日志，commitIndex 也要更新
    if rf.commitIndex < rf.lastIncludedIndex {
        rf.commitIndex = rf.lastIncludedIndex
    }
    
    msg := raftapi.ApplyMsg{
        SnapshotValid: true,
        Snapshot:      rf.snapshot,
        SnapshotIndex: rf.lastIncludedIndex,
        SnapshotTerm:  rf.lastIncludedTerm,
    }
    rf.persist()
    rf.mu.Unlock()

    rf.snapshotCh <- msg

    
}

func (rf *Raft) replicateOnePeer(server int) {
    rf.mu.Lock()

    if rf.state != LEADER {
        rf.mu.Unlock()
        return
    }

    if rf.nextIndex[server] <= rf.lastIncludedIndex {
        //send snapshot
        rf.mu.Unlock()
        go rf.sendInstallSnapshot(server)
        
        return
    }

    term := rf.currentTerm
    next := rf.nextIndex[server]

    // nextIndex 指向下一条需要发送的日志
    prevLogIndex := next - 1
    prevLogTerm := rf.getLogEntryLocked(prevLogIndex).Term

    // 复制需要发送的日志
    nextIndex := rf.getLogIndexLocked(next)

    entries := append(
        []LogEntry(nil),
        rf.log[nextIndex:]...,
    )

    args := AppendEntriesArgs{
        Term:         term,
        LeaderId:     rf.me,
        PrevLogIndex: prevLogIndex,
        PrevLogTerm:  prevLogTerm,
        Entries:      entries,
        LeaderCommit: rf.commitIndex,
    }

    rf.mu.Unlock()

    // RPC 不能在持有 rf.mu 的情况下调用
    reply := AppendEntriesReply{}

    ok := rf.sendAppendEntries(server, &args, &reply)
    if !ok {
        return
    }

    rf.mu.Lock()
    defer rf.mu.Unlock()

    // 对方的 Term 更高
    if reply.Term > rf.currentTerm {
        rf.currentTerm = reply.Term
        rf.votedFor = -1
        rf.state = FOLLOWER
        rf.electionResetTime = time.Now()
        rf.persist()
        return
    }

	// 防止旧 RPC 的响应修改新一轮选举的状态
    if rf.currentTerm != term || rf.state != LEADER {
        return
    }

    if reply.Success {
        // Follower 确认复制成功
        match := prevLogIndex + len(entries)

        if match > rf.matchIndex[server] {
            rf.matchIndex[server] = match
        }

        rf.nextIndex[server] = rf.matchIndex[server] + 1

        // 检查是否可以提交日志
        rf.advanceCommitIndexLocked()

    }

    if !reply.Success {
        // 防止过期 RPC 的失败响应覆盖更新的 nextIndex
        if rf.nextIndex[server] != next {
            return
        }

        if reply.ConflictTerm == -1 {
            // Follower 日志太短
            rf.nextIndex[server] = reply.ConflictIndex
        } else {
            // 在 Leader 的日志中查找 ConflictTerm
            lastIndex := -1

            for i := rf.getLastLogIndexLocked(); i >= rf.lastIncludedIndex; i-- {
                if rf.getLogEntryLocked(i).Term == reply.ConflictTerm {
                    lastIndex = i
                    break
                }
            }

            if lastIndex != -1 {
                // Leader 也有这个 term，跳到该 term 最后一条日志之后
                rf.nextIndex[server] = lastIndex + 1
            } else {
                // Leader 没有这个 term，直接跳到 Follower 提供的位置
                rf.nextIndex[server] = reply.ConflictIndex
            }
        }

        // nextIndex 至少为 1，因为 index 0 是 dummy entry
        if rf.nextIndex[server] < 1 {
            rf.nextIndex[server] = 1
        }
    }
}

func (rf *Raft) broadcastAppendEntries() {
    for peer := range rf.peers {
        if peer == rf.me {
            continue
        }

        go rf.replicateOnePeer(peer)
    }
}

func (rf *Raft) becomeLeaderLocked() {
    rf.state = LEADER

    lastLogIndex := rf.getLastLogIndexLocked()

    rf.nextIndex = make([]int, len(rf.peers))
    rf.matchIndex = make([]int, len(rf.peers))

    for i := range rf.peers {
        rf.nextIndex[i] = lastLogIndex + 1
        rf.matchIndex[i] = 0
    }

    rf.matchIndex[rf.me] = lastLogIndex
}

func (rf *Raft) startElection() {
    rf.mu.Lock()

    // 防止 ticker 检测超时后，收到心跳又开始选举
    if rf.state == LEADER ||
        time.Since(rf.electionResetTime) < rf.electionTimeout {
        rf.mu.Unlock()
        return
    }

    // 1. 开始新一轮选举
    rf.currentTerm++
    rf.state = CANDIDATE
    rf.votedFor = rf.me

    rf.persist()

    rf.electionResetTime = time.Now()

    term := rf.currentTerm

    // 2. 构造 RequestVote 参数
    lastLogIndex := rf.getLastLogIndexLocked()
    lastLogTerm := rf.getLogEntryLocked(lastLogIndex).Term

    if lastLogIndex >= 0 {
        lastLogTerm = rf.getLogEntryLocked(lastLogIndex).Term
    }

    args := RequestVoteArgs{
        Term:         term,
        CandidateId:  rf.me,
        LastLogIndex: lastLogIndex,
        LastLogTerm:  lastLogTerm,
    }

    // 自己给自己投一票
    votes := 1

	if votes > len(rf.peers)/2 {
        rf.becomeLeaderLocked()
        rf.mu.Unlock()

        go rf.broadcastAppendEntries()
        return
    }


    rf.mu.Unlock()

    // 3. 向其他节点发送 RPC
    for peer := range rf.peers {
        if peer == rf.me {
            continue
        }

        go func(server int) {
            reply := RequestVoteReply{}

            ok := rf.sendRequestVote(server, &args, &reply)
            if !ok {
                return
            }

            rf.mu.Lock()
            defer rf.mu.Unlock()

            // 4. 发现更高的 Term
            if reply.Term > rf.currentTerm {
                rf.currentTerm = reply.Term
                rf.votedFor = -1
                rf.state = FOLLOWER
				rf.electionResetTime = time.Now()
                rf.persist()
                return
            }

            // 5. 忽略过期选举的响应
            if rf.currentTerm != term || rf.state != CANDIDATE {
                return
            }

            // 6. 统计选票
            if reply.VoteGranted {
                votes++

                // 获得多数票，成为 Leader
                if votes > len(rf.peers)/2 {
                    // 9. 成为 Leader
                    rf.becomeLeaderLocked()

                    // 10. 立即发送 AppendEntries
                    go rf.broadcastAppendEntries()
                }
            }
        }(peer)
    }
}

func (rf *Raft) ticker() {
	for true {

		// Your code here (3A)
		// Check if a leader election should be started.
		rf.mu.Lock()

		timeout := rf.state != LEADER &&
            time.Since(rf.electionResetTime) >= rf.electionTimeout

        rf.mu.Unlock()

        if timeout {
            rf.startElection()
        }

		// pause for a random amount of time between 50 and 350
		// milliseconds.
		ms := 50 + (rand.Int63() % 300)
		time.Sleep(time.Duration(ms) * time.Millisecond)
	}
}

// 调用者必须已经持有 rf.mu
func (rf *Raft) advanceCommitIndexLocked() {
    for N := rf.getLastLogIndexLocked(); N > rf.commitIndex; N-- {

        // Raft 论文 Figure 2:
        // Only commit entries from current term
        // by counting replicas.

        if rf.getLogEntryLocked(N).Term != rf.currentTerm {
            continue
        }

        count := 0

        for peer := range rf.peers {
            if rf.matchIndex[peer] >= N {
                count++
            }
        }

        if count > len(rf.peers)/2 {
            rf.commitIndex = N
            break
        }
    }
}

func (rf *Raft) applier() {
    ticker := time.NewTicker(10 * time.Millisecond)
    defer ticker.Stop()

    for {
        select {
        case snapshot := <-rf.snapshotCh:
            rf.mu.Lock()

            // 丢弃已经过期的 Snapshot
            if snapshot.SnapshotIndex <= rf.lastApplied {
                rf.mu.Unlock()
                continue
            }

            rf.lastApplied = snapshot.SnapshotIndex

            rf.mu.Unlock()

            rf.applyCh <- snapshot

        case <-ticker.C:
            rf.mu.Lock()

            // 已经安装了 Snapshot，但还没有应用到 Service
            if rf.lastApplied < rf.lastIncludedIndex {
                rf.mu.Unlock()
                continue
            }

            if rf.lastApplied >= rf.commitIndex {
                rf.mu.Unlock()
                continue
            }

            index := rf.lastApplied + 1
            logindex := rf.getLogIndexLocked(index)

            msg := raftapi.ApplyMsg{
                CommandValid: true,
                Command:      rf.log[logindex].Command,
                CommandIndex: index,
            }

            rf.lastApplied = index

            rf.mu.Unlock()

            rf.applyCh <- msg
        }
    }
}

// the service or tester wants to create a Raft server. the ports
// of all the Raft servers (including this one) are in peers[]. this
// server's port is peers[me]. all the servers' peers[] arrays
// have the same order. persister is a place for this server to
// save its persistent state, and also initially holds the most
// recent saved state, if any. applyCh is a channel on which the
// tester or service expects Raft to send ApplyMsg messages.
// Make() must return quickly, so it should start goroutines
// for any long-running work.
func Make(peers []*labrpc.ClientEnd, me int,
	persister *tester.Persister, applyCh chan raftapi.ApplyMsg) raftapi.Raft {
	rf := &Raft{}
	rf.peers = peers
	rf.persister = persister
	rf.me = me

	rf.applyCh = applyCh
    rf.snapshotCh = make(chan raftapi.ApplyMsg, 1)

	// Your initialization code here (3A, 3B, 3C).
	// 2. Initialize volatile state
	rf.log = []LogEntry{
    	{
        	Command: nil,
        	Term:    0,
    	},
	}
	
    rf.commitIndex = 0
    rf.lastApplied = 0

    // 3. Initialize role
	rf.currentTerm = 0
	rf.votedFor = -1
    rf.state = FOLLOWER

    // 4. Initialize election timeout
    rf.electionTimeout = time.Duration(300+rand.Intn(200)) * time.Millisecond
    rf.electionResetTime = time.Now()

	// initialize from state persisted before a crash
	rf.readPersist(persister.ReadRaftState())
    rf.snapshot = persister.ReadSnapshot()

    rf.commitIndex = rf.lastIncludedIndex
    rf.lastApplied = rf.lastIncludedIndex

	// start ticker goroutine to start elections
	go rf.ticker()
	go rf.heartbeatTicker()
	go rf.applier()

	return rf
}

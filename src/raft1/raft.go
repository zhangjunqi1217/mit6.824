package raft

// The file raftapi/raft.go defines the interface that raft must
// expose to servers (or the tester), but see comments below for each
// of these functions for more details.
//
// Make() creates a new raft peer that implements the raft interface.

import (
	//	"bytes"
	"fmt"
	"math"
	"math/rand"
	"sync"
	"sync/atomic"
	"time"

	//	"6.5840/labgob"
	"6.5840/labrpc"
	"6.5840/raftapi"
	tester "6.5840/tester1"
)

type raftState int

const (
	leader raftState = iota
	follower
	candidate
)

func (s raftState) String() string {
	switch s {
	case leader:
		return "Leader"
	case follower:
		return "Follower"
	case candidate:
		return "Candidate"
	default:
		return "Unknown"
	}
}

type Entry struct {
	Term    int
	Index   int
	Command interface{}
}

// A Go object implementing a single Raft peer.
type Raft struct {
	mu        sync.Mutex          // Lock to protect shared access to this peer's state
	peers     []*labrpc.ClientEnd // RPC end points of all peers
	persister *tester.Persister   // Object to hold this peer's persisted state
	me        int                 // this peer's index into peers[]
	dead      int32               // set by Kill()

	// Your data here (3A, 3B, 3C).
	// Look at the paper's Figure 2 for a description of what
	// state a Raft server must maintain.
	state raftState

	applyCh chan raftapi.ApplyMsg

	currentTerm int
	votedFor    int
	logs        []Entry

	commitIndex int
	lastApplied int
	nextIndex   []int
	matchIndex  []int

	heartbeatBoolen atomic.Bool
}

// return currentTerm and whether this server
// believes it is the leader.
func (rf *Raft) GetState() (int, bool) {
	// Your code here (3A).
	rf.mu.Lock()
	defer rf.mu.Unlock()
	term := rf.currentTerm
	isleader := rf.state == leader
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
	// w := new(bytes.Buffer)
	// e := labgob.NewEncoder(w)
	// e.Encode(rf.xxx)
	// e.Encode(rf.yyy)
	// raftstate := w.Bytes()
	// rf.persister.Save(raftstate, nil)
}

// restore previously persisted state.
func (rf *Raft) readPersist(data []byte) {
	if len(data) < 1 { // bootstrap without any state?
		return
	}
	// Your code here (3C).
	// Example:
	// r := bytes.NewBuffer(data)
	// d := labgob.NewDecoder(r)
	// var xxx
	// var yyy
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

// example RequestVote RPC handler.
func (rf *Raft) RequestVote(args *RequestVoteArgs, reply *RequestVoteReply) {
	// Your code here (3A, 3B).
	rf.mu.Lock()
	defer rf.mu.Unlock()

	if args.Term > rf.currentTerm {
		rf.currentTerm = args.Term
		rf.state = follower
		rf.votedFor = -1
		tester.Annotate(fmt.Sprintf("S%d", rf.me), fmt.Sprintf("StepDown T%d", args.Term), fmt.Sprintf("Higher term %d from Candidate S%d State: %s", args.Term, args.CandidateId, rf.state))
	}

	reply.Term = rf.currentTerm
	// 如果 votedFor 为 null 或等于 candidateId，且 candidate 的日志至少与接收方一样新，则授予投票（§5.2，§5.4）
	isVote := (args.Term >= rf.currentTerm && rf.votedFor == -1) || (rf.votedFor == args.CandidateId &&
		(args.LastLogTerm > rf.currentTerm || (args.LastLogTerm == rf.currentTerm && args.LastLogIndex >= rf.lastApplied)))
	if isVote {
		rf.currentTerm = args.Term
		rf.state = follower
		rf.votedFor = args.CandidateId
		reply.VoteGranted = true
		tester.Annotate(fmt.Sprintf("S%d", rf.me), fmt.Sprintf("VoteGranted to S%d T%d", args.CandidateId, args.Term), fmt.Sprintf("to S%d Term %d State: %s", args.CandidateId, args.Term, rf.state))
		return
	}
	reply.VoteGranted = false
	tester.Annotate(fmt.Sprintf("S%d", rf.me), fmt.Sprintf("VoteRejected from S%d T%d", args.CandidateId, args.Term), fmt.Sprintf("from S%d Term %d State: %s", args.CandidateId, args.Term, rf.state))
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
	ok := false
	for !rf.killed() && !ok {
		ok = rf.peers[server].Call("Raft.RequestVote", args, reply)
		if ok {
			return ok
		}
		time.Sleep(10 * time.Millisecond)
	}
	return false
}

// the service using Raft (e.g. a k/v server) wants to start
// agreement on the next command to be appended to Raft's log. if this
// server isn't the leader, returns false. otherwise start the
// agreement and return immediately. there is no guarantee that this
// command will ever be committed to the Raft log, since the leader
// may fail or lose an election. even if the Raft instance has been killed,
// this function should return gracefully.
//
// the first return value is the index that the command will appear at
// if it's ever committed. the second return value is the current
// term. the third return value is true if this server believes it is
// the leader.
func (rf *Raft) Start(command interface{}) (int, int, bool) {
	index := -1
	term := -1
	isLeader := true

	// Your code here (3B).

	return index, term, isLeader
}

// the tester doesn't halt goroutines created by Raft after each test,
// but it does call the Kill() method. your code can use killed() to
// check whether Kill() has been called. the use of atomic avoids the
// need for a lock.
//
// the issue is that long-running goroutines use memory and may chew
// up CPU time, perhaps causing later tests to fail and generating
// confusing debug output. any goroutine with a long-running loop
// should call killed() to check whether it should stop.
func (rf *Raft) Kill() {
	atomic.StoreInt32(&rf.dead, 1)
	// Your code here, if desired.
}

func (rf *Raft) killed() bool {
	z := atomic.LoadInt32(&rf.dead)
	return z == 1
}

func (rf *Raft) ticker() {
	for !rf.killed() {
		// Your code here (3A)
		// Check if a leader election should be started.
		// pause for a random amount of time between 50 and 350
		// milliseconds.
		if !rf.heartbeatBoolen.Load() {
			rf.StartElection()
			// if rf.state != leader {
			// 	rf.mu.Lock()
			// 	rf.votedFor = -1
			// 	rf.state = follower
			// 	rf.mu.Unlock()
			// }

		}
		rf.heartbeatBoolen.Store(false)
		ms := 50 + (rand.Int63() % 300)
		time.Sleep(time.Duration(ms) * time.Millisecond)
	}
}

// VoteResult 包含投票结果和服务器ID
type VoteResult struct {
	serverID int
	reply    *RequestVoteReply
}

func (rf *Raft) StartElection() {

	rf.mu.Lock()
	rf.state = candidate
	rf.currentTerm++
	rf.votedFor = rf.me
	rf.mu.Unlock()
	tester.Annotate(fmt.Sprintf("S%d", rf.me), fmt.Sprintf("StartElection T%d", rf.currentTerm), fmt.Sprintf("Term %d State: %s", rf.currentTerm, candidate))
	// 创建用于收集投票结果的channel
	voteCh := make(chan VoteResult, len(rf.peers))

	// 为每个peer发送RequestVote RPC
	for i := 0; i < len(rf.peers); i++ {
		if i != rf.me {
			go func(serverID int) {
				reply := &RequestVoteReply{}
				lastLogTerm := 0
				if rf.lastApplied <= len(rf.logs)-1 {
					lastLogTerm = rf.logs[rf.lastApplied].Term
				}
				ok := rf.sendRequestVote(serverID, &RequestVoteArgs{
					Term:         rf.currentTerm,
					CandidateId:  rf.me,
					LastLogIndex: rf.lastApplied,
					LastLogTerm:  lastLogTerm,
				}, reply)

				// 如果RPC成功，将结果发送到channel
				if ok {
					voteCh <- VoteResult{serverID: serverID, reply: reply}
				}
			}(i)
		}
	}

	// 在后台goroutine中处理投票结果
	go rf.processVoteResults(voteCh)

}

// processVoteResults 处理从voteCh收集的投票结果
func (rf *Raft) processVoteResults(voteCh chan VoteResult) {
	votesReceived := 1 // 自己投给自己
	votesNeeded := (len(rf.peers) / 2) + 1

	for i := 0; i < len(rf.peers)-1; i++ {
		select {
		case result := <-voteCh:
			rf.mu.Lock()

			// 检查投票是否有效
			if result.reply.Term > rf.currentTerm {
				// 发现更高的任期，变回跟随者
				tester.AnnotateContinuousEnd(fmt.Sprintf("S%d", rf.me))
				rf.currentTerm = result.reply.Term
				rf.state = follower
				rf.votedFor = -1
				tester.Annotate(fmt.Sprintf("S%d", rf.me), fmt.Sprintf("StepDown T%d", result.reply.Term), fmt.Sprintf("Higher term %d State: %s", result.reply.Term, rf.state))
				rf.mu.Unlock()
				return
			}

			// 如果投票被授予且任期匹配
			if result.reply.VoteGranted && result.reply.Term == rf.currentTerm {
				votesReceived++
				tester.Annotate(fmt.Sprintf("S%d", rf.me), fmt.Sprintf("VoteReceived from S%d (%d/%d)", result.serverID, votesReceived, votesNeeded), fmt.Sprintf("from S%d (total %d/%d) State: %s", result.serverID, votesReceived, votesNeeded, rf.state))

				// 如果获得多数投票，成为领导者
				if votesReceived >= votesNeeded && rf.state == candidate {
					rf.state = leader
					tester.AnnotateContinuous(fmt.Sprintf("S%d", rf.me), fmt.Sprintf("Leader T%d", rf.currentTerm), fmt.Sprintf("Term %d State: %s", rf.currentTerm, rf.state))
					rf.mu.Unlock()
					return
				}
			}
			rf.mu.Unlock()

		case <-time.After(100 * time.Millisecond):
			// 超时处理
			tester.Annotate(fmt.Sprintf("S%d", rf.me), fmt.Sprintf("ElectionTimeout T%d", rf.currentTerm), fmt.Sprintf("Term %d State: %s", rf.currentTerm, rf.state))
			return
		}
	}

	tester.Annotate(fmt.Sprintf("S%d", rf.me), fmt.Sprintf("ElectionDone %d votes T%d", votesReceived, rf.currentTerm), fmt.Sprintf("Votes %d Term %d State: %s", votesReceived, rf.currentTerm, rf.state))
}

func (rf *Raft) broadcastHeartbeat() {
	for !rf.killed() {
		if rf.state == leader {
			tester.AnnotateContinuous(fmt.Sprintf("S%d", rf.me), fmt.Sprintf("Heartbeat T%d", rf.currentTerm), fmt.Sprintf("Term %d State: %s", rf.currentTerm, rf.state))
			for i := 0; i < len(rf.peers); i++ {
				lastLogTerm := 0
				if rf.lastApplied <= len(rf.logs)-1 {
					lastLogTerm = rf.logs[rf.lastApplied].Term
				}
				go rf.sendAppendEntries(i, &AppendEntriesArgs{
					Term:         rf.currentTerm,
					LeaderId:     rf.me,
					PrevLogIndex: rf.lastApplied,
					PrevLogTerm:  lastLogTerm,
					Entries:      nil,
					LeaderCommit: rf.commitIndex,
				}, &AppendEntriesReply{})
			}
		}
		ms := 100
		time.Sleep(time.Duration(ms) * time.Millisecond)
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
	rf.mu.Lock()

	rf.peers = peers
	rf.persister = persister
	rf.me = me
	rf.votedFor = -1

	// Your initialization code here (3A, 3B, 3C).

	// initialize from state persisted before a crash
	rf.readPersist(persister.ReadRaftState())
	rf.mu.Unlock()

	// start ticker goroutine to start elections
	go rf.ticker()
	go rf.broadcastHeartbeat()

	return rf
}

type AppendEntriesArgs struct {
	Term         int
	LeaderId     int
	PrevLogIndex int
	PrevLogTerm  int
	Entries      []Entry
	LeaderCommit int
}

type AppendEntriesReply struct {
	Term    int
	Success bool
}

func (rf *Raft) sendAppendEntries(server int, args *AppendEntriesArgs, reply *AppendEntriesReply) bool {
	ok := false
	for !rf.killed() && !ok {
		ok = rf.peers[server].Call("Raft.AppendEntries", args, reply)
		if ok {
			return ok
		}
		time.Sleep(10 * time.Millisecond)
	}
	return false
}

// 如果 term < currentTerm，回复 false（§5.1）
// 如果在 prevLogIndex 处不存在日志条目，
// 或该条目的任期与 prevLogTerm 不匹配，回复 false（§5.3）
// 如果已有的日志条目与新条目冲突
// （索引相同但任期不同），删除已有条目及其之后的所有条目（§5.3）
// 追加所有日志中尚不存在的新条目
// 如果 leaderCommit > commitIndex，
// 设置 commitIndex = min(leaderCommit, 最后一条新日志的索引)
func (rf *Raft) AppendEntries(args *AppendEntriesArgs, reply *AppendEntriesReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	tester.Annotate(fmt.Sprintf("S%d", rf.me), fmt.Sprintf("AppendEntries T%d", args.Term), fmt.Sprintf("Term %d State: %s", args.Term, rf.state))

	if args.Term > rf.currentTerm {
		if rf.state == leader {
			tester.AnnotateContinuousEnd(fmt.Sprintf("S%d", rf.me))
		}
		rf.currentTerm = args.Term
		rf.state = follower
		rf.votedFor = -1
		tester.Annotate(fmt.Sprintf("S%d", rf.me), fmt.Sprintf("StepDown T%d", args.Term), fmt.Sprintf("Higher term %d from S%d State: %s", args.Term, args.LeaderId, rf.state))
	}

	rf.heartbeatBoolen.Store(true)
	reply.Term = rf.currentTerm
	if args.Term < rf.currentTerm {
		reply.Success = false
		tester.Annotate(fmt.Sprintf("S%d", rf.me), fmt.Sprintf("RejectAppend T%d<T%d", args.Term, rf.currentTerm), fmt.Sprintf("Term %d < %d from S%d State: %s", args.Term, rf.currentTerm, args.LeaderId, rf.state))
		return
	}

	// 如果是 Candidate 收到合法 Leader 的心跳，转为 Follower
	if rf.state == candidate {
		rf.state = follower
		tester.Annotate(fmt.Sprintf("S%d", rf.me), fmt.Sprintf("StepDown Leader S%d", args.LeaderId), fmt.Sprintf("Valid leader S%d found State: %s", args.LeaderId, rf.state))
	}

	// 如果日志存在PrevLogIndex索引处的日志项，且该日志项的任期与PrevLogTerm相同，则表示PrevLogIndex是一个匹配的索引
	if args.PrevLogIndex >= len(rf.logs) || rf.logs[args.PrevLogIndex].Term != args.PrevLogTerm {
		reply.Success = false
		return
	}
	var l int
	for i := 0; i < len(args.Entries); i++ {
		index := args.PrevLogIndex + i + 1
		if index >= len(rf.logs) || rf.logs[index].Term != args.Entries[i].Term {
			rf.logs = append(rf.logs[:index], args.Entries[i:]...)
			rf.persist()
			l = index + len(args.Entries) - i
			break
		}
	}
	if args.LeaderCommit > rf.commitIndex {
		rf.commitIndex = int(math.Min(float64(args.LeaderCommit), float64(l)))
	}

	reply.Success = true
}

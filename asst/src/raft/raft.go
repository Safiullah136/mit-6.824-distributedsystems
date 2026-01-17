package raft

//
// this is an outline of the API that raft must expose to
// the service (or tester). see comments below for
// each of these functions for more details.
//
// rf = Make(...)
//   create a new Raft server.
// rf.Start(command interface{}) (index, term, isleader)
//   start agreement on a new log entry
// rf.GetState() (term, isLeader)
//   ask a Raft for its current term, and whether it thinks it is leader
// ApplyMsg
//   each time a new entry is committed to the log, each Raft peer
//   should send an ApplyMsg to the service (or tester)
//   in the same server.
//

import (
	"math"
	"sync"
	"sync/atomic"
	"time"

	"math/rand"
	"sort"

	"bytes"

	"../labgob"
	"../labrpc"
)

const (
	MINTIMEOUT int = 300
	MAXTIMEOUT int = 1000
	HEARTBEAT  int = 100
	LEADER     int = 2
	CANDIDATE  int = 1
	FOLLOWER   int = 0
)

// as each Raft peer becomes aware that successive log entries are
// committed, the peer should send an ApplyMsg to the service (or
// tester) on the same server, via the applyCh passed to Make(). set
// CommandValid to true to indicate that the ApplyMsg contains a newly
// committed log entry.
//
// in Lab 3 you'll want to send other kinds of messages (e.g.,
// snapshots) on the applyCh; at that point you can add fields to
// ApplyMsg, but set CommandValid to false for these other uses.
type ApplyMsg struct {
	CommandValid bool
	Command      interface{}
	CommandIndex int
}

type LogEntry struct {
	Term    int
	Command interface{}
}

// A Go object implementing a single Raft peer.
type Raft struct {
	mu        sync.RWMutex        // Lock to protect shared access to this peer's state
	peers     []*labrpc.ClientEnd // RPC end points of all peers
	persister *Persister          // Object to hold this peer's persisted state
	me        int                 // this peer's index into peers[]
	dead      int32               // set by Kill()

	// Your data here (2A, 2B, 2C).
	// Look at the paper's Figure 2 for a description of what
	// state a Raft server must maintain.
	currentTerm int
	votedFor    int
	log         []LogEntry

	commitIndex int
	lastApplied int
	nextIndex   []int
	matchIndex  []int

	timeStamp time.Time
	state     int

	applyCh        chan ApplyMsg
	applyCond      *sync.Cond
	replicatorCond []*sync.Cond
}

// return currentTerm and whether this server
// believes it is the leader.
func (rf *Raft) GetState() (int, bool) {

	var term int
	var isleader bool
	// Your code here (2A).
	rf.mu.RLock()
	term = rf.currentTerm
	isleader = rf.state == LEADER
	rf.mu.RUnlock()
	return term, isleader
}

// save Raft's persistent state to stable storage,
// where it can later be retrieved after a crash and restart.
// see paper's Figure 2 for a description of what should be persistent.
func (rf *Raft) persist() {
	// Your code here (2C).
	buffer := new(bytes.Buffer)
	e := labgob.NewEncoder(buffer)
	e.Encode(rf.currentTerm)
	e.Encode(rf.votedFor)
	e.Encode(rf.log)
	data := buffer.Bytes()
	rf.persister.SaveRaftState(data)
}

// restore previously persisted state.
func (rf *Raft) readPersist(data []byte) {
	if data == nil || len(data) < 1 { // bootstrap without any state?
		return
	}
	// Your code here (2C).
	DPrintf("[Term %d] [Raft %d] read persisted state", rf.currentTerm, rf.me)
	r := bytes.NewBuffer(data)
	d := labgob.NewDecoder(r)
	var currentTerm int
	var votedFor int
	var log []LogEntry
	if d.Decode(&currentTerm) != nil ||
		d.Decode(&votedFor) != nil ||
		d.Decode(&log) != nil {
		DPrintf("[Term %d] [Raft %d] Error occured in reading persistent state", rf.currentTerm, rf.me)
	} else {
		rf.currentTerm = currentTerm
		rf.votedFor = votedFor
		rf.log = log
	}
}

// example RequestVote RPC arguments structure.
// field names must start with capital letters!
type RequestVoteArgs struct {
	// Your data here (2A, 2B).
	Term         int
	CandidateId  int
	LastLogIndex int
	LastLogTerm  int
}

// example RequestVote RPC reply structure.
// field names must start with capital letters!
type RequestVoteReply struct {
	// Your data here (2A).
	Term        int
	VoteGranted bool
}

// example RequestVote RPC handler.
func (rf *Raft) RequestVote(args *RequestVoteArgs, reply *RequestVoteReply) {
	// Your code here (2A, 2B).
	rf.mu.Lock()
	defer rf.mu.Unlock()
	DPrintf("[Term %d] [Raft %d] RequestVote From [Raft %d]", rf.currentTerm, rf.me, args.CandidateId)

	if rf.currentTerm > args.Term || (rf.currentTerm == args.Term && rf.votedFor != -1 && rf.votedFor != args.CandidateId) {
		reply.Term, reply.VoteGranted = rf.currentTerm, false
		return
	}

	reply.Term = args.Term
	reply.VoteGranted = false

	if rf.currentTerm < args.Term {
		rf.currentTerm, rf.state = args.Term, FOLLOWER
		rf.votedFor = -1
	}

	lastLogTerm := rf.log[len(rf.log)-1].Term
	if lastLogTerm < args.LastLogTerm || (lastLogTerm == args.LastLogTerm && len(rf.log)-1 <= args.LastLogIndex) {
		rf.timeStamp = time.Now()
		reply.VoteGranted = true
		rf.votedFor = args.CandidateId
		DPrintf("[Term %d] [Raft %d] Voted for [Raft %d]", rf.currentTerm, rf.me, rf.votedFor)
	}

	rf.persist()
}

type AppendEntriesArgs struct {
	Term         int
	LeaderId     int
	PrevLogIndex int
	PrevLogTerm  int
	Entries      []LogEntry
	CommitIndex  int
}

type AppendEntriesReply struct {
	XTerm           int
	XTermStartIndex int
	LogLen          int

	Term    int
	Success bool
}

func (rf *Raft) AppendEntries(args *AppendEntriesArgs, reply *AppendEntriesReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	if rf.currentTerm > args.Term {
		reply.Success = false
		reply.Term = rf.currentTerm
		reply.LogLen = -1
		return
	}

	if args.Term > rf.currentTerm {
		rf.currentTerm, rf.votedFor = args.Term, -1
	}

	rf.timeStamp = time.Now()
	rf.state = FOLLOWER

	reply.Term = rf.currentTerm
	reply.LogLen = len(rf.log)
	lastLogIndex := len(rf.log) - 1

	if args.PrevLogIndex <= lastLogIndex && args.PrevLogTerm != rf.log[args.PrevLogIndex].Term {
		reply.XTerm = rf.log[args.PrevLogIndex].Term
		for i := args.PrevLogIndex - 1; i >= 0; i-- {
			if rf.log[i].Term != reply.XTerm {
				reply.XTermStartIndex = i + 1
				break
			}
		}
	}

	reply.Success = false

	if args.PrevLogIndex <= lastLogIndex && args.PrevLogTerm == rf.log[args.PrevLogIndex].Term {
		reply.Success = true

		j := args.PrevLogIndex + 1
		for i := 0; i < len(args.Entries); i++ {
			if j == len(rf.log) || rf.log[j].Term != args.Entries[i].Term {
				rf.log = append(rf.log[:j], args.Entries[i:]...)
				break
			}
			j++
		}

		if args.CommitIndex > rf.commitIndex {
			oriCommitIndex := rf.commitIndex
			rf.commitIndex = int(math.Min(float64(args.CommitIndex), float64(len(rf.log)-1)))
			if oriCommitIndex < rf.commitIndex {
				rf.applyCond.Signal()
			}
		}
	}

	rf.persist()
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

func (rf *Raft) sendAppendEntries(server int, args *AppendEntriesArgs, reply *AppendEntriesReply) bool {
	ok := rf.peers[server].Call("Raft.AppendEntries", args, reply)
	return ok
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

	// Your code here (2B).
	rf.mu.Lock()
	if rf.state == LEADER {
		rf.log = append(rf.log, LogEntry{Term: rf.currentTerm, Command: command})
		rf.matchIndex[rf.me] += 1
		index = len(rf.log) - 1
		term = rf.currentTerm
		rf.persist()
		DPrintf("[Term %d] [Raft %d] start agreement on %d", rf.currentTerm, rf.me, index)
		rf.mu.Unlock()

		rf.replicateEntries(false)
	} else {
		rf.mu.Unlock()
		isLeader = false
	}

	return index, term, isLeader
}

func (rf *Raft) applier() {
	for rf.killed() == false {
		rf.mu.Lock()
		if rf.lastApplied >= rf.commitIndex {
			rf.applyCond.Wait()
		}

		commitIndex := rf.commitIndex
		entries := make([]LogEntry, commitIndex-rf.lastApplied)
		copy(entries, rf.log[rf.lastApplied+1:commitIndex+1])
		rf.mu.Unlock()

		for i, entry := range entries {
			rf.applyCh <- ApplyMsg{CommandValid: true, CommandIndex: rf.lastApplied + i + 1, Command: entry.Command}
		}

		DPrintf("[Term %d] [Raft %d] applies entries %v-%v", rf.currentTerm, rf.me, rf.lastApplied+1, commitIndex)
		rf.lastApplied = commitIndex
	}
}

func (rf *Raft) genAppendEntriesArgs(prevLogIndex int) *AppendEntriesArgs {
	prevLogTerm := rf.log[prevLogIndex].Term
	entries := []LogEntry{}
	if prevLogIndex+1 < len(rf.log) {
		entries = rf.log[prevLogIndex+1:]
	}
	return &AppendEntriesArgs{Term: rf.currentTerm, LeaderId: rf.me, CommitIndex: rf.commitIndex, PrevLogTerm: prevLogTerm, PrevLogIndex: prevLogIndex, Entries: entries}
}

func (rf *Raft) replicateOneRound(server int) {
	rf.mu.RLock()
	if rf.killed() || rf.state != LEADER {
		rf.mu.RUnlock()
		return
	}
	args := rf.genAppendEntriesArgs(rf.nextIndex[server] - 1)
	rf.mu.RUnlock()
	reply := new(AppendEntriesReply)
	if rf.sendAppendEntries(server, args, reply) {
		rf.mu.Lock()
		rf.handleAppendEntriesReply(server, args, reply)
		rf.mu.Unlock()
		return
	}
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

func (rf *Raft) handleAppendEntriesReply(server int, args *AppendEntriesArgs, reply *AppendEntriesReply) {
	if reply.Term > rf.currentTerm {
		rf.currentTerm = reply.Term
		rf.state = FOLLOWER
		rf.votedFor = -1
		rf.persist()
		return
	}
	if reply.Success {
		rf.nextIndex[server] = args.PrevLogIndex + len(args.Entries) + 1
		rf.matchIndex[server] = args.PrevLogIndex + len(args.Entries)
		if rf.matchIndex[server] > rf.commitIndex {
			oriCommitIndex := rf.commitIndex
			matchIdx := make([]int, len(rf.peers))
			copy(matchIdx, rf.matchIndex)
			sort.Ints(matchIdx)
			rf.commitIndex = matchIdx[(len(rf.peers)-1)/2]
			DPrintf("[Term %d] [Raft %d] [Leader %d] replicatedIndexes %v, nextIndex %v", rf.currentTerm, server, rf.me, rf.matchIndex, rf.nextIndex)
			if oriCommitIndex < rf.commitIndex {
				rf.applyCond.Signal()
			}
		}
		return
	}
	if reply.LogLen == -1 {
		return
	}
	if reply.LogLen <= args.PrevLogIndex {
		DPrintf("[Term %d] [Raft %d] [Leader %d] AppendEntriesReply Log Too Short %d", rf.currentTerm, server, rf.me, reply.LogLen)
		rf.nextIndex[server] = reply.LogLen
		return
	}
	DPrintf("[Term %d] [Raft %d] [Leader %d] Conflict Term %d At Index %d", rf.currentTerm, server, rf.me, reply.Term, args.PrevLogIndex)
	rf.nextIndex[server] = reply.XTermStartIndex
}

func (rf *Raft) replicateEntries(heartbeat bool) {
	for server := range rf.peers {
		if server == rf.me {
			continue
		}

		if heartbeat {
			go rf.replicateOneRound(server)
		} else {
			rf.replicatorCond[server].Signal()
		}
	}
}

func (rf *Raft) sendHeartBeat() {
	rf.mu.RLock()
	for rf.killed() == false && rf.state == LEADER {
		rf.mu.RUnlock()

		rf.replicateEntries(true)

		time.Sleep(time.Duration(HEARTBEAT) * time.Millisecond)
		rf.mu.RLock()
	}
	rf.mu.RUnlock()
}

func (rf *Raft) replicator(server int) {
	rf.replicatorCond[server].L.Lock()
	defer rf.replicatorCond[server].L.Unlock()
	for rf.killed() == false {
		rf.mu.RLock()
		if rf.state != LEADER || rf.matchIndex[server] == len(rf.log)-1 {
			rf.mu.RUnlock()
			rf.replicatorCond[server].Wait()
		} else {
			rf.mu.RUnlock()
		}

		rf.replicateOneRound(server)
	}
}

func (rf *Raft) startElection() {
	votes := 1
	rf.votedFor = rf.me
	rf.persist()

	lastLogTerm := rf.log[len(rf.log)-1].Term
	requestVoteArgs := RequestVoteArgs{Term: rf.currentTerm, CandidateId: rf.me, LastLogTerm: lastLogTerm, LastLogIndex: len(rf.log) - 1}
	DPrintf("[Term %d] Election Candidate [Raft %d] ", rf.currentTerm, rf.me)

	for server := range rf.peers {
		if server == rf.me {
			continue
		}

		go func(server int) {
			reply := RequestVoteReply{}
			if !rf.sendRequestVote(server, &requestVoteArgs, &reply) {
				return
			}
			rf.mu.Lock()
			if rf.state != CANDIDATE || rf.currentTerm != requestVoteArgs.Term {
				rf.mu.Unlock()
				return
			}
			if reply.Term > rf.currentTerm {
				rf.state = FOLLOWER
				rf.currentTerm = reply.Term
				rf.votedFor = -1
				rf.persist()
				rf.mu.Unlock()
				return
			}
			if reply.VoteGranted {
				votes++
				DPrintf("[term %d] [Raft %d] votes %d", rf.currentTerm, rf.me, votes)
				if votes >= (len(rf.peers)/2 + 1) {
					rf.state = LEADER
					for i := 0; i < len(rf.peers); i++ {
						rf.nextIndex[i] = len(rf.log)
						if i == rf.me {
							rf.matchIndex[i] = len(rf.log) - 1
						} else {
							rf.matchIndex[i] = 0
						}
					}
					DPrintf("[Term %d] [Raft %d] becomes leader !", rf.currentTerm, rf.me)
					go rf.sendHeartBeat()
				}
			}
			rf.mu.Unlock()
		}(server)
	}
}

func (rf *Raft) checkTimeout() {
	randGen := rand.New(rand.NewSource(int64(rf.me)))
	timeout := randGen.Intn(MAXTIMEOUT-MINTIMEOUT) + MINTIMEOUT
	for !rf.killed() {
		rf.mu.Lock()
		if rf.state == LEADER {
			rf.mu.Unlock()
			time.Sleep(50 * time.Millisecond)
			continue
		}

		if time.Since(rf.timeStamp) > time.Duration(timeout)*time.Millisecond {
			timeout = randGen.Intn(MAXTIMEOUT-MINTIMEOUT) + MINTIMEOUT
			rf.currentTerm++
			rf.state = CANDIDATE
			rf.startElection()
			rf.timeStamp = time.Now()
		}
		rf.mu.Unlock()

		time.Sleep(time.Duration(timeout) * time.Millisecond)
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
	persister *Persister, applyCh chan ApplyMsg) *Raft {
	rf := &Raft{}
	rf.peers = peers
	rf.persister = persister
	rf.me = me

	// Your initialization code here (2A, 2B, 2C).

	// initialize from state persisted before a crash
	rf.timeStamp = time.Now()

	rf.matchIndex = make([]int, len(peers))
	rf.nextIndex = make([]int, len(peers))

	rf.votedFor = -1
	rf.state = FOLLOWER
	rf.log = append(rf.log, LogEntry{Term: 0}) // Dummy Entry which has index: 0
	rf.applyCh = applyCh

	rf.replicatorCond = make([]*sync.Cond, len(rf.peers))
	rf.applyCond = sync.NewCond(&rf.mu)
	rf.persister = persister

	rf.readPersist(persister.ReadRaftState())

	go rf.checkTimeout()
	go rf.applier()

	for i := 0; i < len(peers); i++ {
		if i != rf.me {
			rf.replicatorCond[i] = sync.NewCond(&sync.Mutex{})
			go rf.replicator(i)
		}
	}

	return rf
}

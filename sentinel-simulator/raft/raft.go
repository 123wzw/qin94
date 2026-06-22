package raft

import (
	"fmt"
	"math/rand"
	"sync"
	"time"
)

type RaftNode struct {
	mu sync.RWMutex

	id       string
	role     NodeRole
	term     int
	votedFor string
	leaderID string
	alive    bool
	lastSeen time.Time

	votesReceived map[string]bool
	peers         map[string]string

	electionTimeout   time.Duration
	heartbeatIntv     time.Duration
	lastHeartbeat     time.Time
	lastElectionReset time.Time

	smoothedRTT  time.Duration
	rttVariation time.Duration
	heartbeatSeq int
	rttSampleCount int

	Transport    Transport
	Storage      Storage
	OnRoleChange func(role NodeRole, term int, oldLeader string)

	stopCh chan struct{}
}

type Transport interface {
	Send(toID string, msg Message) error
	Broadcast(msg Message) error
}

type Storage interface {
	SaveNodeStatus(status NodeStatus) error
	GetNodeStatus(id string) (*NodeStatus, error)
	SaveClusterStatus(status ClusterStatus) error
	GetClusterStatus() (*ClusterStatus, error)
}

func NewRaftNode(id string, peers map[string]string, transport Transport, storage Storage) *RaftNode {
	return &RaftNode{
		id:            id,
		role:          Follower,
		term:          0,
		votedFor:      "",
		leaderID:      "",
		alive:         true,
		peers:         peers,
		votesReceived: make(map[string]bool),
		heartbeatIntv: DefaultHeartbeatInterval,
		smoothedRTT:  0,
		rttVariation: 0,
		Transport:     transport,
		Storage:       storage,
		stopCh:        make(chan struct{}),
	}
}

func (n *RaftNode) Start() error {
	n.electionTimeout = n.computeAdaptiveTimeout()
	n.lastElectionReset = time.Now()
	go n.runLoop()
	return n.persistStatus()
}

func (n *RaftNode) Stop() {
	close(n.stopCh)
}

func (n *RaftNode) runLoop() {
	ticker := time.NewTicker(5 * time.Millisecond)
	defer ticker.Stop()

	for {
		select {
		case <-n.stopCh:
			return
		case <-ticker.C:
			n.tick()
		}
	}
}

func (n *RaftNode) tick() {
	n.mu.Lock()
	if !n.alive || n.role == Dead {
		n.mu.Unlock()
		return
	}

	role := n.role

	switch role {
	case Follower:
		elapsed := time.Since(n.lastElectionReset)
		if elapsed >= n.electionTimeout {
			n.mu.Unlock()
			n.startElection()
		} else {
			n.mu.Unlock()
		}
	case Candidate:
		elapsed := time.Since(n.lastElectionReset)
		if elapsed >= n.electionTimeout {
			n.mu.Unlock()
			n.startElection()
		} else {
			n.mu.Unlock()
		}
	case Leader:
		elapsed := time.Since(n.lastHeartbeat)
		if elapsed >= n.heartbeatIntv {
			n.lastHeartbeat = time.Now()
			n.mu.Unlock()
			n.sendHeartbeats()
		} else {
			n.mu.Unlock()
		}
	}
}

func (n *RaftNode) startElection() {
	n.mu.Lock()
	defer n.mu.Unlock()

	if !n.alive {
		return
	}

	if n.role == Leader {
		return
	}

	n.role = Candidate
	n.term++
	n.votedFor = n.id
	n.votesReceived = make(map[string]bool)
	n.votesReceived[n.id] = true
	n.leaderID = ""
	n.lastElectionReset = time.Now()
	n.electionTimeout = n.computeAdaptiveTimeout()

	fmt.Printf("[Node %s] 开始选举，任期=%d, 超时=%v\n", n.id, n.term, n.electionTimeout)

	msg := Message{
		Type:     MsgVoteRequest,
		FromID:   n.id,
		Term:     n.term,
		Payload:  VoteRequestPayload{CandidateID: n.id},
		SendTime: time.Now(),
	}

	go n.Transport.Broadcast(msg)
	n.persistStatus()
	n.notifyRoleChange("")
}

func (n *RaftNode) HandleMessage(msg Message) {
	n.mu.RLock()
	alive := n.alive
	n.mu.RUnlock()

	if !alive && msg.Type != MsgStatusRequest {
		return
	}

	n.mu.Lock()
	defer n.mu.Unlock()

	switch msg.Type {
	case MsgHeartbeat:
		n.handleHeartbeat(msg)
	case MsgHeartbeatAck:
		n.handleHeartbeatAck(msg)
	case MsgVoteRequest:
		n.handleVoteRequest(msg)
	case MsgVoteResponse:
		n.handleVoteResponse(msg)
	case MsgStatusRequest:
		n.handleStatusRequest(msg)
	}
}

func (n *RaftNode) handleHeartbeat(msg Message) {
	if msg.Term < n.term {
		return
	}

	if msg.Term > n.term {
		n.term = msg.Term
		n.votedFor = ""
	}

	payload, _ := msg.Payload.(map[string]interface{})
	if payload == nil {
		return
	}

	leaderID, _ := payload["leader_id"].(string)
	if leaderID == "" {
		return
	}

	wasCandidate := n.role == Candidate
	oldLeader := n.leaderID
	n.role = Follower
	n.leaderID = leaderID
	n.lastHeartbeat = time.Now()
	n.lastSeen = time.Now()
	n.lastElectionReset = time.Now()
	n.electionTimeout = n.computeAdaptiveTimeout()

	if n.smoothedRTT > 0 {
		sampleRTT := time.Since(msg.SendTime)
		n.updateRTTEstimate(sampleRTT)
	}

	if wasCandidate {
		fmt.Printf("[Node %s] 收到更高任期心跳，退回 Follower，term=%d\n", n.id, n.term)
	}

	ack := Message{
		Type:   MsgHeartbeatAck,
		FromID: n.id,
		ToID:   msg.FromID,
		Term:   n.term,
		Payload: HeartbeatAckPayload{
			HeartbeatSendTime: msg.SendTime,
		},
		SendTime: time.Now(),
	}
	go n.Transport.Send(msg.FromID, ack)
	n.persistStatus()
	if wasCandidate && oldLeader != leaderID {
		n.notifyRoleChange(oldLeader)
	}
}

func (n *RaftNode) handleHeartbeatAck(msg Message) {
	if n.role != Leader {
		return
	}
	if msg.Term < n.term {
		return
	}

	payload, _ := msg.Payload.(map[string]interface{})
	if payload == nil {
		return
	}

	sendTimeStr, _ := payload["heartbeat_send_time"].(string)
	if sendTimeStr == "" {
		return
	}

	sendTime, err := time.Parse(time.RFC3339Nano, sendTimeStr)
	if err != nil {
		return
	}

	sampleRTT := time.Since(sendTime)
	n.updateRTTEstimate(sampleRTT)
}

func (n *RaftNode) updateRTTEstimate(sampleRTT time.Duration) {
	if n.rttSampleCount == 0 {
		n.smoothedRTT = sampleRTT
		n.rttVariation = sampleRTT / 2
	} else {
		delta := sampleRTT - n.smoothedRTT
		if delta < 0 {
			delta = -delta
		}
		n.rttVariation = time.Duration(AdaptiveRTTVarBeta*float64(delta) + (1-AdaptiveRTTVarBeta)*float64(n.rttVariation))
		n.smoothedRTT = time.Duration(AdaptiveRTTAlpha*float64(sampleRTT) + (1-AdaptiveRTTAlpha)*float64(n.smoothedRTT))
	}
	n.rttSampleCount++

	fmt.Printf("[Node %s] RTT采样: %v, SRTT=%v, RTTVar=%v\n",
		n.id, sampleRTT, n.smoothedRTT, n.rttVariation)
}

func (n *RaftNode) computeAdaptiveTimeout() time.Duration {
	if n.rttSampleCount < 3 {
		return randomElectionTimeout()
	}

	timeout := AdaptiveBaseTimeout + time.Duration(AdaptiveRTTMultiplier)*n.smoothedRTT
	timeout += time.Duration(AdaptiveRTTMultiplier) * n.rttVariation

	jitter := time.Duration(rand.Int63n(int64(timeout) / 5))
	timeout += jitter

	if timeout < AdaptiveMinTimeout {
		timeout = AdaptiveMinTimeout
	}
	if timeout > AdaptiveMaxTimeout {
		timeout = AdaptiveMaxTimeout
	}

	return timeout
}

func (n *RaftNode) handleVoteRequest(msg Message) {
	payload, ok := msg.Payload.(map[string]interface{})
	if !ok {
		return
	}
	candidateID, _ := payload["candidate_id"].(string)
	if candidateID == "" {
		return
	}

	voteGranted := false
	reason := ""

	if msg.Term < n.term {
		reason = "任期落后"
	} else if msg.Term > n.term {
		n.term = msg.Term
		n.votedFor = candidateID
		n.role = Follower
		n.leaderID = ""
		n.lastElectionReset = time.Now()
		n.electionTimeout = n.computeAdaptiveTimeout()
		voteGranted = true
		reason = "任期更高，投票"
	} else {
		if n.votedFor == "" || n.votedFor == candidateID {
			n.votedFor = candidateID
			n.lastElectionReset = time.Now()
			n.electionTimeout = n.computeAdaptiveTimeout()
			voteGranted = true
			reason = "未投票/重复投票，投给该候选人"
		} else {
			reason = fmt.Sprintf("已投给 %s", n.votedFor)
		}
	}

	fmt.Printf("[Node %s] 收到投票请求 from=%s term=%d(my_term=%d), 结果=%v (%s)\n",
		n.id, msg.FromID, msg.Term, n.term, voteGranted, reason)

	resp := Message{
		Type:   MsgVoteResponse,
		FromID: n.id,
		ToID:   msg.FromID,
		Term:   n.term,
		Payload: VoteResponsePayload{
			VoteGranted: voteGranted,
			Reason:      reason,
		},
		SendTime: time.Now(),
	}
	go n.Transport.Send(msg.FromID, resp)
	n.persistStatus()
}

func (n *RaftNode) handleVoteResponse(msg Message) {
	if n.role != Candidate {
		return
	}
	if msg.Term != n.term {
		return
	}

	payload, ok := msg.Payload.(map[string]interface{})
	if !ok {
		return
	}
	voteGranted, _ := payload["vote_granted"].(bool)

	if voteGranted {
		n.votesReceived[msg.FromID] = true
		fmt.Printf("[Node %s] 收到赞成票 from=%s, 当前票数=%d\n",
			n.id, msg.FromID, len(n.votesReceived))
	}

	totalNodes := len(n.peers) + 1
	majority := totalNodes/2 + 1

	if len(n.votesReceived) >= majority {
		n.becomeLeader()
	}
}

func (n *RaftNode) handleStatusRequest(msg Message) {
	status := n.getStatus()
	resp := Message{
		Type:     MsgStatusResponse,
		FromID:   n.id,
		ToID:     msg.FromID,
		Term:     n.term,
		Payload:  status,
		SendTime: time.Now(),
	}
	go n.Transport.Send(msg.FromID, resp)
}

func (n *RaftNode) becomeLeader() {
	oldLeader := n.leaderID
	n.role = Leader
	n.leaderID = n.id
	n.votesReceived = make(map[string]bool)
	n.lastHeartbeat = time.Time{}

	fmt.Printf("[Node %s] 当选 Leader! 任期=%d\n", n.id, n.term)

	go n.sendHeartbeats()
	n.persistStatus()
	n.notifyRoleChange(oldLeader)
}

func (n *RaftNode) sendHeartbeats() {
	n.mu.RLock()
	msg := Message{
		Type:     MsgHeartbeat,
		FromID:   n.id,
		Term:     n.term,
		Payload:  HeartbeatPayload{LeaderID: n.id},
		SendTime: time.Now(),
	}
	n.mu.RUnlock()

	go n.Transport.Broadcast(msg)
}

func randomElectionTimeout() time.Duration {
	minMs := int(DefaultElectionTimeoutMin / time.Millisecond)
	maxMs := int(DefaultElectionTimeoutMax / time.Millisecond)
	ms := rand.Intn(maxMs-minMs) + minMs
	return time.Duration(ms) * time.Millisecond
}

func (n *RaftNode) GetRole() NodeRole {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.role
}

func (n *RaftNode) GetTerm() int {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.term
}

func (n *RaftNode) GetLeaderID() string {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.leaderID
}

func (n *RaftNode) IsAlive() bool {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.alive
}

func (n *RaftNode) SetAlive(alive bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.alive = alive
	if !alive {
		n.role = Dead
		fmt.Printf("[Node %s] 节点宕机\n", n.id)
	} else {
		n.role = Follower
		n.votedFor = ""
		n.lastHeartbeat = time.Time{}
		n.lastElectionReset = time.Now()
		n.electionTimeout = n.computeAdaptiveTimeout()
		fmt.Printf("[Node %s] 节点恢复，状态 follower\n", n.id)
	}
	n.persistStatus()
	n.notifyRoleChange("")
}

func (n *RaftNode) GetID() string {
	return n.id
}

func (n *RaftNode) GetStatus() NodeStatus {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.getStatus()
}

func (n *RaftNode) getStatus() NodeStatus {
	return NodeStatus{
		ID:              n.id,
		Role:            n.role,
		Term:            n.term,
		LeaderID:        n.leaderID,
		VotedFor:        n.votedFor,
		Alive:           n.alive,
		LastSeen:        n.lastSeen,
		SmoothedRTT:     float64(n.smoothedRTT) / float64(time.Millisecond),
		RTTVariation:    float64(n.rttVariation) / float64(time.Millisecond),
		ElectionTimeout: float64(n.electionTimeout) / float64(time.Millisecond),
	}
}

func (n *RaftNode) persistStatus() {
	if n.Storage != nil {
		status := n.getStatus()
		go n.Storage.SaveNodeStatus(status)
	}
}

func (n *RaftNode) notifyRoleChange(oldLeader string) {
	if n.OnRoleChange != nil {
		go n.OnRoleChange(n.role, n.term, oldLeader)
	}
}

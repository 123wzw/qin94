package raft

import "time"

type NodeRole string

const (
	Follower  NodeRole = "follower"
	Candidate NodeRole = "candidate"
	Leader    NodeRole = "leader"
	Dead      NodeRole = "dead"
)

type MessageType string

const (
	MsgHeartbeat      MessageType = "heartbeat"
	MsgHeartbeatAck   MessageType = "heartbeat_ack"
	MsgVoteRequest    MessageType = "vote_request"
	MsgVoteResponse   MessageType = "vote_response"
	MsgStatusRequest  MessageType = "status_request"
	MsgStatusResponse MessageType = "status_response"
)

type Message struct {
	Type     MessageType `json:"type"`
	FromID   string      `json:"from_id"`
	ToID     string      `json:"to_id"`
	Term     int         `json:"term"`
	Payload  interface{} `json:"payload,omitempty"`
	SendTime time.Time   `json:"send_time"`
}

type VoteRequestPayload struct {
	CandidateID string `json:"candidate_id"`
}

type VoteResponsePayload struct {
	VoteGranted bool   `json:"vote_granted"`
	Reason      string `json:"reason,omitempty"`
}

type HeartbeatPayload struct {
	LeaderID string `json:"leader_id"`
}

type HeartbeatAckPayload struct {
	HeartbeatSendTime time.Time `json:"heartbeat_send_time"`
}

type NodeStatus struct {
	ID              string    `json:"id"`
	Role            NodeRole  `json:"role"`
	Term            int       `json:"term"`
	LeaderID        string    `json:"leader_id"`
	VotedFor        string    `json:"voted_for"`
	Alive           bool      `json:"alive"`
	LastSeen        time.Time `json:"last_seen"`
	Address         string    `json:"address"`
	ApiPort         int       `json:"api_port"`
	SmoothedRTT     float64   `json:"smoothed_rtt_ms"`
	RTTVariation    float64   `json:"rtt_var_ms"`
	ElectionTimeout float64   `json:"election_timeout_ms"`
}

type ClusterStatus struct {
	Term     int                   `json:"term"`
	LeaderID string                `json:"leader_id"`
	Nodes    map[string]NodeStatus `json:"nodes"`
}

type LeaderChangeEvent struct {
	Type      string    `json:"type"`
	OldLeader string    `json:"old_leader"`
	NewLeader string    `json:"new_leader"`
	Term      int       `json:"term"`
	Timestamp time.Time `json:"timestamp"`
}

const (
	DefaultElectionTimeoutMin = 500 * time.Millisecond
	DefaultElectionTimeoutMax = 1500 * time.Millisecond
	DefaultHeartbeatInterval  = 150 * time.Millisecond

	AdaptiveRTTAlpha     = 0.125
	AdaptiveRTTVarBeta   = 0.25
	AdaptiveMinTimeout   = 300 * time.Millisecond
	AdaptiveMaxTimeout   = 3000 * time.Millisecond
	AdaptiveBaseTimeout  = 200 * time.Millisecond
	AdaptiveRTTMultiplier = 4
)

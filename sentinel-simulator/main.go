package main

import (
	"flag"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"sentinel-simulator/api"
	"sentinel-simulator/network"
	"sentinel-simulator/raft"
	"sentinel-simulator/storage"
)

type NodeConfig struct {
	ID         string
	TCPAddress string
	APIPort    int
}

var defaultCluster = []NodeConfig{
	{ID: "node1", TCPAddress: "127.0.0.1:9001", APIPort: 8001},
	{ID: "node2", TCPAddress: "127.0.0.1:9002", APIPort: 8002},
	{ID: "node3", TCPAddress: "127.0.0.1:9003", APIPort: 8003},
}

func main() {
	nodeID := flag.String("id", "node1", "节点ID (node1, node2, node3)")
	etcdEndpoints := flag.String("etcd", "", "etcd endpoints，逗号分隔，不填则使用内存存储")
	flag.Parse()

	var myConfig *NodeConfig
	for _, c := range defaultCluster {
		if c.ID == *nodeID {
			myConfig = &c
			break
		}
	}

	if myConfig == nil {
		fmt.Printf("无效的节点ID: %s，可选: node1, node2, node3\n", *nodeID)
		os.Exit(1)
	}

	peers := make(map[string]string)
	for _, c := range defaultCluster {
		if c.ID != *nodeID {
			peers[c.ID] = c.TCPAddress
		}
	}

	var store raft.Storage
	if *etcdEndpoints != "" {
		endpoints := strings.Split(*etcdEndpoints, ",")
		etcdStore, err := storage.NewEtcdStore(endpoints, fmt.Sprintf("sentinel/%s", *nodeID))
		if err != nil {
			fmt.Printf("连接etcd失败: %v，使用内存存储\n", err)
			store = storage.NewMemoryStore()
		} else {
			defer etcdStore.Close()
			store = etcdStore
			fmt.Println("使用 etcd 存储")
		}
	} else {
		store = storage.NewMemoryStore()
		fmt.Println("使用内存存储")
	}

	transport := network.NewTCPTransport(*nodeID, myConfig.TCPAddress, peers)

	raftNode := raft.NewRaftNode(*nodeID, peers, transport, store)

	apiServer := api.NewAPIServer(raftNode, getAllAddrs(), myConfig.APIPort)

	transport.SetMessageHandler(func(msg raft.Message) {
		raftNode.HandleMessage(msg)

		if msg.FromID != *nodeID {
			status := raft.NodeStatus{
				ID:       msg.FromID,
				Term:     msg.Term,
				LastSeen: msg.SendTime,
				Alive:    true,
			}
			switch msg.Type {
			case raft.MsgHeartbeat:
				if payload, ok := msg.Payload.(map[string]interface{}); ok {
					if leaderID, ok := payload["leader_id"].(string); ok {
						status.Role = raft.Leader
						status.LeaderID = leaderID
					}
				}
			case raft.MsgHeartbeatAck:
				status.Role = raft.Follower
			case raft.MsgVoteRequest:
				status.Role = raft.Candidate
			case raft.MsgVoteResponse:
			}
			apiServer.UpdatePeerStatus(status)
		}
	})

	raftNode.OnRoleChange = func(role raft.NodeRole, term int, oldLeader string) {
		fmt.Printf("[Main %s] 角色变更: %s (任期 %d)\n", *nodeID, role, term)

		if role == raft.Leader {
			event := raft.LeaderChangeEvent{
				Type:      "leader_elected",
				OldLeader: oldLeader,
				NewLeader: *nodeID,
				Term:      term,
				Timestamp: time.Now(),
			}
			apiServer.BroadcastEvent(event)
		} else if role == raft.Dead {
			event := raft.LeaderChangeEvent{
				Type:      "node_down",
				OldLeader: "",
				NewLeader: "",
				Term:      term,
				Timestamp: time.Now(),
			}
			apiServer.BroadcastEvent(event)
		}
	}

	if err := transport.Start(); err != nil {
		fmt.Printf("启动传输层失败: %v\n", err)
		os.Exit(1)
	}
	defer transport.Stop()

	if err := raftNode.Start(); err != nil {
		fmt.Printf("启动Raft节点失败: %v\n", err)
		os.Exit(1)
	}

	if err := apiServer.Start(); err != nil {
		fmt.Printf("启动API服务器失败: %v\n", err)
		os.Exit(1)
	}
	defer apiServer.Stop()

	fmt.Printf("\n=== 哨兵模拟器节点 %s 已启动 ===\n", *nodeID)
	fmt.Printf("TCP 地址: %s\n", myConfig.TCPAddress)
	fmt.Printf("API 地址: http://127.0.0.1:%d\n", myConfig.APIPort)
	fmt.Printf("WS 地址:  ws://127.0.0.1:%d/ws/cluster/events\n", myConfig.APIPort)
	fmt.Printf("对等节点: %v\n", peers)
	fmt.Println("等待其他节点连接并选举 Leader...")
	fmt.Println()

	go printStatusPeriodically(raftNode)

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	<-sigCh

	fmt.Println("\n正在关闭...")
}

func getAllAddrs() map[string]string {
	addrs := make(map[string]string)
	for _, c := range defaultCluster {
		addrs[c.ID] = c.TCPAddress
	}
	return addrs
}

func printStatusPeriodically(node *raft.RaftNode) {
	ticker := time.NewTicker(3 * time.Second)
	defer ticker.Stop()

	for range ticker.C {
		status := node.GetStatus()
		state := "ALIVE"
		if !status.Alive {
			state = "DEAD"
		}

		fmt.Printf("[Status] node=%s role=%s term=%d leader=%s state=%s srtt=%.1fms rttvar=%.1fms eto=%.1fms\n",
			status.ID, status.Role, status.Term, status.LeaderID, state,
			status.SmoothedRTT, status.RTTVariation, status.ElectionTimeout)
	}
}

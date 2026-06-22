package api

import (
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"sync"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/gorilla/websocket"

	"sentinel-simulator/raft"
)

var wsUpgrader = websocket.Upgrader{
	ReadBufferSize:  1024,
	WriteBufferSize: 1024,
	CheckOrigin: func(r *http.Request) bool {
		return true
	},
}

type Node interface {
	GetID() string
	GetRole() raft.NodeRole
	GetTerm() int
	GetLeaderID() string
	IsAlive() bool
	SetAlive(alive bool)
	GetStatus() raft.NodeStatus
}

type wsClient struct {
	conn *websocket.Conn
	send chan []byte
}

type APIServer struct {
	mu       sync.RWMutex
	node     Node
	peers    map[string]string
	apiPort  int
	router   *gin.Engine
	server   *http.Server

	peerStatuses map[string]raft.NodeStatus

	wsMu      sync.RWMutex
	wsClients map[*wsClient]struct{}
}

func NewAPIServer(node Node, peers map[string]string, apiPort int) *APIServer {
	gin.SetMode(gin.ReleaseMode)
	r := gin.Default()

	s := &APIServer{
		node:         node,
		peers:        peers,
		apiPort:      apiPort,
		router:       r,
		peerStatuses: make(map[string]raft.NodeStatus),
		wsClients:    make(map[*wsClient]struct{}),
	}

	r.GET("/api/cluster/status", s.handleClusterStatus)
	r.POST("/api/node/fail", s.handleNodeFail)
	r.POST("/api/node/recover", s.handleNodeRecover)
	r.GET("/ws/cluster/events", s.handleWebSocket)

	return s
}

func (s *APIServer) Start() error {
	s.server = &http.Server{
		Addr:    fmt.Sprintf(":%d", s.apiPort),
		Handler: s.router,
	}

	fmt.Printf("[API %s] 监听端口 %d\n", s.node.GetID(), s.apiPort)

	go func() {
		if err := s.server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			fmt.Printf("[API %s] 错误: %v\n", s.node.GetID(), err)
		}
	}()

	return nil
}

func (s *APIServer) Stop() error {
	s.closeAllWS()
	if s.server != nil {
		return s.server.Close()
	}
	return nil
}

func (s *APIServer) BroadcastEvent(event interface{}) {
	data, err := json.Marshal(event)
	if err != nil {
		return
	}

	s.wsMu.RLock()
	defer s.wsMu.RUnlock()

	for client := range s.wsClients {
		select {
		case client.send <- data:
		default:
			go s.removeClient(client)
		}
	}
}

func (s *APIServer) handleClusterStatus(c *gin.Context) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	myStatus := s.node.GetStatus()
	myStatus.Address = s.peers[s.node.GetID()]
	myStatus.ApiPort = s.apiPort

	nodes := make(map[string]raft.NodeStatus)
	nodes[s.node.GetID()] = myStatus

	for id, addr := range s.peers {
		if id == s.node.GetID() {
			continue
		}
		if status, ok := s.peerStatuses[id]; ok {
			status.Address = addr
			nodes[id] = status
		} else {
			nodes[id] = raft.NodeStatus{
				ID:      id,
				Role:    "unknown",
				Alive:   false,
				Address: addr,
			}
		}
	}

	clusterStatus := raft.ClusterStatus{
		Term:     s.node.GetTerm(),
		LeaderID: s.node.GetLeaderID(),
		Nodes:    nodes,
	}

	c.JSON(http.StatusOK, gin.H{
		"success": true,
		"data":    clusterStatus,
	})
}

type FailRequest struct {
	NodeID string `json:"node_id" binding:"required"`
}

func (s *APIServer) handleNodeFail(c *gin.Context) {
	var req FailRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{
			"success": false,
			"error":   "node_id 是必填项",
		})
		return
	}

	if req.NodeID == s.node.GetID() {
		s.node.SetAlive(false)
		c.JSON(http.StatusOK, gin.H{
			"success": true,
			"message": fmt.Sprintf("节点 %s 已置为宕机状态", req.NodeID),
		})
		return
	}

	c.JSON(http.StatusBadRequest, gin.H{
		"success": false,
		"error":   fmt.Sprintf("只能操作本节点 (本节点ID: %s)", s.node.GetID()),
	})
}

func (s *APIServer) handleNodeRecover(c *gin.Context) {
	var req FailRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{
			"success": false,
			"error":   "node_id 是必填项",
		})
		return
	}

	if req.NodeID == s.node.GetID() {
		s.node.SetAlive(true)
		c.JSON(http.StatusOK, gin.H{
			"success": true,
			"message": fmt.Sprintf("节点 %s 已恢复", req.NodeID),
		})
		return
	}

	c.JSON(http.StatusBadRequest, gin.H{
		"success": false,
		"error":   fmt.Sprintf("只能操作本节点 (本节点ID: %s)", s.node.GetID()),
	})
}

func (s *APIServer) UpdatePeerStatus(status raft.NodeStatus) {
	s.mu.Lock()
	defer s.mu.Unlock()
	status.LastSeen = time.Now()
	s.peerStatuses[status.ID] = status
}

func (s *APIServer) handleWebSocket(c *gin.Context) {
	conn, err := wsUpgrader.Upgrade(c.Writer, c.Request, nil)
	if err != nil {
		log.Printf("[WS] 升级失败: %v", err)
		return
	}

	client := &wsClient{
		conn: conn,
		send: make(chan []byte, 64),
	}

	s.addClient(client)

	helloEvent := map[string]interface{}{
		"type":      "connected",
		"node_id":   s.node.GetID(),
		"leader_id": s.node.GetLeaderID(),
		"term":      s.node.GetTerm(),
		"timestamp": time.Now(),
	}
	if data, err := json.Marshal(helloEvent); err == nil {
		select {
		case client.send <- data:
		default:
		}
	}

	go s.writePump(client)
	go s.readPump(client)
}

func (s *APIServer) addClient(client *wsClient) {
	s.wsMu.Lock()
	defer s.wsMu.Unlock()
	s.wsClients[client] = struct{}{}
	fmt.Printf("[WS] 新客户端连接, 当前连接数=%d\n", len(s.wsClients))
}

func (s *APIServer) removeClient(client *wsClient) {
	s.wsMu.Lock()
	defer s.wsMu.Unlock()
	delete(s.wsClients, client)
	close(client.send)
	fmt.Printf("[WS] 客户端断开, 当前连接数=%d\n", len(s.wsClients))
}

func (s *APIServer) closeAllWS() {
	s.wsMu.Lock()
	defer s.wsMu.Unlock()
	for client := range s.wsClients {
		close(client.send)
		client.conn.Close()
	}
	s.wsClients = make(map[*wsClient]struct{})
}

func (s *APIServer) writePump(client *wsClient) {
	defer client.conn.Close()

	for msg := range client.send {
		if err := client.conn.WriteMessage(websocket.TextMessage, msg); err != nil {
			break
		}
	}
}

func (s *APIServer) readPump(client *wsClient) {
	defer func() {
		s.removeClient(client)
		client.conn.Close()
	}()

	client.conn.SetReadLimit(512)
	client.conn.SetReadDeadline(time.Now().Add(60 * time.Second))
	client.conn.SetPongHandler(func(string) error {
		client.conn.SetReadDeadline(time.Now().Add(60 * time.Second))
		return nil
	})

	for {
		_, _, err := client.conn.ReadMessage()
		if err != nil {
			break
		}
	}
}

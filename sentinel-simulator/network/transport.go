package network

import (
	"bufio"
	"encoding/json"
	"fmt"
	"net"
	"sync"
	"time"

	"sentinel-simulator/raft"
)

type TCPTransport struct {
	mu sync.RWMutex

	nodeID      string
	listenAddr  string
	listener    net.Listener

	peers     map[string]string
	conns     map[string]net.Conn
	outgoing  map[string]chan raft.Message

	messageHandler func(msg raft.Message)

	stopCh chan struct{}
}

func NewTCPTransport(nodeID, listenAddr string, peers map[string]string) *TCPTransport {
	return &TCPTransport{
		nodeID:     nodeID,
		listenAddr: listenAddr,
		peers:      peers,
		conns:      make(map[string]net.Conn),
		outgoing:   make(map[string]chan raft.Message),
		stopCh:     make(chan struct{}),
	}
}

func (t *TCPTransport) SetMessageHandler(handler func(msg raft.Message)) {
	t.messageHandler = handler
}

func (t *TCPTransport) Start() error {
	ln, err := net.Listen("tcp", t.listenAddr)
	if err != nil {
		return fmt.Errorf("监听失败: %w", err)
	}
	t.listener = ln

	go t.acceptLoop()
	go t.connectAllPeers()

	fmt.Printf("[Transport %s] 监听 %s\n", t.nodeID, t.listenAddr)
	return nil
}

func (t *TCPTransport) Stop() {
	close(t.stopCh)
	if t.listener != nil {
		t.listener.Close()
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	for _, conn := range t.conns {
		conn.Close()
	}
}

func (t *TCPTransport) acceptLoop() {
	for {
		select {
		case <-t.stopCh:
			return
		default:
		}

		conn, err := t.listener.Accept()
		if err != nil {
			select {
			case <-t.stopCh:
				return
			default:
			}
			fmt.Printf("[Transport %s] Accept错误: %v\n", t.nodeID, err)
			continue
		}

		go t.handleIncomingConn(conn)
	}
}

func (t *TCPTransport) handleIncomingConn(conn net.Conn) {
	defer conn.Close()

	reader := bufio.NewReader(conn)
	var peerID string

	for {
		select {
		case <-t.stopCh:
			return
		default:
		}

		line, err := reader.ReadBytes('\n')
		if err != nil {
			if peerID != "" {
				fmt.Printf("[Transport %s] 与 %s 断开连接\n", t.nodeID, peerID)
			}
			return
		}

		var msg raft.Message
		if err := json.Unmarshal(line, &msg); err != nil {
			fmt.Printf("[Transport %s] 解析消息失败: %v\n", t.nodeID, err)
			continue
		}

		if peerID == "" {
			peerID = msg.FromID
			t.mu.Lock()
			t.conns[peerID] = conn
			t.mu.Unlock()
			fmt.Printf("[Transport %s] 收到来自 %s 的连接\n", t.nodeID, peerID)
		}

		if t.messageHandler != nil {
			t.messageHandler(msg)
		}
	}
}

func (t *TCPTransport) connectAllPeers() {
	for peerID, peerAddr := range t.peers {
		go t.connectPeer(peerID, peerAddr)
	}
}

func (t *TCPTransport) connectPeer(peerID, peerAddr string) {
	for {
		select {
		case <-t.stopCh:
			return
		default:
		}

		conn, err := net.DialTimeout("tcp", peerAddr, 2*time.Second)
		if err != nil {
			time.Sleep(1 * time.Second)
			continue
		}

		fmt.Printf("[Transport %s] 已连接到 %s (%s)\n", t.nodeID, peerID, peerAddr)

		t.mu.Lock()
		if oldConn, ok := t.conns[peerID]; ok {
			oldConn.Close()
		}
		t.conns[peerID] = conn

		ch := make(chan raft.Message, 100)
		t.outgoing[peerID] = ch
		t.mu.Unlock()

		go t.sendLoop(peerID, conn, ch)
		go t.readLoop(peerID, conn)

		return
	}
}

func (t *TCPTransport) sendLoop(peerID string, conn net.Conn, ch <-chan raft.Message) {
	writer := bufio.NewWriter(conn)
	for {
		select {
		case <-t.stopCh:
			return
		case msg, ok := <-ch:
			if !ok {
				return
			}
			data, err := json.Marshal(msg)
			if err != nil {
				fmt.Printf("[Transport %s] 序列化消息失败: %v\n", t.nodeID, err)
				continue
			}
			data = append(data, '\n')
			if _, err := writer.Write(data); err != nil {
				fmt.Printf("[Transport %s] 发送给 %s 失败: %v\n", t.nodeID, peerID, err)
				return
			}
			writer.Flush()
		}
	}
}

func (t *TCPTransport) readLoop(peerID string, conn net.Conn) {
	reader := bufio.NewReader(conn)
	for {
		select {
		case <-t.stopCh:
			return
		default:
		}

		line, err := reader.ReadBytes('\n')
		if err != nil {
			fmt.Printf("[Transport %s] 从 %s 读取失败: %v，尝试重连...\n", t.nodeID, peerID, err)
			t.mu.Lock()
			delete(t.conns, peerID)
			delete(t.outgoing, peerID)
			t.mu.Unlock()
			go t.reconnectPeer(peerID)
			return
		}

		var msg raft.Message
		if err := json.Unmarshal(line, &msg); err != nil {
			fmt.Printf("[Transport %s] 解析消息失败: %v\n", t.nodeID, err)
			continue
		}

		if t.messageHandler != nil {
			t.messageHandler(msg)
		}
	}
}

func (t *TCPTransport) reconnectPeer(peerID string) {
	peerAddr, ok := t.peers[peerID]
	if !ok {
		return
	}
	for {
		select {
		case <-t.stopCh:
			return
		default:
		}

		time.Sleep(1 * time.Second)

		conn, err := net.DialTimeout("tcp", peerAddr, 2*time.Second)
		if err != nil {
			continue
		}

		fmt.Printf("[Transport %s] 重新连接到 %s\n", t.nodeID, peerID)

		t.mu.Lock()
		t.conns[peerID] = conn
		ch := make(chan raft.Message, 100)
		t.outgoing[peerID] = ch
		t.mu.Unlock()

		go t.sendLoop(peerID, conn, ch)
		go t.readLoop(peerID, conn)
		return
	}
}

func (t *TCPTransport) Send(toID string, msg raft.Message) error {
	t.mu.RLock()
	ch, ok := t.outgoing[toID]
	t.mu.RUnlock()

	if !ok {
		return fmt.Errorf("未连接到节点 %s", toID)
	}

	select {
	case ch <- msg:
		return nil
	default:
		return fmt.Errorf("发送缓冲区已满 %s", toID)
	}
}

func (t *TCPTransport) Broadcast(msg raft.Message) error {
	t.mu.RLock()
	peerIDs := make([]string, 0, len(t.outgoing))
	for id := range t.outgoing {
		peerIDs = append(peerIDs, id)
	}
	t.mu.RUnlock()

	var errs []error
	for _, peerID := range peerIDs {
		if err := t.Send(peerID, msg); err != nil {
			errs = append(errs, err)
		}
	}

	if len(errs) > 0 {
		return fmt.Errorf("广播部分失败: %v", errs)
	}
	return nil
}

func (t *TCPTransport) IsConnected(peerID string) bool {
	t.mu.RLock()
	defer t.mu.RUnlock()
	_, ok := t.conns[peerID]
	return ok
}

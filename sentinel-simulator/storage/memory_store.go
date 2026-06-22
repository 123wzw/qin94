package storage

import (
	"fmt"
	"sync"

	"sentinel-simulator/raft"
)

type MemoryStore struct {
	mu            sync.RWMutex
	nodeStatuses  map[string]raft.NodeStatus
	clusterStatus *raft.ClusterStatus
}

func NewMemoryStore() *MemoryStore {
	return &MemoryStore{
		nodeStatuses: make(map[string]raft.NodeStatus),
	}
}

func (s *MemoryStore) SaveNodeStatus(status raft.NodeStatus) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.nodeStatuses[status.ID] = status
	return nil
}

func (s *MemoryStore) GetNodeStatus(id string) (*raft.NodeStatus, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	status, ok := s.nodeStatuses[id]
	if !ok {
		return nil, fmt.Errorf("节点 %s 不存在", id)
	}
	return &status, nil
}

func (s *MemoryStore) SaveClusterStatus(status raft.ClusterStatus) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.clusterStatus = &status
	return nil
}

func (s *MemoryStore) GetClusterStatus() (*raft.ClusterStatus, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	if s.clusterStatus == nil {
		return nil, fmt.Errorf("集群状态不存在")
	}
	return s.clusterStatus, nil
}

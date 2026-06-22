package storage

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"

	"sentinel-simulator/raft"
)

type EtcdStore struct {
	client *clientv3.Client
	prefix string
}

func NewEtcdStore(endpoints []string, prefix string) (*EtcdStore, error) {
	cli, err := clientv3.New(clientv3.Config{
		Endpoints:   endpoints,
		DialTimeout: 5 * time.Second,
	})
	if err != nil {
		return nil, fmt.Errorf("连接etcd失败: %w", err)
	}

	return &EtcdStore{
		client: cli,
		prefix: prefix,
	}, nil
}

func (s *EtcdStore) nodeKey(id string) string {
	return fmt.Sprintf("%s/nodes/%s", s.prefix, id)
}

func (s *EtcdStore) clusterKey() string {
	return fmt.Sprintf("%s/cluster", s.prefix)
}

func (s *EtcdStore) SaveNodeStatus(status raft.NodeStatus) error {
	data, err := json.Marshal(status)
	if err != nil {
		return err
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	_, err = s.client.Put(ctx, s.nodeKey(status.ID), string(data))
	return err
}

func (s *EtcdStore) GetNodeStatus(id string) (*raft.NodeStatus, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	resp, err := s.client.Get(ctx, s.nodeKey(id))
	if err != nil {
		return nil, err
	}

	if len(resp.Kvs) == 0 {
		return nil, fmt.Errorf("节点 %s 不存在", id)
	}

	var status raft.NodeStatus
	if err := json.Unmarshal(resp.Kvs[0].Value, &status); err != nil {
		return nil, err
	}

	return &status, nil
}

func (s *EtcdStore) SaveClusterStatus(status raft.ClusterStatus) error {
	data, err := json.Marshal(status)
	if err != nil {
		return err
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	_, err = s.client.Put(ctx, s.clusterKey(), string(data))
	return err
}

func (s *EtcdStore) GetClusterStatus() (*raft.ClusterStatus, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	resp, err := s.client.Get(ctx, s.clusterKey())
	if err != nil {
		return nil, err
	}

	if len(resp.Kvs) == 0 {
		return nil, fmt.Errorf("集群状态不存在")
	}

	var status raft.ClusterStatus
	if err := json.Unmarshal(resp.Kvs[0].Value, &status); err != nil {
		return nil, err
	}

	return &status, nil
}

func (s *EtcdStore) Close() error {
	return s.client.Close()
}

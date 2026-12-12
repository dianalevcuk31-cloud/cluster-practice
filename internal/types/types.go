package types

import "time"

type NodeInfo struct {
	ID       string    `json:"id"`
	Addr     string    `json:"addr"`
	LastSeen time.Time `json:"last_seen"`
}

type SpawnRequest struct {
	ReplicaID string `json:"replica_id"`
	Service   string `json:"service"`
	Config    []byte `json:"config"`
}

type ReplicaStatus struct {
	ID        string    `json:"id"`
	NodeID    string    `json:"node_id"`
	Port      int       `json:"port"`
	State     string    `json:"state"`
	StartedAt time.Time `json:"started_at"`
	CPU       float64   `json:"cpu"`
}

type ClusterStatus struct {
	Nodes    []NodeInfo                `json:"nodes"`
	Services map[string]*ServiceStatus `json:"services"`
}

type ServiceStatus struct {
	Desired  int             `json:"desired"`
	Replicas []ReplicaStatus `json:"replicas"`
}

type ReplicaFailed struct {
	ReplicaID string `json:"replica_id"`
	NodeID    string `json:"node_id"`
}

// Ответ агента на POST /replicas
type SpawnResponse struct {
	ReplicaID string `json:"replica_id"`
	NodeID    string `json:"node_id"`
	Port      int    `json:"port"`
}
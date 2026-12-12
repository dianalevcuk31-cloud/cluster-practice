package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"strings"
	"sync"
	"time"

	"cluster-practice/internal/types"
)

const (
	ScaleUpThreshold   = 70.0 // средний CPU выше — добавляем реплику
	ScaleDownThreshold = 30.0 // средний CPU ниже — убираем реплику
	DefaultMin         = 1
	DefaultMax         = 10
)

type ServiceState struct {
	Name        string
	Desired     int
	MinReplicas int
	MaxReplicas int
	Config      []byte
	Replicas    map[string]*types.ReplicaStatus
}

type Controller struct {
	mu       sync.RWMutex
	nodes    map[string]*types.NodeInfo
	services map[string]*ServiceState
	rr       map[string]int
}

func NewController() *Controller {
	return &Controller{
		nodes:    make(map[string]*types.NodeInfo),
		services: make(map[string]*ServiceState),
		rr:       make(map[string]int),
	}
}

func (c *Controller) handleRegister(w http.ResponseWriter, r *http.Request) {
	var info types.NodeInfo
	if err := json.NewDecoder(r.Body).Decode(&info); err != nil {
		http.Error(w, err.Error(), 400)
		return
	}
	info.LastSeen = time.Now()

	c.mu.Lock()
	c.nodes[info.ID] = &info
	c.mu.Unlock()

	log.Printf("heartbeat от ноды %s (%s)", info.ID, info.Addr)
	w.WriteHeader(204)
}

func (c *Controller) handleDeploy(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Service     string `json:"service"`
		Replicas    int    `json:"replicas"`
		MinReplicas int    `json:"min_replicas"`
		MaxReplicas int    `json:"max_replicas"`
		Config      []byte `json:"config"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), 400)
		return
	}

	c.mu.Lock()
	svc, ok := c.services[req.Service]
	if !ok {
		svc = &ServiceState{
			Name:        req.Service,
			Replicas:    make(map[string]*types.ReplicaStatus),
			MinReplicas: DefaultMin,
			MaxReplicas: DefaultMax,
		}
		c.services[req.Service] = svc
	}
	svc.Desired = req.Replicas
	if req.MinReplicas > 0 {
		svc.MinReplicas = req.MinReplicas
	}
	if req.MaxReplicas > 0 {
		svc.MaxReplicas = req.MaxReplicas
	}
	if req.Config != nil {
		svc.Config = req.Config
	}
	c.mu.Unlock()

	fmt.Fprintf(w, "для сервиса %s желаемое число реплик = %d (min=%d, max=%d)\n",
		req.Service, req.Replicas, svc.MinReplicas, svc.MaxReplicas)
}

func (c *Controller) handleStatus(w http.ResponseWriter, r *http.Request) {
	c.mu.RLock()
	defer c.mu.RUnlock()

	out := types.ClusterStatus{
		Nodes:    make([]types.NodeInfo, 0, len(c.nodes)),
		Services: make(map[string]*types.ServiceStatus),
	}
	for _, n := range c.nodes {
		out.Nodes = append(out.Nodes, *n)
	}
	for name, svc := range c.services {
		replicas := make([]types.ReplicaStatus, 0, len(svc.Replicas))
		for _, rp := range svc.Replicas {
			replicas = append(replicas, *rp)
		}
		out.Services[name] = &types.ServiceStatus{
			Desired:  svc.Desired,
			Replicas: replicas,
		}
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(out)
}

func (c *Controller) handleReplicaFailed(w http.ResponseWriter, r *http.Request) {
	var req types.ReplicaFailed
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), 400)
		return
	}

	c.mu.Lock()
	for _, svc := range c.services {
		if _, ok := svc.Replicas[req.ReplicaID]; ok {
			delete(svc.Replicas, req.ReplicaID)
			log.Printf("реплика %s упала (нода %s), удалена из состояния", req.ReplicaID, req.NodeID)
			break
		}
	}
	c.mu.Unlock()

	w.WriteHeader(204)
}

func (c *Controller) handleProxy(w http.ResponseWriter, r *http.Request) {
	path := strings.TrimPrefix(r.URL.Path, "/proxy/")
	parts := strings.SplitN(path, "/", 2)
	if len(parts) < 1 || parts[0] == "" {
		http.Error(w, "bad path", 400)
		return
	}
	serviceName := parts[0]
	rest := ""
	if len(parts) == 2 {
		rest = parts[1]
	}

	c.mu.Lock()
	svc, ok := c.services[serviceName]
	if !ok {
		c.mu.Unlock()
		http.Error(w, "service not found", 404)
		return
	}

	var alive []*types.ReplicaStatus
	for _, rp := range svc.Replicas {
		if rp.State != "running" || rp.Port == 0 {
			continue
		}
		if node, ok := c.nodes[rp.NodeID]; ok && time.Since(node.LastSeen) < 15*time.Second {
			alive = append(alive, rp)
		}
	}
	if len(alive) == 0 {
		c.mu.Unlock()
		http.Error(w, "no running replicas", 503)
		return
	}

	idx := c.rr[serviceName] % len(alive)
	c.rr[serviceName]++
	target := alive[idx]
	node := c.nodes[target.NodeID]
	c.mu.Unlock()

	targetURL := fmt.Sprintf("%s/%s", nodeBase(node.Addr, target.Port), rest)
	if r.URL.RawQuery != "" {
		targetURL += "?" + r.URL.RawQuery
	}

	req, err := http.NewRequest(r.Method, targetURL, r.Body)
	if err != nil {
		http.Error(w, err.Error(), 500)
		return
	}
	for k, vv := range r.Header {
		for _, v := range vv {
			req.Header.Add(k, v)
		}
	}

	client := &http.Client{Timeout: 10 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		http.Error(w, "upstream error: "+err.Error(), 502)
		return
	}
	defer resp.Body.Close()

	for k, vv := range resp.Header {
		for _, v := range vv {
			w.Header().Add(k, v)
		}
	}
	w.WriteHeader(resp.StatusCode)
	io.Copy(w, resp.Body)

	log.Printf("proxy %s -> %s (реплика %s)", r.URL.Path, targetURL, target.ID)
}

// nodeBase собирает http://host:port, отрезая порт агента от node.Addr
func nodeBase(nodeAddr string, replicaPort int) string {
	host := nodeAddr
	host = strings.TrimPrefix(host, "http://")
	host = strings.TrimPrefix(host, "https://")
	if i := strings.LastIndex(host, ":"); i > 0 {
		host = host[:i]
	}
	return fmt.Sprintf("http://%s:%d", host, replicaPort)
}

func (c *Controller) fetchAgentReplicas(n *types.NodeInfo) []types.ReplicaStatus {
	resp, err := http.Get(n.Addr + "/replicas")
	if err != nil {
		return nil
	}
	defer resp.Body.Close()
	var out []types.ReplicaStatus
	json.NewDecoder(resp.Body).Decode(&out)
	return out
}

// Опрос /metrics одной реплики
func (c *Controller) fetchReplicaCPU(nodeAddr string, replicaPort int) (float64, error) {
	url := nodeBase(nodeAddr, replicaPort) + "/metrics"
	client := &http.Client{Timeout: 3 * time.Second}
	resp, err := client.Get(url)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	var m map[string]float64
	if err := json.NewDecoder(resp.Body).Decode(&m); err != nil {
		return 0, err
	}
	return m["cpu"], nil
}

// Автоскейл: считаем средний CPU и подкручиваем desired
func (c *Controller) autoscale(serviceName string) {
	c.mu.RLock()
	svc, ok := c.services[serviceName]
	if !ok {
		c.mu.RUnlock()
		return
	}
	var live []struct {
		nodeAddr string
		port     int
	}
	for _, rp := range svc.Replicas {
		if rp.State != "running" || rp.Port == 0 {
			continue
		}
		if node, ok := c.nodes[rp.NodeID]; ok && time.Since(node.LastSeen) < 15*time.Second {
			live = append(live, struct {
				nodeAddr string
				port     int
			}{node.Addr, rp.Port})
		}
	}
	desired := svc.Desired
	min := svc.MinReplicas
	max := svc.MaxReplicas
	c.mu.RUnlock()

	if len(live) == 0 {
		return
	}

	var sum float64
	var cnt int
	for _, l := range live {
		cpu, err := c.fetchReplicaCPU(l.nodeAddr, l.port)
		if err != nil {
			continue
		}
		sum += cpu
		cnt++
	}
	if cnt == 0 {
		return
	}
	avg := sum / float64(cnt)

	newDesired := desired
	if avg > ScaleUpThreshold && desired < max {
		newDesired = desired + 1
	} else if avg < ScaleDownThreshold && desired > min {
		newDesired = desired - 1
	}

	if newDesired != desired {
		c.mu.Lock()
		svc.Desired = newDesired
		c.mu.Unlock()
		log.Printf("[autoscale] сервис %s: средний CPU %.1f%% → desired %d → %d", serviceName, avg, desired, newDesired)
	}
}

func (c *Controller) reconcileLoop() {
	for {
		time.Sleep(5 * time.Second)

		c.mu.RLock()
		serviceNames := make([]string, 0, len(c.services))
		for name := range c.services {
			serviceNames = append(serviceNames, name)
		}
		c.mu.RUnlock()

		for _, name := range serviceNames {
			c.autoscale(name)
			c.reconcile(name)
		}
	}
}

func (c *Controller) reconcile(serviceName string) {
	c.mu.Lock()
	svc, ok := c.services[serviceName]
	if !ok {
		c.mu.Unlock()
		return
	}
	desired := svc.Desired
	config := svc.Config

	alive := make(map[string]*types.ReplicaStatus)
	aliveByNode := make(map[string]int)
	for id, rp := range svc.Replicas {
		if rp.State != "running" {
			continue
		}
		if node, ok := c.nodes[rp.NodeID]; ok && time.Since(node.LastSeen) < 15*time.Second {
			alive[id] = rp
			aliveByNode[rp.NodeID]++
		}
	}

	var availNodes []*types.NodeInfo
	for _, n := range c.nodes {
		if time.Since(n.LastSeen) < 15*time.Second {
			availNodes = append(availNodes, n)
		}
	}
	c.mu.Unlock()

	if len(availNodes) == 0 {
		return
	}

	for _, n := range availNodes {
		nodeReplicas := c.fetchAgentReplicas(n)
		actualSet := make(map[string]bool)
		for _, rp := range nodeReplicas {
			if rp.State == "running" {
				actualSet[rp.ID] = true
			}
		}
		for id, rp := range alive {
			if rp.NodeID != n.ID {
				continue
			}
			if !actualSet[id] {
				log.Printf("реплика %s на ноде %s не найдена у агента — считаем упавшей", id, n.ID)
				c.mu.Lock()
				delete(svc.Replicas, id)
				c.mu.Unlock()
				delete(alive, id)
				aliveByNode[n.ID]--
			}
		}
	}

	for len(alive) < desired {
		target := availNodes[0]
		minCnt := aliveByNode[target.ID]
		for _, n := range availNodes[1:] {
			if aliveByNode[n.ID] < minCnt {
				minCnt = aliveByNode[n.ID]
				target = n
			}
		}

		replicaID := fmt.Sprintf("r-%d", time.Now().UnixNano())
		req := types.SpawnRequest{
			ReplicaID: replicaID,
			Service:   serviceName,
			Config:    config,
		}
		body, _ := json.Marshal(req)
		resp, err := http.Post(target.Addr+"/replicas", "application/json", bytes.NewReader(body))
		if err != nil {
			log.Printf("не удалось запустить на %s: %v", target.ID, err)
			break
		}

		var spawnResp types.SpawnResponse
		json.NewDecoder(resp.Body).Decode(&spawnResp)
		resp.Body.Close()

		if resp.StatusCode != 201 {
			log.Printf("агент %s вернул %d", target.ID, resp.StatusCode)
			break
		}

		c.mu.Lock()
		svc.Replicas[replicaID] = &types.ReplicaStatus{
			ID:        replicaID,
			NodeID:    target.ID,
			Port:      spawnResp.Port,
			State:     "running",
			StartedAt: time.Now(),
		}
		c.mu.Unlock()

		alive[replicaID] = svc.Replicas[replicaID]
		aliveByNode[target.ID]++
		log.Printf("запущена реплика %s на ноде %s, порт %d (теперь %d/%d)", replicaID, target.ID, spawnResp.Port, len(alive), desired)
	}

	for len(alive) > desired {
		var victimID string
		var victim *types.ReplicaStatus
		for id, rp := range alive {
			victimID = id
			victim = rp
			break
		}
		node := c.nodes[victim.NodeID]

		req, _ := http.NewRequest(http.MethodDelete, node.Addr+"/replicas/"+victimID, nil)
		resp, err := http.DefaultClient.Do(req)
		if err == nil {
			resp.Body.Close()
		}

		c.mu.Lock()
		delete(svc.Replicas, victimID)
		c.mu.Unlock()

		delete(alive, victimID)
		aliveByNode[victim.NodeID]--
		log.Printf("остановлена реплика %s (теперь %d/%d)", victimID, len(alive), desired)
	}
}

func main() {
	port := flag.Int("port", 8080, "порт контроллера")
	flag.Parse()

	c := NewController()
	go c.reconcileLoop()

	mux := http.NewServeMux()
	mux.HandleFunc("/register", c.handleRegister)
	mux.HandleFunc("/deploy", c.handleDeploy)
	mux.HandleFunc("/status", c.handleStatus)
	mux.HandleFunc("/replica-failed", c.handleReplicaFailed)
	mux.HandleFunc("/proxy/", c.handleProxy)

	log.Printf("контроллер слушает :%d", *port)
	log.Fatal(http.ListenAndServe(fmt.Sprintf(":%d", *port), mux))
}
package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/exec"
	"sync"
	"time"

	"cluster-practice/internal/types"
)

type Agent struct {
	ID        string
	CtrlURL   string
	WorkerBin string

	mu     sync.Mutex
	procs  map[string]*exec.Cmd
	status map[string]*types.ReplicaStatus
}

func NewAgent(id, ctrlURL, workerBin string) *Agent {
	return &Agent{
		ID:        id,
		CtrlURL:   ctrlURL,
		WorkerBin: workerBin,
		procs:     make(map[string]*exec.Cmd),
		status:    make(map[string]*types.ReplicaStatus),
	}
}

// Просим ОС выделить свободный порт
func pickFreePort() (int, error) {
	l, err := net.Listen("tcp", ":0")
	if err != nil {
		return 0, err
	}
	port := l.Addr().(*net.TCPAddr).Port
	l.Close()
	return port, nil
}

func (a *Agent) spawn(req types.SpawnRequest) (int, error) {
	a.mu.Lock()
	defer a.mu.Unlock()

	if _, ok := a.procs[req.ReplicaID]; ok {
		return 0, fmt.Errorf("реплика %s уже существует", req.ReplicaID)
	}

	port, err := pickFreePort()
	if err != nil {
		return 0, err
	}

	cmd := exec.Command(a.WorkerBin, "--id", req.ReplicaID, "--port", fmt.Sprintf("%d", port))
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr

	if err := cmd.Start(); err != nil {
		return 0, err
	}

	a.procs[req.ReplicaID] = cmd
	a.status[req.ReplicaID] = &types.ReplicaStatus{
		ID:        req.ReplicaID,
		NodeID:    a.ID,
		Port:      port,
		State:     "running",
		StartedAt: time.Now(),
	}

	go func() {
		cmd.Wait()
		a.mu.Lock()
		if st, ok := a.status[req.ReplicaID]; ok {
			st.State = "stopped"
		}
		delete(a.procs, req.ReplicaID)
		a.mu.Unlock()
		log.Printf("реплика %s завершилась", req.ReplicaID)

		body, _ := json.Marshal(types.ReplicaFailed{
			ReplicaID: req.ReplicaID,
			NodeID:    a.ID,
		})
		resp, err := http.Post(a.CtrlURL+"/replica-failed", "application/json", bytes.NewReader(body))
		if err == nil {
			resp.Body.Close()
		}
	}()

	log.Printf("запущена реплика %s на порту %d", req.ReplicaID, port)
	return port, nil
}

func (a *Agent) kill(replicaID string) error {
	a.mu.Lock()
	cmd, ok := a.procs[replicaID]
	a.mu.Unlock()
	if !ok {
		return fmt.Errorf("реплика %s не найдена", replicaID)
	}
	cmd.Process.Kill()

	// даём процессу время умереть, чтобы освободился порт
	for i := 0; i < 50; i++ {
		a.mu.Lock()
		_, stillThere := a.procs[replicaID]
		a.mu.Unlock()
		if !stillThere {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	return nil
}

func (a *Agent) list() []types.ReplicaStatus {
	a.mu.Lock()
	defer a.mu.Unlock()
	out := make([]types.ReplicaStatus, 0, len(a.status))
	for _, st := range a.status {
		out = append(out, *st)
	}
	return out
}

func (a *Agent) handleReplicas(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodPost:
		var req types.SpawnRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), 400)
			return
		}
		port, err := a.spawn(req)
		if err != nil {
			http.Error(w, err.Error(), 500)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(201)
		json.NewEncoder(w).Encode(types.SpawnResponse{
			ReplicaID: req.ReplicaID,
			NodeID:    a.ID,
			Port:      port,
		})
	case http.MethodGet:
		json.NewEncoder(w).Encode(a.list())
	default:
		http.Error(w, "method not allowed", 405)
	}
}

func (a *Agent) handleReplicaByID(w http.ResponseWriter, r *http.Request) {
	id := r.URL.Path[len("/replicas/"):]
	if id == "" || r.Method != http.MethodDelete {
		http.Error(w, "bad request", 400)
		return
	}
	if err := a.kill(id); err != nil {
		http.Error(w, err.Error(), 404)
		return
	}
	w.WriteHeader(204)
}

func (a *Agent) heartbeatLoop(addr string) {
	for {
		info := types.NodeInfo{ID: a.ID, Addr: addr}
		body, _ := json.Marshal(info)
		resp, err := http.Post(a.CtrlURL+"/register", "application/json", bytes.NewReader(body))
		if err == nil {
			resp.Body.Close()
		} else {
			log.Printf("heartbeat не прошёл: %v", err)
		}
		time.Sleep(5 * time.Second)
	}
}

func main() {
	id := flag.String("id", "node1", "id ноды")
	ctrl := flag.String("ctrl", "http://127.0.0.1:8080", "URL контроллера")
	worker := flag.String("worker", "./worker.exe", "путь к бинарю worker")
	port := flag.Int("port", 9090, "порт агента")
	flag.Parse()

	a := NewAgent(*id, *ctrl, *worker)

	addr := fmt.Sprintf("http://127.0.0.1:%d", *port)
	go a.heartbeatLoop(addr)

	mux := http.NewServeMux()
	mux.HandleFunc("/replicas", a.handleReplicas)
	mux.HandleFunc("/replicas/", a.handleReplicaByID)

	log.Printf("агент %s слушает :%d", *id, *port)
	log.Fatal(http.ListenAndServe(fmt.Sprintf(":%d", *port), mux))
}
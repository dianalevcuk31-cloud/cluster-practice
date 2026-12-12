package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"math/rand"
	"net/http"
	"sync"
	"time"
)

func main() {
	id := flag.String("id", "unknown", "id реплики")
	port := flag.Int("port", 0, "порт (0 = случайный)")
	flag.Parse()

	if *port == 0 {
		*port = 10000 + rand.Intn(50000)
	}

	var (
		mu         sync.Mutex
		loadFactor = 20.0 // базовая нагрузка, %
	)

	mux := http.NewServeMux()

	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, "ok")
	})

	mux.HandleFunc("/work", func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(time.Duration(rand.Intn(200)) * time.Millisecond)
		fmt.Fprintf(w, "реплика %s выполнила работу\n", *id)
	})

	// Метрика нагрузки
	mux.HandleFunc("/metrics", func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		base := loadFactor
		mu.Unlock()
		// небольшой шум вокруг базового значения
		cpu := base + (rand.Float64()*10 - 5)
		if cpu < 0 {
			cpu = 0
		}
		if cpu > 100 {
			cpu = 100
		}
		json.NewEncoder(w).Encode(map[string]float64{"cpu": cpu})
	})

	// Ручка для демонстрации: выставить нагрузку
	// GET /load?value=90 — установить 90%
	mux.HandleFunc("/load", func(w http.ResponseWriter, r *http.Request) {
		v := r.URL.Query().Get("value")
		if v != "" {
			var f float64
			fmt.Sscanf(v, "%f", &f)
			mu.Lock()
			loadFactor = f
			mu.Unlock()
		}
		mu.Lock()
		fmt.Fprintf(w, "нагрузка реплики %s = %.0f%%\n", *id, loadFactor)
		mu.Unlock()
	})

	log.Printf("worker %s слушает :%d", *id, *port)
	log.Fatal(http.ListenAndServe(fmt.Sprintf(":%d", *port), mux))
}
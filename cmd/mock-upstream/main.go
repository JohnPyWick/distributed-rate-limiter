package main

import (
	"encoding/json"
	"log"
	"net/http"
	"os"
	"strconv"
	"time"
)

func main() {
	addr := ":8082"
	if value := os.Getenv("HTTP_ADDR"); value != "" {
		addr = value
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{"status": "ok"})
	})
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		if ms := r.URL.Query().Get("sleep_ms"); ms != "" {
			delay, _ := strconv.Atoi(ms)
			time.Sleep(time.Duration(delay) * time.Millisecond)
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"status":    "ok",
			"path":      r.URL.Path,
			"timestamp": time.Now().UTC(),
		})
	})

	log.Printf("mock upstream listening on %s", addr)
	log.Fatal(http.ListenAndServe(addr, mux))
}

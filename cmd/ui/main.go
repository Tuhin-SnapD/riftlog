// Command ui serves an interactive observability workbench and live cluster
// sandbox for riftlog and every Maelstrom service in this repository.
// It spawns the real compiled Go binaries over stdio, routes Maelstrom JSON
// messages through an in-process linearizable lin-kv service and fault
// injector, and surfaces real Maelstrom workload evidence from results/.
package main

import (
	"embed"
	"encoding/json"
	"flag"
	"fmt"
	"io/fs"
	"log"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"
)

//go:embed web/*
var webFS embed.FS

func main() {
	addr := flag.String("addr", "127.0.0.1:8090", "HTTP listen address")
	binDir := flag.String("bin", "bin", "directory containing compiled service binaries")
	resultsDir := flag.String("results", "results", "directory containing Maelstrom workload results")
	docsDir := flag.String("docs", "docs", "directory containing repo docs assets")
	autoStart := flag.String("start", "riftlog", "service to auto-start on boot (empty to leave stopped)")
	flag.Parse()

	cm := NewClusterManager(*binDir)
	defer cm.Stop()

	// Graceful shutdown cleans up spawned node subprocesses.
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)
	go func() {
		<-sigCh
		cm.Stop()
		os.Exit(0)
	}()

	if *autoStart != "" {
		if err := cm.Start(ClusterConfig{Service: *autoStart, NodeCount: 3, Topology: "full"}); err != nil {
			log.Printf("auto-start %s skipped: %v", *autoStart, err)
		}
	}

	mux := http.NewServeMux()

	// Static embedded frontend
	sub, err := fs.Sub(webFS, "web")
	if err != nil {
		log.Fatal(err)
	}
	mux.Handle("/", http.FileServer(http.FS(sub)))

	// Repo docs SVG fallback (e.g., docs/broadcast-partition.svg)
	mux.Handle("/docs/", http.StripPrefix("/docs/", http.FileServer(http.Dir(*docsDir))))

	// Services & cluster lifecycle
	mux.HandleFunc("/api/services", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]any{"services": cm.Services()})
	})
	mux.HandleFunc("/api/cluster/snapshot", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, cm.Snapshot())
	})
	mux.HandleFunc("/api/cluster/start", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			writeErr(w, http.StatusMethodNotAllowed, "POST required")
			return
		}
		var cfg ClusterConfig
		if err := json.NewDecoder(r.Body).Decode(&cfg); err != nil {
			writeErr(w, http.StatusBadRequest, err.Error())
			return
		}
		if err := cm.Start(cfg); err != nil {
			writeErr(w, http.StatusBadRequest, err.Error())
			return
		}
		writeJSON(w, http.StatusOK, cm.Snapshot())
	})
	mux.HandleFunc("/api/cluster/stop", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			writeErr(w, http.StatusMethodNotAllowed, "POST required")
			return
		}
		cm.Stop()
		writeJSON(w, http.StatusOK, cm.Snapshot())
	})

	// Real RPC invocation against a live node subprocess
	mux.HandleFunc("/api/cluster/rpc", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			writeErr(w, http.StatusMethodNotAllowed, "POST required")
			return
		}
		var req struct {
			Node      string         `json:"node"`
			Body      map[string]any `json:"body"`
			TimeoutMs int            `json:"timeoutMs"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeErr(w, http.StatusBadRequest, err.Error())
			return
		}
		timeout := 5 * time.Second
		if req.TimeoutMs > 0 && req.TimeoutMs <= 15000 {
			timeout = time.Duration(req.TimeoutMs) * time.Millisecond
		}
		resp, lat, err := cm.Call(req.Node, req.Body, timeout)
		if err != nil {
			writeJSON(w, http.StatusOK, map[string]any{
				"ok":        false,
				"error":     err.Error(),
				"latencyMs": lat,
			})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"ok":        resp.Body["type"] != "error",
			"reply":     resp,
			"latencyMs": lat,
		})
	})

	// Fault injection / nemesis
	mux.HandleFunc("/api/cluster/partition", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			writeErr(w, http.StatusMethodNotAllowed, "POST required")
			return
		}
		var req struct {
			Action      string `json:"action"` // link | isolate | split | heal
			A           string `json:"a"`
			B           string `json:"b"`
			Node        string `json:"node"`
			Partitioned bool   `json:"partitioned"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeErr(w, http.StatusBadRequest, err.Error())
			return
		}
		switch req.Action {
		case "link":
			cm.SetPartitionLink(req.A, req.B, req.Partitioned)
		case "isolate":
			cm.IsolateNode(req.Node)
		case "split":
			cm.SplitBrain()
		case "heal":
			cm.HealAll()
		default:
			writeErr(w, http.StatusBadRequest, "unknown partition action")
			return
		}
		writeJSON(w, http.StatusOK, cm.Snapshot())
	})
	mux.HandleFunc("/api/cluster/faults", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			writeErr(w, http.StatusMethodNotAllowed, "POST required")
			return
		}
		var cfg FaultConfig
		if err := json.NewDecoder(r.Body).Decode(&cfg); err != nil {
			writeErr(w, http.StatusBadRequest, err.Error())
			return
		}
		cm.SetFaults(cfg)
		writeJSON(w, http.StatusOK, cm.Snapshot())
	})

	// Real-time Server-Sent Events stream
	mux.HandleFunc("/api/stream", func(w http.ResponseWriter, r *http.Request) {
		flusher, ok := w.(http.Flusher)
		if !ok {
			http.Error(w, "streaming unsupported", http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		w.Header().Set("Cache-Control", "no-cache")
		w.Header().Set("Connection", "keep-alive")

		ch := cm.Subscribe()
		defer cm.Unsubscribe(ch)

		snapBytes, _ := json.Marshal(cm.Snapshot())
		fmt.Fprintf(w, "event: snapshot\ndata: %s\n\n", string(snapBytes))
		flusher.Flush()

		keepalive := time.NewTicker(15 * time.Second)
		defer keepalive.Stop()
		for {
			select {
			case frame, ok := <-ch:
				if !ok {
					return
				}
				_, _ = w.Write([]byte(frame))
				flusher.Flush()
			case <-keepalive.C:
				_, _ = w.Write([]byte(": ping\n\n"))
				flusher.Flush()
			case <-r.Context().Done():
				return
			}
		}
	})

	// Real Maelstrom evidence explorer
	mux.HandleFunc("/api/results", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]any{
			"results":   loadResults(*resultsDir),
			"hasDocSvg": fileExists(filepath.Join(*docsDir, "broadcast-partition.svg")),
		})
	})
	mux.HandleFunc("/api/results/", func(w http.ResponseWriter, r *http.Request) {
		rest := strings.TrimPrefix(r.URL.Path, "/api/results/")
		parts := strings.SplitN(rest, "/", 2)
		if len(parts) != 2 || parts[0] == "" || parts[1] == "" {
			writeErr(w, http.StatusNotFound, "invalid results path")
			return
		}
		full, ok := safeResultFile(*resultsDir, parts[0], parts[1])
		if !ok {
			writeErr(w, http.StatusNotFound, "file not found")
			return
		}
		switch filepath.Ext(full) {
		case ".svg":
			w.Header().Set("Content-Type", "image/svg+xml")
		case ".html":
			w.Header().Set("Content-Type", "text/html; charset=utf-8")
		default:
			w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		}
		http.ServeFile(w, r, full)
	})

	log.Printf("riftlog UI listening at http://%s (bin=%s results=%s)", *addr, *binDir, *resultsDir)
	srv := &http.Server{
		Addr:              *addr,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}
	if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		log.Fatal(err)
	}
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func writeErr(w http.ResponseWriter, code int, msg string) {
	writeJSON(w, code, map[string]any{"error": msg})
}

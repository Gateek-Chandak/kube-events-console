package main

import (
	"fmt"
	"log"
	"net/http"
	"os"
	"time"
)

// envOrDefault reads an env var or returns a default.
func envOrDefault(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func main() {
	// Primitive: a "port" is the TCP port this process listens on.
	// In Kubernetes, we’ll map a Service to this port.
	port := envOrDefault("PORT", "8080")

	mux := http.NewServeMux()

	// Primitive: liveness probe endpoint.
	// Why: Kubernetes restarts the container if liveness fails.
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})

	// Primitive: readiness probe endpoint.
	// Why: Kubernetes only sends traffic to Pods that are "ready".
	// For now it's always ready; later we'll check Kubernetes API connectivity.
	mux.HandleFunc("/readyz", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})

	// Primitive: Server-Sent Events (SSE).
	// SSE is an HTTP response that stays open and streams messages to the browser.
	mux.HandleFunc("/api/stream", func(w http.ResponseWriter, r *http.Request) {
		// SSE-required headers
		w.Header().Set("Content-Type", "text/event-stream")
		w.Header().Set("Cache-Control", "no-cache")
		w.Header().Set("Connection", "keep-alive")

		// Primitive: http.Flusher lets us force data out immediately,
		// instead of buffering until the response is "done" (it never is).
		flusher, ok := w.(http.Flusher)
		if !ok {
			http.Error(w, "streaming unsupported", http.StatusInternalServerError)
			return
		}

		// Send an initial comment line (":" lines are ignored by clients)
		// This helps some proxies keep the connection alive.
		_, _ = w.Write([]byte(": connected\n\n"))
		flusher.Flush()

		ticker := time.NewTicker(1 * time.Second)
		defer ticker.Stop()

		for {
			select {
			case <-r.Context().Done():
				// Client disconnected (browser closed tab, etc.)
				return
			case t := <-ticker.C:
				// SSE message format: "data: <payload>\n\n"
				msg := fmt.Sprintf(`{"ts":"%s","type":"Normal","namespace":"local","involvedKind":"Server","involvedName":"watcher","reason":"Tick","message":"hello from watcher","count":1}`,
					t.UTC().Format(time.RFC3339))

				_, _ = w.Write([]byte("data: "))
				_, _ = w.Write([]byte(msg))
				_, _ = w.Write([]byte("\n\n"))
				flusher.Flush()
			}
		}
	})

	srv := &http.Server{
		Addr:              ":" + port,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}

	log.Printf("watcher listening on http://localhost:%s", port)
	if err := srv.ListenAndServe(); err != nil {
		log.Fatalf("server exited: %v", err)
	}
}

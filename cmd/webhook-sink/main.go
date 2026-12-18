// webhook-sink is a demo receiver: it checks the HMAC signature and counts
// deliveries, so `docker compose up` shows the whole path end to end.
// FAIL_EVERY=N answers 503 to every N-th request, to see the retries.
package main

import (
	"crypto/hmac"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"os"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/4upokabra/go-notify/internal/sender"
)

func main() {
	secret := os.Getenv("WEBHOOK_SECRET")
	failEvery, _ := strconv.Atoi(os.Getenv("FAIL_EVERY"))
	var received, rejected, unique atomic.Int64
	seen := map[string]bool{}
	seenCh := make(chan string, 1024)
	go func() {
		for key := range seenCh {
			if !seen[key] {
				seen[key] = true
				unique.Add(1)
			}
		}
	}()

	mux := http.NewServeMux()
	mux.HandleFunc("POST /hook", func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(io.LimitReader(r.Body, 1<<20))
		if !hmac.Equal([]byte(r.Header.Get("X-Signature")), []byte(sender.Sign(secret, body))) {
			rejected.Add(1)
			http.Error(w, "bad signature", http.StatusUnauthorized)
			return
		}
		n := received.Add(1)
		if failEvery > 0 && n%int64(failEvery) == 0 {
			http.Error(w, "try again", http.StatusServiceUnavailable)
			return
		}
		seenCh <- r.Header.Get("Idempotency-Key")
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("GET /stats", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]int64{
			"received": received.Load(), "rejected": rejected.Load(), "unique": unique.Load(),
		})
	})
	slog.Info("webhook sink on :8090")
	srv := &http.Server{Addr: ":8090", Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	if err := srv.ListenAndServe(); err != nil {
		slog.Error("server", "error", err)
		os.Exit(1)
	}
}

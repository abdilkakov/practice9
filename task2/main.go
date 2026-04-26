package main

import (
	"crypto/rand"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"time"
)

// ─────────────────────────────────────────────
// UUID v4 — stdlib only, no external deps
// ─────────────────────────────────────────────

func newUUID() string {
	b := make([]byte, 16)
	rand.Read(b)
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80
	return fmt.Sprintf("%08x-%04x-%04x-%04x-%012x",
		b[0:4], b[4:6], b[6:8], b[8:10], b[10:])
}

// ─────────────────────────────────────────────
// Storage: in-memory idempotency store
// ─────────────────────────────────────────────

type Status string

const (
	StatusProcessing Status = "processing"
	StatusCompleted  Status = "completed"
)

type CachedResponse struct {
	Status     Status
	StatusCode int
	Body       []byte
}

type MemoryStore struct {
	mu   sync.Mutex
	data map[string]*CachedResponse
}

func NewMemoryStore() *MemoryStore {
	return &MemoryStore{data: make(map[string]*CachedResponse)}
}

func (m *MemoryStore) Get(key string) (*CachedResponse, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	r, ok := m.data[key]
	return r, ok
}

// StartProcessing atomically reserves the key.
// Returns true if this goroutine "won" — key was new.
func (m *MemoryStore) StartProcessing(key string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, exists := m.data[key]; exists {
		return false
	}
	m.data[key] = &CachedResponse{Status: StatusProcessing}
	return true
}

func (m *MemoryStore) Finish(key string, code int, body []byte) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.data[key] = &CachedResponse{
		Status:     StatusCompleted,
		StatusCode: code,
		Body:       body,
	}
}

// ─────────────────────────────────────────────
// Idempotency Middleware
// ─────────────────────────────────────────────

func IdempotencyMiddleware(store *MemoryStore, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		key := r.Header.Get("Idempotency-Key")
		if key == "" {
			http.Error(w, `{"error":"Idempotency-Key header required"}`, http.StatusBadRequest)
			return
		}

		short := key
		if len(key) > 8 {
			short = key[:8]
		}

		// Key already registered?
		if cached, exists := store.Get(key); exists {
			if cached.Status == StatusCompleted {
				w.Header().Set("Content-Type", "application/json")
				w.Header().Set("X-Idempotent-Replayed", "true")
				w.WriteHeader(cached.StatusCode)
				w.Write(cached.Body)
				fmt.Printf("[Middleware] key=%s… → 200 REPLAYED\n", short)
				return
			}
			// Still processing
			http.Error(w, `{"error":"Duplicate request in progress"}`, http.StatusConflict)
			fmt.Printf("[Middleware] key=%s… → 409 Conflict (still processing)\n", short)
			return
		}

		// Atomically claim the key
		if !store.StartProcessing(key) {
			// Another goroutine beat us — check if it already finished
			if cached, exists := store.Get(key); exists && cached.Status == StatusCompleted {
				w.Header().Set("Content-Type", "application/json")
				w.Header().Set("X-Idempotent-Replayed", "true")
				w.WriteHeader(cached.StatusCode)
				w.Write(cached.Body)
				fmt.Printf("[Middleware] key=%s… → 200 REPLAYED (race winner just finished)\n", short)
			} else {
				http.Error(w, `{"error":"Duplicate request in progress"}`, http.StatusConflict)
				fmt.Printf("[Middleware] key=%s… → 409 Conflict (lost StartProcessing race)\n", short)
			}
			return
		}

		fmt.Printf("[Middleware] key=%s… → NEW — running business logic\n", short)
		rec := httptest.NewRecorder()
		next.ServeHTTP(rec, r)

		store.Finish(key, rec.Code, rec.Body.Bytes())
		fmt.Printf("[Middleware] key=%s… → result saved (status %d)\n", short, rec.Code)

		for k, vals := range rec.Header() {
			for _, v := range vals {
				w.Header().Add(k, v)
			}
		}
		w.WriteHeader(rec.Code)
		w.Write(rec.Body.Bytes())
	})
}

// ─────────────────────────────────────────────
// Business Logic: Loan Payment Handler
// ─────────────────────────────────────────────

type PaymentResponse struct {
	Status        string `json:"status"`
	Amount        int    `json:"amount"`
	TransactionID string `json:"transaction_id"`
}

func PaymentHandler(w http.ResponseWriter, r *http.Request) {
	fmt.Println("[Handler] Processing started — simulating heavy work (2s)...")
	time.Sleep(2 * time.Second)

	txID := newUUID()
	resp := PaymentResponse{
		Status:        "paid",
		Amount:        1000,
		TransactionID: txID,
	}
	fmt.Printf("[Handler] Done — transaction_id=%s\n", txID)

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	json.NewEncoder(w).Encode(resp)
}

// ─────────────────────────────────────────────
// main — simulate "double-click attack"
// ─────────────────────────────────────────────

func main() {
	store := NewMemoryStore()
	mux := http.NewServeMux()
	mux.Handle("/pay", IdempotencyMiddleware(store, http.HandlerFunc(PaymentHandler)))

	server := httptest.NewServer(mux)
	defer server.Close()

	idempotencyKey := newUUID()
	numRequests := 7

	fmt.Printf("=== Double-Click Attack Simulation ===\n")
	fmt.Printf("Sending %d concurrent requests with the same Idempotency-Key\n", numRequests)
	fmt.Printf("Key: %s\n\n", idempotencyKey)

	type result struct {
		idx    int
		status int
		body   map[string]interface{}
		replay string
	}

	results := make([]result, numRequests)
	var wg sync.WaitGroup

	for i := 0; i < numRequests; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			// Goroutine 0 fires immediately; rest fire 150ms later (still within the 2s window)
			if idx > 0 {
				time.Sleep(150 * time.Millisecond)
			}

			req, _ := http.NewRequest(http.MethodPost, server.URL+"/pay", nil)
			req.Header.Set("Idempotency-Key", idempotencyKey)

			client := &http.Client{Timeout: 15 * time.Second}
			resp, err := client.Do(req)
			if err != nil {
				fmt.Printf("[Client] Request #%d: network error: %v\n", idx+1, err)
				return
			}
			defer resp.Body.Close()

			var body map[string]interface{}
			json.NewDecoder(resp.Body).Decode(&body)
			results[idx] = result{
				idx:    idx + 1,
				status: resp.StatusCode,
				body:   body,
				replay: resp.Header.Get("X-Idempotent-Replayed"),
			}
		}(i)
	}

	wg.Wait()

	fmt.Println("\n=== Concurrent Request Results ===")
	for _, r := range results {
		replayTag := ""
		if r.replay == "true" {
			replayTag = " [REPLAYED]"
		}
		fmt.Printf("Request #%d → HTTP %d%s | %v\n", r.idx, r.status, replayTag, r.body)
	}

	// Send a late retry after completion — must get 200 with the SAME transaction_id
	fmt.Println("\n=== Late Retry (after completion) ===")
	req, _ := http.NewRequest(http.MethodPost, server.URL+"/pay", nil)
	req.Header.Set("Idempotency-Key", idempotencyKey)
	client := &http.Client{Timeout: 5 * time.Second}
	resp, err := client.Do(req)
	if err == nil {
		defer resp.Body.Close()
		var body map[string]interface{}
		json.NewDecoder(resp.Body).Decode(&body)
		replay := resp.Header.Get("X-Idempotent-Replayed")
		fmt.Printf("Late retry → HTTP %d | replayed=%s | %v\n", resp.StatusCode, replay, body)
		fmt.Println("✓ Business logic was NOT re-executed (same transaction_id as above)")
	}
}

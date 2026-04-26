package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"net/url"
	"time"
)

type RetryConfig struct {
	MaxRetries int
	BaseDelay  time.Duration
	MaxDelay   time.Duration
}

func IsRetryable(resp *http.Response, err error) bool {
	if err != nil {
		var urlErr *url.Error
		if errors.As(err, &urlErr) && urlErr.Timeout() {
			return true
		}
		return true
	}

	switch resp.StatusCode {
	case http.StatusTooManyRequests, // 429
		http.StatusInternalServerError, // 500
		http.StatusBadGateway,          // 502
		http.StatusServiceUnavailable,  // 503
		http.StatusGatewayTimeout:      // 504
		return true
	}
	return false
}

func CalculateBackoff(attempt int, cfg RetryConfig) time.Duration {
	exp := cfg.BaseDelay * time.Duration(math.Pow(2, float64(attempt)))
	if exp > cfg.MaxDelay {
		exp = cfg.MaxDelay
	}

	jitter := time.Duration(rand.Int63n(int64(exp) + 1))
	return jitter
}

type PaymentClient struct {
	httpClient *http.Client
	cfg        RetryConfig
}

func NewPaymentClient(cfg RetryConfig) *PaymentClient {
	return &PaymentClient{
		httpClient: &http.Client{Timeout: 5 * time.Second},
		cfg:        cfg,
	}
}

// ExecutePayment performs an HTTP POST to the given URL and retries on transient failures.
// Respects context cancellation/timeout — exits immediately when ctx is done.
func (c *PaymentClient) ExecutePayment(ctx context.Context, targetURL string) (*http.Response, error) {
	var (
		resp *http.Response
		err  error
	)

	for attempt := 0; attempt < c.cfg.MaxRetries; attempt++ {
		// Check context before every attempt
		if ctx.Err() != nil {
			return nil, fmt.Errorf("context cancelled before attempt %d: %w", attempt+1, ctx.Err())
		}

		req, reqErr := http.NewRequestWithContext(ctx, http.MethodPost, targetURL, nil)
		if reqErr != nil {
			return nil, fmt.Errorf("failed to create request: %w", reqErr)
		}

		resp, err = c.httpClient.Do(req)

		// Success
		if err == nil && !IsRetryable(resp, nil) {
			fmt.Printf("Attempt %d: Success! Status: %d\n", attempt+1, resp.StatusCode)
			return resp, nil
		}

		// Last attempt — don't sleep, just return
		if attempt == c.cfg.MaxRetries-1 {
			if err != nil {
				fmt.Printf("Attempt %d: Failed with error: %v. No more retries.\n", attempt+1, err)
			} else {
				fmt.Printf("Attempt %d: Failed with status %d. No more retries.\n", attempt+1, resp.StatusCode)
			}
			break
		}

		// Log the failure and calculate wait time
		backoff := CalculateBackoff(attempt, c.cfg)
		if err != nil {
			fmt.Printf("Attempt %d failed with error: %v, waiting %v...\n", attempt+1, err, backoff.Round(time.Millisecond))
		} else {
			fmt.Printf("Attempt %d failed with status %d, waiting %v...\n", attempt+1, resp.StatusCode, backoff.Round(time.Millisecond))
			// Drain body to allow connection reuse
			io.Copy(io.Discard, resp.Body)
			resp.Body.Close()
		}

		// Wait for backoff duration or context cancellation — whichever comes first
		select {
		case <-time.After(backoff):
			// continue to next attempt
		case <-ctx.Done():
			return nil, fmt.Errorf("context cancelled while waiting to retry: %w", ctx.Err())
		}
	}

	if err != nil {
		return nil, fmt.Errorf("all %d attempts exhausted, last error: %w", c.cfg.MaxRetries, err)
	}
	return resp, nil
}

// ─────────────────────────────────────────────
// 4. main — simulate production situation
// ─────────────────────────────────────────────

func main() {
	rand.New(rand.NewSource(time.Now().UnixNano()))

	// Track how many requests the test server has received
	callCount := 0

	// Unstable test server: first 3 requests → 503, 4th → 200 OK
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		callCount++
		fmt.Printf("[Server] Received request #%d\n", callCount)
		if callCount <= 3 {
			w.WriteHeader(http.StatusServiceUnavailable)
			w.Write([]byte(`{"error":"service unavailable"}`))
			return
		}
		w.WriteHeader(http.StatusOK)
		w.Write([]byte(`{"status":"success"}`))
	}))
	defer server.Close()

	cfg := RetryConfig{
		MaxRetries: 5,
		BaseDelay:  500 * time.Millisecond,
		MaxDelay:   5 * time.Second,
	}

	client := NewPaymentClient(cfg)

	// Global timeout of 10 seconds for the entire operation
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	fmt.Println("=== Starting Payment Execution ===")
	resp, err := client.ExecutePayment(ctx, server.URL+"/pay")
	if err != nil {
		fmt.Printf("Payment failed: %v\n", err)
		return
	}
	defer resp.Body.Close()

	body, _ := io.ReadAll(resp.Body)
	fmt.Printf("Payment result: status=%d body=%s\n", resp.StatusCode, string(body))
}

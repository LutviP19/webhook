package main

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"
	"time"
)

// --- 1. Test Klasifikasi Status HTTP (Selaras dengan tabel simulasi /webhook-test) ---

func classifyHTTPOutcomeTest(status int) (deliveryStatus string, errCode string, retryable bool) {
	switch {
	case status >= 200 && status < 300:
		return "delivered", "none", false
	case status == http.StatusTooManyRequests || status >= 500:
		return "retrying", "HTTP_" + strconv.Itoa(status), true
	default:
		return "failed_dlq", "HTTP_" + strconv.Itoa(status), false
	}
}

func TestClassifyHTTPOutcome(t *testing.T) {
	tests := []struct {
		name       string
		httpStatus int
		wantStatus string
		wantCode   string
		wantRetry  bool
	}{
		{"happy path 200", 200, "delivered", "none", false},
		{"happy path 204", 204, "delivered", "none", false},
		{"retryable 429", 429, "retrying", "HTTP_429", true},
		{"retryable 500", 500, "retrying", "HTTP_500", true},
		{"retryable 502", 502, "retrying", "HTTP_502", true},
		{"retryable 503", 503, "retrying", "HTTP_503", true},
		{"non-retryable 400", 400, "failed_dlq", "HTTP_400", false},
		{"non-retryable 404", 404, "failed_dlq", "HTTP_404", false},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			gotStatus, gotCode, gotRetry := classifyHTTPOutcomeTest(tc.httpStatus)
			if gotStatus != tc.wantStatus || gotCode != tc.wantCode || gotRetry != tc.wantRetry {
				t.Fatalf("classifyHTTPOutcomeTest(%d) = (%q, %q, %v), want (%q, %q, %v)",
					tc.httpStatus, gotStatus, gotCode, gotRetry,
					tc.wantStatus, tc.wantCode, tc.wantRetry)
			}
		})
	}
}

// --- 2. Test Parsing Return Lua Circuit Breaker (`[]any{state, failures}`) ---

func parseCircuitBreakerResult(res any) (string, int64, error) {
	items, ok := res.([]any)
	if !ok || len(items) < 2 {
		return "", 0, io.ErrUnexpectedEOF
	}

	state, _ := items[0].(string)
	var failures int64
	switch v := items[1].(type) {
	case int64:
		failures = v
	case string:
		n, err := strconv.ParseInt(v, 10, 64)
		if err != nil {
			return "", 0, err
		}
		failures = n
	default:
		return "", 0, io.ErrUnexpectedEOF
	}
	return state, failures, nil
}

func TestParseCircuitBreakerResult(t *testing.T) {
	tests := []struct {
		name         string
		raw          any
		wantState    string
		wantFailures int64
		wantErr      bool
	}{
		{"closed int64", []any{"closed", int64(0)}, "closed", 0, false},
		{"open int64 at threshold", []any{"open", int64(5)}, "open", 5, false},
		{"open string count", []any{"open", "5"}, "open", 5, false},
		{"invalid string count", []any{"open", "abc"}, "", 0, true},
		{"short slice", []any{"closed"}, "", 0, true},
		{"wrong root type", "open", "", 0, true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			state, failures, err := parseCircuitBreakerResult(tc.raw)
			if (err != nil) != tc.wantErr {
				t.Fatalf("err = %v, wantErr = %v", err, tc.wantErr)
			}
			if !tc.wantErr && (state != tc.wantState || failures != tc.wantFailures) {
				t.Fatalf("got (%q, %d), want (%q, %d)", state, failures, tc.wantState, tc.wantFailures)
			}
		})
	}
}

// --- 3. Test HTTP Dispatch ke Mock Receiver (Header, Body, Signature, Timeout) ---

func signPayload(secret string, body []byte) string {
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write(body)
	return hex.EncodeToString(mac.Sum(nil))
}

func TestWebhookDispatchHTTP(t *testing.T) {
	const (
		deliveryID = "01950000-0000-7000-8000-00000000d001"
		secret     = "whsec_test_123"
	)

	payload := map[string]any{"event": "order.paid", "amount": 150000}
	bodyBytes, err := json.Marshal(payload)
	if err != nil {
		t.Fatalf("marshal payload: %v", err)
	}
	expectedSig := signPayload(secret, bodyBytes)

	t.Run("ok 200 with headers and valid signature", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path != "/webhook-test" {
				t.Errorf("unexpected path: %s", r.URL.Path)
			}
			if got := r.Header.Get("X-Webhook-Delivery-Id"); got != deliveryID {
				t.Errorf("delivery id = %q, want %q", got, deliveryID)
			}
			if got := r.Header.Get("Content-Type"); got != "application/json" {
				t.Errorf("content-type = %q, want application/json", got)
			}
			gotBody, _ := io.ReadAll(r.Body)
			if string(gotBody) != string(bodyBytes) {
				t.Errorf("body mismatch: got %s, want %s", gotBody, bodyBytes)
			}
			if gotSig := r.Header.Get("X-Webhook-Signature"); gotSig != expectedSig {
				t.Errorf("signature mismatch: got %q, want %q", gotSig, expectedSig)
			}
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"received":true}`))
		}))
		defer srv.Close()

		req, err := http.NewRequestWithContext(context.Background(), http.MethodPost, srv.URL+"/webhook-test", io.NopCloser(jsonReader(bodyBytes)))
		if err != nil {
			t.Fatalf("new request: %v", err)
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("X-Webhook-Delivery-Id", deliveryID)
		req.Header.Set("X-Webhook-Signature", expectedSig)

		resp, err := srv.Client().Do(req)
		if err != nil {
			t.Fatalf("do request: %v", err)
		}
		defer resp.Body.Close()

		if resp.StatusCode != http.StatusOK {
			t.Fatalf("status = %d, want 200", resp.StatusCode)
		}
	})

	t.Run("timeout triggers context deadline exceeded", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			time.Sleep(150 * time.Millisecond)
			w.WriteHeader(http.StatusOK)
		}))
		defer srv.Close()

		ctx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
		defer cancel()

		req, _ := http.NewRequestWithContext(ctx, http.MethodPost, srv.URL+"/webhook-test", nil)
		_, err := srv.Client().Do(req)
		if err == nil {
			t.Fatal("expected timeout error, got nil")
		}
		if ctx.Err() != context.DeadlineExceeded {
			t.Fatalf("ctx.Err() = %v, want context.DeadlineExceeded", ctx.Err())
		}
	})
}

// helper kecil untuk membuat io.Reader dari []byte tanpa impor tambahan
type bytesReader struct {
	b []byte
	i int
}

func jsonReader(b []byte) *bytesReader { return &bytesReader{b: b} }

func (r *bytesReader) Read(p []byte) (int, error) {
	if r.i >= len(r.b) {
		return 0, io.EOF
	}
	n := copy(p, r.b[r.i:])
	r.i += n
	return n, nil
}

package main

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"net"
	"net/http"
	"strings"
	"time"
)

type DeliveryStatus string

const (
	StatusQueued     DeliveryStatus = "queued"
	StatusPending    DeliveryStatus = "pending"
	StatusProcessing DeliveryStatus = "processing"
	StatusRetrying   DeliveryStatus = "retrying"
	StatusDelivered  DeliveryStatus = "delivered"
	StatusFailedDLQ  DeliveryStatus = "failed_dlq"
	StatusCancelled  DeliveryStatus = "cancelled"
)

type DeliveryResult struct {
	DeliveryID     string
	EndpointID     string
	Status         DeliveryStatus
	AttemptCount   int
	NextAttemptAt  time.Time
	HTTPStatus     *int
	ErrorCode      *string
	CircuitState   string
	CircuitFailure int64
}

func classifyNetworkError(err error) string {
	if err == nil {
		return ""
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return "TIMEOUT"
	}

	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		return "TIMEOUT"
	}

	var dnsErr *net.DNSError
	if errors.As(err, &dnsErr) {
		return "DNS_ERROR"
	}

	msg := strings.ToLower(err.Error())
	switch {
	case strings.Contains(msg, "connection refused"):
		return "CONN_REFUSED"
	case strings.Contains(msg, "tls") || strings.Contains(msg, "x509") || strings.Contains(msg, "certificate"):
		return "TLS_ERROR"
	case strings.Contains(msg, "eof") || strings.Contains(msg, "reset by peer"):
		return "CONN_RESET"
	default:
		return "NETWORK_ERROR"
	}
}

func shouldTripCircuitBreaker(httpStatus *int, errCode string) bool {
	if errCode != "" {
		// Timeouts/network errors contribute to circuit breakers
		return true
	}
	if httpStatus == nil {
		return false
	}
	// 5xx is always considered a failed endpoint; 429 optional as per policy
	return *httpStatus >= 500 || *httpStatus == http.StatusTooManyRequests
}

func isRetryable(httpStatus *int, errCode string) bool {
	if errCode != "" {
		return true
	}
	if httpStatus == nil {
		return false
	}
	if *httpStatus >= 200 && *httpStatus < 300 {
		return false
	}
	if *httpStatus == http.StatusTooManyRequests || *httpStatus == http.StatusRequestTimeout {
		return true
	}
	return *httpStatus >= 500
}

func computeBackoffWithJitter(attempt int, baseDelay, maxDelay time.Duration) time.Duration {
	if attempt < 1 {
		attempt = 1
	}
	if baseDelay <= 0 {
		baseDelay = 2 * time.Second
	}
	if maxDelay <= baseDelay {
		maxDelay = 15 * time.Minute
	}

	// Exponential backoff: base * 2^(attempt-1), capped at maxDelay
	shift := min(attempt-1, 20)
	delay := baseDelay * time.Duration(1<<shift)
	if delay > maxDelay {
		delay = maxDelay
	}

	// Full jitter: [0.5 * delay, delay]
	half := delay / 2
	jitter := time.Duration(cryptoRandUint64() % uint64(max(int64(half), 1)))
	return half + jitter
}

func cryptoRandUint64() uint64 {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		return uint64(time.Now().UnixNano())
	}
	return binary.LittleEndian.Uint64(b[:])
}

func ptrString(s string) *string {
	if s == "" {
		return nil
	}
	return &s
}

func ptrInt(v int) *int {
	return &v
}

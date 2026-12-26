package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"log"
	"net"
	"net/http"
	"time"

	"github.com/redis/go-redis/v9"
)

type DeliveryJob struct {
	DeliveryID       string
	EndpointID       string
	TargetURL        string
	PayloadJSON      []byte
	Timeout          time.Duration
	AttemptCount     int // attempt saat ini (sebelum/saat eksekusi, misal 1..maxRetries)
	MaxRetries       int
	RateLimitRPS     int
	FailureThreshold int
	Cooldown         time.Duration
}

func newToken() string {
	b := make([]byte, 16)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

func newHTTPClient() *http.Client {
	transport := &http.Transport{
		Proxy: http.ProxyFromEnvironment,
		DialContext: (&net.Dialer{
			Timeout:   3 * time.Second,
			KeepAlive: 30 * time.Second,
		}).DialContext,
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          256,
		MaxIdleConnsPerHost:   32,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   3 * time.Second,
		ExpectContinueTimeout: 1 * time.Second,
	}
	return &http.Client{Transport: transport}
}

func dispatchWebhook(
	ctx context.Context,
	client *http.Client,
	guard *Guard,
	job DeliveryJob,
) (DeliveryResult, error) {
	now := time.Now()
	nextAttempt := job.AttemptCount + 1

	result := DeliveryResult{
		DeliveryID:    job.DeliveryID,
		EndpointID:    job.EndpointID,
		AttemptCount:  nextAttempt,
		NextAttemptAt: now,
	}

	token := newToken()
	locked, err := guard.AcquireDeliveryLock(ctx, job.DeliveryID, token, 30*time.Second)
	if err != nil {
		code := "REDIS_LOCK_ERROR"
		result.Status = StatusRetrying
		result.ErrorCode = &code
		result.NextAttemptAt = now.Add(computeBackoffWithJitter(nextAttempt, 2*time.Second, 2*time.Minute))
		return result, fmt.Errorf("lock error: %w", err)
	}
	if !locked {
		result.Status = StatusQueued
		code := "LOCK_CONTENTION"
		result.ErrorCode = &code
		result.NextAttemptAt = now.Add(3 * time.Second)
		return result, nil
	}
	defer func() {
		if relErr := guard.ReleaseDeliveryLock(context.Background(), job.DeliveryID, token); relErr != nil {
			log.Printf("[warn] gagal release lock %s: %v", job.DeliveryID, relErr)
		}
	}()

	decision, err := guard.AllowDispatch(ctx, job.EndpointID, job.RateLimitRPS)
	if err != nil {
		code := "REDIS_GUARD_ERROR"
		result.Status = StatusRetrying
		result.ErrorCode = &code
		result.NextAttemptAt = now.Add(computeBackoffWithJitter(nextAttempt, 2*time.Second, 2*time.Minute))
		return result, fmt.Errorf("guard check error: %w", err)
	}

	if !decision.Allowed {
		result.Status = StatusRetrying
		result.CircuitState = decision.Reason
		retryDelay := time.Duration(decision.Value) * time.Millisecond
		if retryDelay < time.Second {
			retryDelay = time.Second
		}
		// Jangan hitung penundaan rate-limit/CB sebagai kegagalan attempt pengiriman
		result.AttemptCount = job.AttemptCount
		result.NextAttemptAt = now.Add(retryDelay)
		code := "RATE_LIMITED"
		if decision.Reason == "circuit_open" {
			code = "CIRCUIT_OPEN"
		}
		result.ErrorCode = &code
		return result, nil
	}

	timeout := job.Timeout
	if timeout <= 0 {
		timeout = 10 * time.Second
	}
	reqCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, job.TargetURL, bytes.NewReader(job.PayloadJSON))
	if err != nil {
		code := "INVALID_REQUEST"
		result.Status = StatusFailedDLQ
		result.ErrorCode = &code
		return result, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Webhook-Delivery-Id", job.DeliveryID)

	resp, err := client.Do(req)
	var errCode string
	var success bool

	if err != nil {
		errCode = classifyNetworkError(err)
		result.ErrorCode = &errCode
	} else {
		_ = resp.Body.Close()
		statusCode := resp.StatusCode
		result.HTTPStatus = ptrInt(statusCode)

		if statusCode >= 200 && statusCode < 300 {
			success = true
		} else {
			errCode = fmt.Sprintf("HTTP_%d", statusCode)
			result.ErrorCode = &errCode
		}
	}

	if shouldTripCircuitBreaker(result.HTTPStatus, errCode) || success {
		cbStatus, failures, cbErr := guard.RecordOutcome(
			ctx,
			job.EndpointID,
			success,
			job.FailureThreshold,
			job.Cooldown,
		)
		if cbErr != nil {
			log.Printf("[warn] gagal record outcome endpoint=%s: %v", job.EndpointID, cbErr)
		} else {
			result.CircuitState = cbStatus
			result.CircuitFailure = failures
		}
	}

	if success {
		result.Status = StatusDelivered
		result.ErrorCode = nil
		result.NextAttemptAt = now
		return result, nil
	}

	if isRetryable(result.HTTPStatus, errCode) && nextAttempt <= job.MaxRetries {
		result.Status = StatusRetrying
		result.NextAttemptAt = now.Add(computeBackoffWithJitter(nextAttempt, 3*time.Second, 15*time.Minute))
	} else {
		result.Status = StatusFailedDLQ
		result.NextAttemptAt = now
	}

	if err != nil {
		return result, err
	}
	return result, fmt.Errorf("delivery failed with status %d", *result.HTTPStatus)
}

func main() {
	rdb := redis.NewClient(&redis.Options{
		Addr: "127.0.0.1:6379",
		DB:   1,
	})
	defer rdb.Close()

	guard := NewGuard(rdb, "prod")
	httpClient := newHTTPClient()

	ctx := context.Background()
	job := DeliveryJob{
		DeliveryID:       "dlv_019b5a00-0000-7000-8000-000000000001",
		EndpointID:       "endpoint_456",
		TargetURL:        "http://127.0.0.1:18080/webhook-test", // gunakan endpoint lokal saat smoke test
		PayloadJSON:      []byte(`{"event":"order.paid","amount":150000}`),
		Timeout:          5 * time.Second,
		AttemptCount:     0,
		MaxRetries:       8,
		RateLimitRPS:     50,
		FailureThreshold: 5,
		Cooldown:         30 * time.Second,
	}

	res, err := dispatchWebhook(ctx, httpClient, guard, job)
	httpCode := 0
	if res.HTTPStatus != nil {
		httpCode = *res.HTTPStatus
	}
	errCode := ""
	if res.ErrorCode != nil {
		errCode = *res.ErrorCode
	}

	log.Printf(
		"[result] delivery=%s status=%s attempt=%d http=%d err_code=%s next_attempt=%s cb=%s(%d) err=%v",
		res.DeliveryID,
		res.Status,
		res.AttemptCount,
		httpCode,
		errCode,
		res.NextAttemptAt.Format(time.RFC3339),
		res.CircuitState,
		res.CircuitFailure,
		err,
	)
}

package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"strconv"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/redis/go-redis/v9"
)

type DeliveryJob struct {
	DeliveryID       string
	EventID          string
	TenantID         string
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
	audit *AuditLogger,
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
		code := "LOCK_CONTENTION"
		result.Status = StatusQueued
		result.AttemptCount = job.AttemptCount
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
		retryDelay := time.Duration(decision.Value) * time.Millisecond
		if retryDelay < time.Second {
			retryDelay = time.Second
		}

		code := "RATE_LIMITED"
		if decision.Reason == "circuit_open" {
			code = "CIRCUIT_OPEN"
		}

		result.Status = StatusRetrying
		result.AttemptCount = job.AttemptCount // jangan hanguskan kuota retry saat diblokir guard
		result.CircuitState = decision.Reason
		result.ErrorCode = &code
		result.NextAttemptAt = now.Add(retryDelay)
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
		result.NextAttemptAt = now
		return result, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Webhook-Delivery-Id", job.DeliveryID)

	recordOutcomeAndAudit := func(success bool, errCode string, durationMs int64, action string) {
		prevCBState := result.CircuitState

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

		if audit == nil {
			log.Println("[audit] disabled (nil)")
			return
		}

		audit.Enqueue(AuditEntry{
			TenantID:   job.TenantID,
			EventID:    job.EventID,
			DeliveryID: job.DeliveryID,
			EndpointID: job.EndpointID,
			Action:     action,
			HTTPStatus: result.HTTPStatus,
			ErrorCode:  result.ErrorCode,
			DurationMs: durationMs,
			Metadata: map[string]any{
				"attempt":         result.AttemptCount,
				"circuit_state":   result.CircuitState,
				"circuit_failure": result.CircuitFailure,
				"source":          "go-dispatcher",
			},
			OccurredAt: time.Now().UTC(),
		})

		if result.CircuitState == "open" && prevCBState != "open" {
			audit.Enqueue(AuditEntry{
				TenantID:   job.TenantID,
				EventID:    job.EventID,
				DeliveryID: job.DeliveryID,
				EndpointID: job.EndpointID,
				Action:     "circuit.opened",
				HTTPStatus: result.HTTPStatus,
				ErrorCode:  result.ErrorCode,
				DurationMs: durationMs,
				Metadata: map[string]any{
					"failures":    result.CircuitFailure,
					"cooldown_ms": job.Cooldown.Milliseconds(),
					"source":      "go-dispatcher",
				},
				OccurredAt: time.Now().UTC(),
			})
		}
	}

	httpStart := time.Now()
	resp, err := client.Do(req)
	durationMs := time.Since(httpStart).Milliseconds()

	if err != nil {
		errCode := classifyNetworkError(err)
		result.ErrorCode = &errCode

		action := "delivery.failed_dlq"
		if isRetryable(nil, errCode) && nextAttempt <= job.MaxRetries {
			result.Status = StatusRetrying
			result.NextAttemptAt = now.Add(computeBackoffWithJitter(nextAttempt, 3*time.Second, 15*time.Minute))
			action = "delivery.retrying"
		} else {
			result.Status = StatusFailedDLQ
			result.NextAttemptAt = now
		}

		recordOutcomeAndAudit(false, errCode, durationMs, action)
		return result, err
	}

	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 1<<20))

	statusCode := resp.StatusCode
	result.HTTPStatus = ptrInt(statusCode)

	if statusCode >= 200 && statusCode < 300 {
		result.Status = StatusDelivered
		result.ErrorCode = nil
		result.NextAttemptAt = now
		recordOutcomeAndAudit(true, "", durationMs, "delivery.delivered")
		return result, nil
	}

	errCode := fmt.Sprintf("HTTP_%d", statusCode)
	result.ErrorCode = &errCode

	action := "delivery.failed_dlq"
	if isRetryable(result.HTTPStatus, errCode) && nextAttempt <= job.MaxRetries {
		result.Status = StatusRetrying
		result.NextAttemptAt = now.Add(computeBackoffWithJitter(nextAttempt, 3*time.Second, 15*time.Minute))
		action = "delivery.retrying"
	} else {
		result.Status = StatusFailedDLQ
		result.NextAttemptAt = now
	}

	recordOutcomeAndAudit(false, errCode, durationMs, action)
	return result, fmt.Errorf("delivery failed with status %d", statusCode)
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
		DeliveryID:       "01950000-0000-7000-8000-00000000d001",
		EventID:          "01950000-0000-7000-8000-00000000e001",
		TenantID:         "01950000-0000-7000-8000-000000000123",
		EndpointID:       "01950000-0000-7000-8000-000000000f01",
		TargetURL:        "http://127.0.0.1:18080/webhook-test", // gunakan endpoint lokal saat smoke test
		PayloadJSON:      []byte(`{"event":"order.paid","amount":150000}`),
		Timeout:          5 * time.Second,
		AttemptCount:     0,
		MaxRetries:       8,
		RateLimitRPS:     50,
		FailureThreshold: 5,
		Cooldown:         30 * time.Second,
	}

	var audit *AuditLogger
	if dsn := os.Getenv("DATABASE_URL"); dsn != "" {
		db, err := sql.Open("pgx", dsn)
		if err != nil {
			log.Fatalf("failed to open postgres connection: %v", err)
		}
		defer db.Close()

		audit = NewAuditLogger(db, 4096, 100, 250*time.Millisecond)
		defer audit.Close(5 * time.Second)
	}

	res, err := dispatchWebhook(ctx, httpClient, guard, audit, job)
	httpCode := "none"
	if res.HTTPStatus != nil {
		httpCode = strconv.Itoa(*res.HTTPStatus)
	}

	errCode := "none"
	if res.ErrorCode != nil && *res.ErrorCode != "" {
		errCode = *res.ErrorCode
	}

	cbState := res.CircuitState
	if cbState == "" {
		cbState = "unknown"
	}

	nextAttempt := "none"
	if !res.NextAttemptAt.IsZero() {
		nextAttempt = res.NextAttemptAt.Format(time.RFC3339)
	}

	log.Printf(
		"[result] delivery=%s status=%s attempt=%d http=%s err_code=%s next_attempt=%s cb=%s(%d) err=%v",
		res.DeliveryID,
		res.Status,
		res.AttemptCount,
		httpCode,
		errCode,
		nextAttempt,
		cbState,
		res.CircuitFailure,
		err,
	)
}

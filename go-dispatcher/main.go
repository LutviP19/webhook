package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"math"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/google/uuid"
	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/redis/go-redis/v9"
)

type jobFileDTO struct {
	DeliveryID       *string          `json:"delivery_id"`
	EventID          *string          `json:"event_id"`
	TenantID         *string          `json:"tenant_id"`
	EndpointID       *string          `json:"endpoint_id"`
	TargetURL        *string          `json:"target_url"`
	PayloadJSON      *json.RawMessage `json:"payload_json"`
	Timeout          *string          `json:"timeout"` // example: "5s"
	AttemptCount     *int             `json:"attempt_count"`
	MaxRetries       *int             `json:"max_retries"`
	RateLimitRPS     *int             `json:"rate_limit_rps"`
	FailureThreshold *int             `json:"failure_threshold"`
	Cooldown         *string          `json:"cooldown"` // example: "30s"
}

func newHTTPClientForJob(job DeliveryJob, allowHTTP bool) *http.Client {
	client := newHTTPClient()
	if job.Timeout > 0 {
		client.Timeout = job.Timeout
	}
	_ = allowHTTP // maintain in the signature for the transport/redirect policy if necessary
	return client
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

func serializeRequestHeaders(h http.Header) string {
	headers := make(map[string]string, len(h))
	for k, vals := range h {
		if strings.EqualFold(k, "Authorization") || strings.EqualFold(k, "X-Webhook-Signature") {
			headers[k] = "[redacted]"
			continue
		}
		headers[k] = strings.Join(vals, ", ")
	}
	raw, err := json.Marshal(headers)
	if err != nil {
		return "{}"
	}
	return string(raw)
}

func newUUIDv7() string {
	id, err := uuid.NewV7()
	if err != nil {
		return uuid.NewString()
	}
	return id.String()
}

func payloadToPtr(raw json.RawMessage) *string {
	if len(raw) == 0 {
		return nil
	}
	s := string(raw)
	return &s
}

type webhookAckResponse struct {
	Received   bool   `json:"received"`
	Mode       string `json:"mode"`
	Hit        int    `json:"hit"`
	DeliveryID string `json:"delivery_id"`
	EventID    string `json:"event_id"`
	Status     int    `json:"status"`
}

func parseWebhookHit(body []byte) (hit int, ok bool) {
	if len(bytes.TrimSpace(body)) == 0 {
		return 0, false
	}

	var respJSON webhookAckResponse
	if err := json.Unmarshal(body, &respJSON); err == nil {
		return respJSON.Hit, true
	}

	// Fallback jika beberapa endpoint mengirim tipe angka berbeda (mis. float64/int64)
	var raw map[string]any
	if err := json.Unmarshal(body, &raw); err != nil {
		return 0, false
	}
	if v, exists := raw["hit"]; exists {
		switch n := v.(type) {
		case float64:
			return int(n), true
		case int:
			return n, true
		case int64:
			return int(n), true
		}
	}
	return 0, false
}

func dispatchWebhook(
	ctx context.Context,
	client *http.Client,
	db *sql.DB,
	guard *Guard,
	audit *AuditLogger,
	job DeliveryJob,
) (DeliveryResult, error) {
	now := time.Now().UTC()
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
		result.Status = StatusPending
		result.AttemptCount = job.AttemptCount
		result.ErrorCode = &code
		result.NextAttemptAt = now.Add(3 * time.Second)
		return result, nil
	}
	defer func() {
		releaseCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		if relErr := guard.ReleaseDeliveryLock(releaseCtx, job.DeliveryID, token); relErr != nil {
			log.Printf("[warn] failed to release lock %s: %v", job.DeliveryID, relErr)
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
		result.AttemptCount = job.AttemptCount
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
	if job.EventID != "" {
		req.Header.Set("X-Webhook-Event-Id", job.EventID)
	}
	if job.TenantID != "" {
		req.Header.Set("X-Webhook-Tenant-Id", job.TenantID)
	}
	requestHeadersJSON := serializeRequestHeaders(req.Header)

	persistAttempt := func(
		AttemptCount int,
		outcome string,
		startedAt time.Time,
		finishedAt time.Time,
		durationMs int64,
		httpStatus *int,
		errCode string,
		errMsg string,
	) {
		if db == nil {
			return
		}

		var statusInt *int
		if httpStatus != nil {
			v := int(*httpStatus)
			statusInt = &v
		}

		var codePtr *string
		if errCode != "" {
			c := errCode
			codePtr = &c
		}

		var msgPtr *string
		if errMsg != "" {
			m := errMsg
			msgPtr = &m
		}

		latency := int32(durationMs)
		if durationMs > math.MaxInt32 {
			latency = math.MaxInt32
		}

		rec := DeliveryAttemptRecord{
			ID:                 newUUIDv7(),
			DeliveryID:         job.DeliveryID,
			AttemptNumber:      AttemptCount,
			RequestHeadersJSON: requestHeadersJSON,
			HTTPStatus:         statusInt,
			ErrorCode:          codePtr,
			ErrorMessage:       msgPtr,
			LatencyMs:          &latency,
			StartedAt:          startedAt,
			FinishedAt:         &finishedAt,
		}

		upd := DeliveryOutcomeUpdate{
			DeliveryID:          job.DeliveryID,
			Status:              result.Status,
			AttemptCount:        AttemptCount,
			NextAttemptAt:       &result.NextAttemptAt,
			LockedBy:            &job.TenantID,
			LockedUntil:         nil,
			LastHTTPStatus:      statusInt,
			LastErrorCode:       codePtr,
			LastErrorMessage:    msgPtr,
			ResponseBodyExcerpt: payloadToPtr(job.PayloadJSON),
			DeliveredAt:         nil,
		}

		if recErr := recordFailedDeliveryAttempt(ctx, db, outcome, rec, upd); recErr != nil {
			log.Printf("[warn] failed persist webhook_delivery_attempts delivery=%s attempt=%d: %v",
				job.DeliveryID, nextAttempt, recErr)
		}
	}

	recordOutcomeAndAudit := func(AttemptCount int, success bool, errCode string, durationMs int64, action string) {
		prevCBState := result.CircuitState
		statusStr := string(result.Status)

		if shouldTripCircuitBreaker(result.HTTPStatus, errCode) || success {
			cbStatus, failures, cbErr := guard.RecordOutcome(
				ctx,
				job.EndpointID,
				success,
				job.FailureThreshold,
				job.Cooldown,
			)
			if cbErr != nil {
				log.Printf("[warn] failed to record outcome endpoint=%s: %v", job.EndpointID, cbErr)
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
			Status:     &statusStr,
			HTTPStatus: result.HTTPStatus,
			ErrorCode:  result.ErrorCode,
			DurationMs: durationMs,
			Metadata: map[string]any{
				"attempt":         AttemptCount,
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
				Status:     &statusStr,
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

	httpStart := time.Now().UTC()
	resp, err := client.Do(req)
	httpEnd := time.Now().UTC()
	durationMs := httpEnd.Sub(httpStart).Milliseconds()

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

		persistAttempt(result.AttemptCount, "error", httpStart, httpEnd, durationMs, nil, errCode, err.Error())
		recordOutcomeAndAudit(result.AttemptCount, false, errCode, durationMs, action)
		return result, err
	}

	defer resp.Body.Close()
	bodyBytes, readErr := io.ReadAll(io.LimitReader(resp.Body, 1<<20))

	statusCode := resp.StatusCode
	result.HTTPStatus = ptrInt(statusCode)

	var hit int
	var hasHit bool
	if readErr == nil {
		hit, hasHit = parseWebhookHit(bodyBytes)
	}
	if hasHit {
		result.AttemptCount = hit
		log.Printf("[info] delivery=%s status=%d hit=%d", job.DeliveryID, statusCode, hit)
	}

	if statusCode >= 200 && statusCode < 300 {
		result.Status = StatusProcessing
		result.ErrorCode = nil
		result.NextAttemptAt = now
		persistAttempt(result.AttemptCount, "ok", httpStart, httpEnd, durationMs, result.HTTPStatus, "", "")
		recordOutcomeAndAudit(result.AttemptCount, true, "", durationMs, "delivery.delivered")
		return result, nil
	}

	errCode := fmt.Sprintf("HTTP_%d", statusCode)
	result.ErrorCode = &errCode
	errMsg := fmt.Sprintf("delivery failed with status %d", statusCode)

	action := "delivery.failed_dlq"
	if isRetryable(result.HTTPStatus, errCode) && nextAttempt <= job.MaxRetries {
		result.Status = StatusRetrying
		result.NextAttemptAt = now.Add(computeBackoffWithJitter(nextAttempt, 3*time.Second, 15*time.Minute))
		action = "delivery.retrying"
	} else {
		result.Status = StatusFailedDLQ
		result.NextAttemptAt = now
	}

	persistAttempt(result.AttemptCount, "error", httpStart, httpEnd, durationMs, result.HTTPStatus, errCode, errMsg)
	recordOutcomeAndAudit(result.AttemptCount, false, errCode, durationMs, action)
	return result, errors.New(errMsg)
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	job, allowHTTP, err := loadDeliveryJobFromArgs(os.Args[1:])
	if err != nil {
		log.Fatalf("job parameter validation failed:\n%v", err)
	}

	redisAddr := envOrDefault("REDIS_ADDR", "127.0.0.1:6379")
	redisDB := envIntOrDefault("REDIS_DB", 1)
	redisEnv := envOrDefault("GUARD_ENV", "prod")

	rdb := redis.NewClient(&redis.Options{
		Addr: redisAddr,
		DB:   redisDB,
	})
	defer func() {
		if closeErr := rdb.Close(); closeErr != nil {
			log.Printf("[warn] failed to close redis client: %v", closeErr)
		}
	}()

	guard := NewGuard(rdb, redisEnv)
	httpClient := newHTTPClientForJob(job, allowHTTP)

	var (
		db    *sql.DB
		audit *AuditLogger
	)
	if dsn := strings.TrimSpace(os.Getenv("DATABASE_URL")); dsn != "" {
		db, err = sql.Open("pgx", dsn)
		if err != nil {
			log.Fatalf("failed to open postgres connection: %v", err)
		}
		defer func() {
			if closeErr := db.Close(); closeErr != nil {
				log.Printf("[warn] failed to close postgres connection: %v", closeErr)
			}
		}()

		pingCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		pingErr := db.PingContext(pingCtx)
		cancel()
		if pingErr != nil {
			log.Fatalf("failed to ping postgres: %v", pingErr)
		}

		audit = NewAuditLogger(db, 4096, 100, 250*time.Millisecond)
		// Registered after db.Close() to be executed FIRST (LIFO) on exit.
		defer audit.Close(5 * time.Second)
	}

	res, err := dispatchWebhook(ctx, httpClient, db, guard, audit, job)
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
		"[result] delivery=%s status=%s attempt=%d http=%s err_code=%s next_attempt=%s cb=%s(%d) allow_http=%v err=%v",
		res.DeliveryID,
		res.Status,
		res.AttemptCount,
		httpCode,
		errCode,
		nextAttempt,
		cbState,
		res.CircuitFailure,
		allowHTTP,
		err,
	)
}

package main

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
)

type DeliveryJob struct {
	DeliveryID       string          `json:"delivery_id"`
	EventID          string          `json:"event_id"`
	TenantID         string          `json:"tenant_id"`
	EndpointID       string          `json:"endpoint_id"`
	TargetURL        string          `json:"target_url"`
	PayloadJSON      json.RawMessage `json:"payload_json"`
	Timeout          time.Duration   `json:"timeout"`
	AttemptCount     int             `json:"attempt_count"`
	MaxRetries       int             `json:"max_retries"`
	RateLimitRPS     int             `json:"rate_limit_rps"`
	FailureThreshold int             `json:"failure_threshold"`
	Cooldown         time.Duration   `json:"cooldown"`
}

func DefaultSmokeJob() DeliveryJob {
	return DeliveryJob{
		DeliveryID:       "01950000-0000-7000-8000-00000000d001",
		EventID:          "01950000-0000-7000-8000-00000000e001",
		TenantID:         "01950000-0000-7000-8000-000000000123",
		EndpointID:       "01950000-0000-7000-8000-000000000f01",
		TargetURL:        "http://127.0.0.1:18080/webhook-test",
		PayloadJSON:      json.RawMessage(`{"event":"order.paid","amount":150000}`),
		Timeout:          5 * time.Second,
		AttemptCount:     0,
		MaxRetries:       8,
		RateLimitRPS:     50,
		FailureThreshold: 5,
		Cooldown:         30 * time.Second,
	}
}

func loadDeliveryJobFromArgs(args []string) (DeliveryJob, bool, error) {
	fs := flag.NewFlagSet("go-dispatcher", flag.ContinueOnError)

	var (
		jobFile          = fs.String("job-file", os.Getenv("JOB_FILE"), "Path file JSON definisi DeliveryJob")
		allowHTTP        = fs.Bool("allow-http", envBool("JOB_ALLOW_HTTP", true), "Izinkan skema http:// (untuk smoke test lokal)")
		deliveryID       = fs.String("delivery-id", "", "UUID delivery")
		eventID          = fs.String("event-id", "", "UUID event")
		tenantID         = fs.String("tenant-id", "", "UUID tenant")
		endpointID       = fs.String("endpoint-id", "", "UUID endpoint")
		targetURL        = fs.String("target-url", "", "URL tujuan webhook")
		payloadRaw       = fs.String("payload-json", "", "JSON payload mentah")
		timeout          = fs.Duration("timeout", 0, "Timeout HTTP (contoh: 5s)")
		attemptCount     = fs.Int("attempt-count", -1, "Jumlah attempt saat ini")
		maxRetries       = fs.Int("max-retries", -1, "Maksimal retry")
		rateLimitRPS     = fs.Int("rate-limit-rps", 0, "Batas RPS")
		failureThreshold = fs.Int("failure-threshold", 0, "Ambang gagal circuit breaker")
		cooldown         = fs.Duration("cooldown", 0, "Durasi cooldown CB (contoh: 30s)")
	)

	if err := fs.Parse(args); err != nil {
		return DeliveryJob{}, false, err
	}

	job := DefaultSmokeJob()

	// 1. Apply JSON file if any
	if *jobFile != "" {
		raw, err := os.ReadFile(*jobFile)
		if err != nil {
			return DeliveryJob{}, false, fmt.Errorf("gagal baca job-file: %w", err)
		}
		var dto jobFileDTO
		if err := json.Unmarshal(raw, &dto); err != nil {
			return DeliveryJob{}, false, fmt.Errorf("job-file JSON tidak valid: %w", err)
		}
		if err := applyJobDTO(&job, dto); err != nil {
			return DeliveryJob{}, false, err
		}
	}

	// 2. Apply ENV overrides if set
	if err := applyJobEnv(&job); err != nil {
		return DeliveryJob{}, false, err
	}

	// 3. Apply CLI flags that are explicitly set
	visited := map[string]bool{}
	fs.Visit(func(f *flag.Flag) { visited[f.Name] = true })

	if visited["delivery-id"] {
		job.DeliveryID = *deliveryID
	}
	if visited["event-id"] {
		job.EventID = *eventID
	}
	if visited["tenant-id"] {
		job.TenantID = *tenantID
	}
	if visited["endpoint-id"] {
		job.EndpointID = *endpointID
	}
	if visited["target-url"] {
		job.TargetURL = *targetURL
	}
	if visited["payload-json"] {
		job.PayloadJSON = json.RawMessage(*payloadRaw)
	}
	if visited["timeout"] {
		job.Timeout = *timeout
	}
	if visited["attempt-count"] {
		job.AttemptCount = *attemptCount
	}
	if visited["max-retries"] {
		job.MaxRetries = *maxRetries
	}
	if visited["rate-limit-rps"] {
		job.RateLimitRPS = *rateLimitRPS
	}
	if visited["failure-threshold"] {
		job.FailureThreshold = *failureThreshold
	}
	if visited["cooldown"] {
		job.Cooldown = *cooldown
	}

	if err := job.Validate(*allowHTTP); err != nil {
		return DeliveryJob{}, false, err
	}

	return job, *allowHTTP, nil
}

func applyJobDTO(job *DeliveryJob, dto jobFileDTO) error {
	if dto.DeliveryID != nil {
		job.DeliveryID = *dto.DeliveryID
	}
	if dto.EventID != nil {
		job.EventID = *dto.EventID
	}
	if dto.TenantID != nil {
		job.TenantID = *dto.TenantID
	}
	if dto.EndpointID != nil {
		job.EndpointID = *dto.EndpointID
	}
	if dto.TargetURL != nil {
		job.TargetURL = *dto.TargetURL
	}
	if dto.PayloadJSON != nil {
		job.PayloadJSON = *dto.PayloadJSON
	}
	if dto.Timeout != nil {
		d, err := time.ParseDuration(*dto.Timeout)
		if err != nil {
			return fmt.Errorf("job-file timeout tidak valid: %w", err)
		}
		job.Timeout = d
	}
	if dto.AttemptCount != nil {
		job.AttemptCount = *dto.AttemptCount
	}
	if dto.MaxRetries != nil {
		job.MaxRetries = *dto.MaxRetries
	}
	if dto.RateLimitRPS != nil {
		job.RateLimitRPS = *dto.RateLimitRPS
	}
	if dto.FailureThreshold != nil {
		job.FailureThreshold = *dto.FailureThreshold
	}
	if dto.Cooldown != nil {
		d, err := time.ParseDuration(*dto.Cooldown)
		if err != nil {
			return fmt.Errorf("job-file cooldown tidak valid: %w", err)
		}
		job.Cooldown = d
	}
	return nil
}

func applyJobEnv(job *DeliveryJob) error {
	if v := os.Getenv("JOB_DELIVERY_ID"); v != "" {
		job.DeliveryID = v
	}
	if v := os.Getenv("JOB_EVENT_ID"); v != "" {
		job.EventID = v
	}
	if v := os.Getenv("JOB_TENANT_ID"); v != "" {
		job.TenantID = v
	}
	if v := os.Getenv("JOB_ENDPOINT_ID"); v != "" {
		job.EndpointID = v
	}
	if v := os.Getenv("JOB_TARGET_URL"); v != "" {
		job.TargetURL = v
	}
	if v := os.Getenv("JOB_PAYLOAD_JSON"); v != "" {
		job.PayloadJSON = json.RawMessage(v)
	}
	if v := os.Getenv("JOB_TIMEOUT"); v != "" {
		d, err := time.ParseDuration(v)
		if err != nil {
			return fmt.Errorf("JOB_TIMEOUT tidak valid: %w", err)
		}
		job.Timeout = d
	}
	if v := os.Getenv("JOB_COOLDOWN"); v != "" {
		d, err := time.ParseDuration(v)
		if err != nil {
			return fmt.Errorf("JOB_COOLDOWN tidak valid: %w", err)
		}
		job.Cooldown = d
	}

	parseIntEnv := func(key string, target *int) error {
		v := os.Getenv(key)
		if v == "" {
			return nil
		}
		n, err := strconv.Atoi(v)
		if err != nil {
			return fmt.Errorf("%s harus integer: %w", key, err)
		}
		*target = n
		return nil
	}

	if err := parseIntEnv("JOB_ATTEMPT_COUNT", &job.AttemptCount); err != nil {
		return err
	}
	if err := parseIntEnv("JOB_MAX_RETRIES", &job.MaxRetries); err != nil {
		return err
	}
	if err := parseIntEnv("JOB_RATE_LIMIT_RPS", &job.RateLimitRPS); err != nil {
		return err
	}
	if err := parseIntEnv("JOB_FAILURE_THRESHOLD", &job.FailureThreshold); err != nil {
		return err
	}
	return nil
}

func envBool(key string, fallback bool) bool {
	v := os.Getenv(key)
	if v == "" {
		return fallback
	}
	b, err := strconv.ParseBool(v)
	if err != nil {
		return fallback
	}
	return b
}

func envOrDefault(key, fallback string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return fallback
}

func envIntOrDefault(key string, fallback int) int {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		return fallback
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		return fallback
	}
	return n
}

func (j DeliveryJob) Validate(allowHTTP bool) error {
	var errs []error

	validateUUID := func(field, val string) {
		if strings.TrimSpace(val) == "" {
			errs = append(errs, fmt.Errorf("%s: wajib diisi", field))
			return
		}
		if _, err := uuid.Parse(val); err != nil {
			errs = append(errs, fmt.Errorf("%s: harus UUID valid (%w)", field, err))
		}
	}

	validateUUID("delivery_id", j.DeliveryID)
	validateUUID("event_id", j.EventID)
	validateUUID("tenant_id", j.TenantID)
	validateUUID("endpoint_id", j.EndpointID)

	if strings.TrimSpace(j.TargetURL) == "" {
		errs = append(errs, errors.New("target_url: wajib diisi"))
	} else {
		parsed, err := url.ParseRequestURI(j.TargetURL)
		if err != nil || parsed.Host == "" {
			errs = append(errs, errors.New("target_url: format URL tidak valid"))
		} else {
			scheme := strings.ToLower(parsed.Scheme)
			if scheme != "https" && !(allowHTTP && scheme == "http") {
				errs = append(errs, fmt.Errorf("target_url: scheme %q tidak diizinkan", parsed.Scheme))
			}
		}
	}

	trimmedPayload := strings.TrimSpace(string(j.PayloadJSON))
	if trimmedPayload == "" {
		errs = append(errs, errors.New("payload_json: wajib diisi"))
	} else if !json.Valid([]byte(trimmedPayload)) {
		errs = append(errs, errors.New("payload_json: bukan JSON valid"))
	}

	if j.Timeout < 100*time.Millisecond || j.Timeout > 5*time.Minute {
		errs = append(errs, fmt.Errorf("timeout: harus di antara 100ms dan 5m (dapat %s)", j.Timeout))
	}

	if j.AttemptCount < 0 {
		errs = append(errs, fmt.Errorf("attempt_count: tidak boleh negatif (dapat %d)", j.AttemptCount))
	}

	if j.MaxRetries < 0 || j.MaxRetries > 50 {
		errs = append(errs, fmt.Errorf("max_retries: harus di antara 0 dan 50 (dapat %d)", j.MaxRetries))
	}

	if j.AttemptCount > j.MaxRetries {
		errs = append(errs, fmt.Errorf("attempt_count (%d) tidak boleh melebihi max_retries (%d)", j.AttemptCount, j.MaxRetries))
	}

	if j.RateLimitRPS < 1 || j.RateLimitRPS > 10000 {
		errs = append(errs, fmt.Errorf("rate_limit_rps: harus di antara 1 dan 10000 (dapat %d)", j.RateLimitRPS))
	}

	if j.FailureThreshold < 1 || j.FailureThreshold > 1000 {
		errs = append(errs, fmt.Errorf("failure_threshold: harus di antara 1 dan 1000 (dapat %d)", j.FailureThreshold))
	}

	if j.Cooldown < time.Second || j.Cooldown > 24*time.Hour {
		errs = append(errs, fmt.Errorf("cooldown: harus di antara 1s dan 24h (dapat %s)", j.Cooldown))
	}

	return errors.Join(errs...)
}

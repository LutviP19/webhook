package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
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

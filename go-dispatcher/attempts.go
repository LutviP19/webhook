package main

import (
	"context"
	"database/sql"
	"fmt"
	"log"
	"strings"
	"time"
)

type DeliveryAttemptRecord struct {
	ID                 string
	DeliveryID         string
	AttemptNumber      int
	RequestHeadersJSON string
	HTTPStatus         *int
	ErrorCode          *string
	ErrorMessage       *string
	LatencyMs          *int32
	StartedAt          time.Time
	FinishedAt         *time.Time
}

type DeliveryOutcomeUpdate struct {
	DeliveryID          string
	Status              DeliveryStatus // pending, processing, retrying, delivered, failed_dlq, cancelled
	AttemptCount        int
	NextAttemptAt       *time.Time
	LockedBy            *string
	LockedUntil         *time.Time
	LastHTTPStatus      *int
	LastErrorCode       *string
	LastErrorMessage    *string
	ResponseBodyExcerpt *string
	DeliveredAt         *time.Time
}

func recordFailedDeliveryAttempt(
	ctx context.Context,
	db *sql.DB,
	outcome string,
	rec DeliveryAttemptRecord,
	upd DeliveryOutcomeUpdate,
) error {
	if db == nil {
		return nil
	}

	const insertAttemptSQL = `
		INSERT INTO webhook_delivery_attempts (
			id,
			delivery_id,
			attempt_number,
			request_headers_json,
			http_status,
			error_code,
			error_message,
			latency_ms,
			started_at,
			finished_at
		) VALUES (
			$1::uuid,
			$2::uuid,
			$3::integer,
			$4::jsonb,
			$5::smallint,
			$6::varchar(64),
			$7::text,
			$8::integer,
			$9::timestamptz,
			$10::timestamptz
		)
		ON CONFLICT (delivery_id, attempt_number) DO UPDATE SET
			http_status          = EXCLUDED.http_status,
			error_code           = EXCLUDED.error_code,
			error_message        = EXCLUDED.error_message,
			latency_ms           = EXCLUDED.latency_ms,
			finished_at          = EXCLUDED.finished_at,
			request_headers_json = EXCLUDED.request_headers_json
	`

	const updateDeliveryOutcomeSQL = `
		UPDATE webhook_deliveries
		SET
			status                = $2::text,
			attempt_count         = $3::integer,
			next_attempt_at       = COALESCE($4::timestamptz, next_attempt_at),
			locked_by             = $5::varchar(128),
			locked_until          = $6::timestamptz,
			last_http_status      = COALESCE($7::smallint, last_http_status),
			last_error_code       = $8::varchar(64),
			last_error_message    = $9::text,
			response_body_excerpt = CASE
				WHEN NULLIF(BTRIM($10::text), '') IS NOT NULL THEN $10::text
				ELSE response_body_excerpt
			END,
			delivered_at          = CASE
				WHEN $2::text = 'delivered' THEN COALESCE($11::timestamptz, delivered_at, NOW())
				ELSE delivered_at
			END,
			updated_at            = NOW()
		WHERE id = $1::uuid
	`

	writeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer cancel()

	var recHTTPStatus any
	if rec.HTTPStatus != nil {
		recHTTPStatus = *rec.HTTPStatus
	}
	var recErrorCode any
	if rec.ErrorCode != nil && *rec.ErrorCode != "" {
		recErrorCode = *rec.ErrorCode
	}
	var recErrorMsg any
	if rec.ErrorMessage != nil && *rec.ErrorMessage != "" {
		recErrorMsg = *rec.ErrorMessage
	}
	var recLatencyMs any
	if rec.LatencyMs != nil {
		recLatencyMs = *rec.LatencyMs
	}
	var recFinishedAt any
	if rec.FinishedAt != nil {
		recFinishedAt = rec.FinishedAt.UTC()
	}

	var updNextAttemptAt any
	if upd.NextAttemptAt != nil {
		updNextAttemptAt = upd.NextAttemptAt.UTC()
	}
	var updLockedBy any
	if upd.LockedBy != nil && strings.TrimSpace(*upd.LockedBy) != "" {
		updLockedBy = *upd.LockedBy
	}
	var updLockedUntil any
	if upd.LockedUntil != nil {
		updLockedUntil = upd.LockedUntil.UTC()
	}
	var updLastHTTPStatus any
	if upd.LastHTTPStatus != nil {
		updLastHTTPStatus = *upd.LastHTTPStatus
	}
	var updLastErrorCode any
	if upd.Status != "delivered" && upd.LastErrorCode != nil {
		if v := strings.TrimSpace(*upd.LastErrorCode); v != "" {
			updLastErrorCode = v
		}
	}
	var updLastErrorMsg any
	if upd.Status != "delivered" && upd.LastErrorMessage != nil {
		if v := strings.TrimSpace(*upd.LastErrorMessage); v != "" {
			updLastErrorMsg = v
		}
	}

	var updExcerpt any
	if upd.ResponseBodyExcerpt != nil {
		updExcerpt = *upd.ResponseBodyExcerpt
	}
	var updDeliveredAt any
	if upd.DeliveredAt != nil {
		updDeliveredAt = upd.DeliveredAt.UTC()
	}

	statusStr := strings.TrimSpace(string(upd.Status))
	switch statusStr {
	case "pending", "processing", "retrying", "delivered", "failed_dlq", "cancelled":
	default:
		return fmt.Errorf("invalid webhook_deliveries status %q for delivery %s", upd.Status, upd.DeliveryID)
	}

	tx, err := db.BeginTx(writeCtx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	if strings.TrimSpace(outcome) != "ok" {
		if _, err := tx.ExecContext(
			writeCtx,
			insertAttemptSQL,
			nullableUUID(rec.ID),
			nullableUUID(rec.DeliveryID),
			rec.AttemptNumber,
			rec.RequestHeadersJSON,
			recHTTPStatus,
			recErrorCode,
			recErrorMsg,
			recLatencyMs,
			rec.StartedAt.UTC(),
			recFinishedAt,
		); err != nil {
			return err
		}
	}

	resUpd, err := tx.ExecContext(
		writeCtx,
		updateDeliveryOutcomeSQL,
		nullableUUID(upd.DeliveryID),
		statusStr,
		upd.AttemptCount,
		updNextAttemptAt,
		updLockedBy,
		updLockedUntil,
		updLastHTTPStatus,
		updLastErrorCode,
		updLastErrorMsg,
		updExcerpt,
		updDeliveredAt,
	)
	if err != nil {
		return fmt.Errorf("update webhook_deliveries failed: %w", err)
	}
	if rows, rErr := resUpd.RowsAffected(); rErr == nil && rows == 0 {
		log.Printf("[warn] update webhook_deliveries 0 rows affected delivery_id=%s status=%s", upd.DeliveryID, upd.Status)
	}

	return tx.Commit()
}

package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"log"
	"strings"
	"sync"
	"time"
)

type AuditEntry struct {
	TenantID   string
	EventID    string
	DeliveryID string
	EndpointID string
	Action     string // e.g. delivery.delivered, delivery.retrying, delivery.failed_dlq, circuit.opened
	Status     *string
	HTTPStatus *int
	ErrorCode  *string
	DurationMs int64
	Detail     *string
	Metadata   map[string]any
	OccurredAt time.Time
}

type AuditLogger struct {
	db            *sql.DB
	ch            chan AuditEntry
	batchSize     int
	flushInterval time.Duration
	wg            sync.WaitGroup
	stopOnce      sync.Once
	done          chan struct{}
}

func NewAuditLogger(db *sql.DB, queueSize, batchSize int, flushInterval time.Duration) *AuditLogger {
	if queueSize <= 0 {
		queueSize = 4096
	}
	if batchSize <= 0 {
		batchSize = 100
	}
	if flushInterval <= 0 {
		flushInterval = 250 * time.Millisecond
	}

	al := &AuditLogger{
		db:            db,
		ch:            make(chan AuditEntry, queueSize),
		batchSize:     batchSize,
		flushInterval: flushInterval,
		done:          make(chan struct{}),
	}

	al.wg.Add(1)
	go al.run()
	return al
}

func nullableUUID(val string) any {
	trimmed := strings.TrimSpace(val)
	if trimmed == "" {
		return nil
	}
	return trimmed
}

func (al *AuditLogger) Enqueue(entry AuditEntry) {
	if entry.OccurredAt.IsZero() {
		entry.OccurredAt = time.Now().UTC()
	}

	select {
	case al.ch <- entry:
	default:
		// Hindari memblokir worker dispatch jika antrean penuh; catat metrik/log drop
		log.Printf("[audit] queue full, dropped action=%s delivery=%s", entry.Action, entry.DeliveryID)
	}
}

func (al *AuditLogger) Close(timeout time.Duration) {
	al.stopOnce.Do(func() {
		close(al.ch)
	})

	timer := time.NewTimer(timeout)
	defer timer.Stop()

	select {
	case <-al.done:
	case <-timer.C:
		log.Printf("[audit] shutdown timeout waiting for flush")
	}
}

func (al *AuditLogger) run() {
	defer close(al.done)
	defer al.wg.Done()

	ticker := time.NewTicker(al.flushInterval)
	defer ticker.Stop()

	batch := make([]AuditEntry, 0, al.batchSize)

	flush := func() {
		if len(batch) == 0 {
			return
		}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		if err := al.insertBatch(ctx, batch); err != nil {
			log.Printf("[audit] batch insert failed (%d rows): %v", len(batch), err)
		}
		cancel()
		batch = batch[:0]
	}

	for {
		select {
		case entry, ok := <-al.ch:
			if !ok {
				flush()
				return
			}
			batch = append(batch, entry)
			if len(batch) >= al.batchSize {
				flush()
			}
		case <-ticker.C:
			flush()
		}
	}
}

func (al *AuditLogger) insertBatch(ctx context.Context, batch []AuditEntry) error {
	tx, err := al.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	stmt, err := tx.PrepareContext(ctx, `
		INSERT INTO webhook_audit_logs (
			audit_id,
			tenant_id,
			event_id,
			delivery_id,
			endpoint_id,
			action,
			http_status,
			error_code,
			metadata_json,
			occurred_at
		) VALUES (
			gen_random_uuid(),
			$1::uuid,
			$2::uuid,
			$3::uuid,
			$4::uuid,
			$5,
			$6,
			$7,
			$8::jsonb,
			$9
		)
	`)
	if err != nil {
		return err
	}
	defer stmt.Close()

	for _, e := range batch {
		meta := make(map[string]any, len(e.Metadata)+1)
		for k, v := range e.Metadata {
			meta[k] = v
		}
		meta["duration_ms"] = e.DurationMs

		metaJSON, err := json.Marshal(meta)
		if err != nil {
			return err
		}

		var httpStatus any
		if e.HTTPStatus != nil {
			httpStatus = *e.HTTPStatus
		}
		var errCode any
		if e.ErrorCode != nil {
			errCode = *e.ErrorCode
		}

		if _, err := stmt.ExecContext(
			ctx,
			nullableUUID(e.TenantID),
			nullableUUID(e.EventID),
			nullableUUID(e.DeliveryID),
			nullableUUID(e.EndpointID),
			e.Action,
			httpStatus,
			errCode,
			string(metaJSON),
			e.OccurredAt.UTC(),
		); err != nil {
			return err
		}
	}

	if err := tx.Commit(); err != nil {
		return err
	}
	log.Printf("[audit] flushed %d rows", len(batch))
	return nil

	// return tx.Commit()
}

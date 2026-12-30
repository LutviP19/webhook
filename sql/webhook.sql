-- ============================================================================
-- 1. EXTENSIONS & HELPER FUNCTIONS
-- ============================================================================
CREATE EXTENSION IF NOT EXISTS pgcrypto;

CREATE OR REPLACE FUNCTION public.set_updated_at()
RETURNS TRIGGER
LANGUAGE plpgsql
AS $$
BEGIN
    NEW.updated_at = NOW();
    RETURN NEW;
END;
$$;

-- ============================================================================
-- 2. TENANTS
-- ============================================================================
CREATE TABLE IF NOT EXISTS public.tenants (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    slug            VARCHAR(120) NOT NULL UNIQUE,
    name            VARCHAR(255) NOT NULL,
    status          VARCHAR(32)  NOT NULL DEFAULT 'active'
                    CHECK (status IN ('active', 'suspended', 'archived')),
    created_at      TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    updated_at      TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);

DROP TRIGGER IF EXISTS trg_tenants_updated_at ON public.tenants;
CREATE TRIGGER trg_tenants_updated_at
BEFORE UPDATE ON public.tenants
FOR EACH ROW EXECUTE FUNCTION public.set_updated_at();

-- ============================================================================
-- 3. WEBHOOK ENDPOINTS (Target & Circuit Breaker Config)
-- ============================================================================
CREATE TABLE IF NOT EXISTS public.webhook_endpoints (
    id                  UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id           UUID         NOT NULL REFERENCES public.tenants(id) ON DELETE CASCADE,
    target_url          TEXT         NOT NULL,
    status              VARCHAR(32)  NOT NULL DEFAULT 'active'
                        CHECK (status IN ('active', 'paused', 'disabled')),
    signing_secret      TEXT         NOT NULL,
    timeout_ms          INTEGER      NOT NULL DEFAULT 10000 CHECK (timeout_ms >= 100),
    max_retries         INTEGER      NOT NULL DEFAULT 5     CHECK (max_retries >= 0),
    rate_limit_rps      INTEGER      NOT NULL DEFAULT 20    CHECK (rate_limit_rps >= 1),
    failure_threshold   INTEGER      NOT NULL DEFAULT 5     CHECK (failure_threshold >= 1),
    cooldown_ms         INTEGER      NOT NULL DEFAULT 30000 CHECK (cooldown_ms >= 1000),
    circuit_state       VARCHAR(24)  NOT NULL DEFAULT 'closed'
                        CHECK (circuit_state IN ('closed', 'open', 'half_open')),
    consecutive_failures INTEGER     NOT NULL DEFAULT 0     CHECK (consecutive_failures >= 0),
    circuit_opened_at   TIMESTAMPTZ  NULL,
    circuit_open_until  TIMESTAMPTZ  NULL,
    headers_json        JSONB        NOT NULL DEFAULT '{}'::jsonb,
    created_at          TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    updated_at          TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_endpoints_tenant_status
    ON public.webhook_endpoints (tenant_id, status);

CREATE INDEX IF NOT EXISTS idx_endpoints_circuit_state
    ON public.webhook_endpoints (circuit_state, circuit_open_until);

DROP TRIGGER IF EXISTS trg_endpoints_updated_at ON public.webhook_endpoints;
CREATE TRIGGER trg_endpoints_updated_at
BEFORE UPDATE ON public.webhook_endpoints
FOR EACH ROW EXECUTE FUNCTION public.set_updated_at();

-- ============================================================================
-- 4. WEBHOOK OUTBOX EVENTS (Ingestion & Idempotency Source of Truth)
-- ============================================================================
CREATE TABLE IF NOT EXISTS public.webhook_outbox_events (
    id                  UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id           UUID         NOT NULL REFERENCES public.tenants(id) ON DELETE CASCADE,
    idempotency_key     VARCHAR(255) NOT NULL,
    external_event_id   VARCHAR(255) NULL,
    event_type          VARCHAR(150) NOT NULL,
    payload_json        JSONB        NOT NULL,
    headers_json        JSONB        NOT NULL DEFAULT '{}'::jsonb,
    occurred_at         TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    published_at        TIMESTAMPTZ  NULL,
    created_at          TIMESTAMPTZ  NOT NULL DEFAULT NOW(),

    CONSTRAINT uq_outbox_tenant_idempotency UNIQUE (tenant_id, idempotency_key)
);

CREATE INDEX IF NOT EXISTS idx_outbox_tenant_occurred
    ON public.webhook_outbox_events (tenant_id, occurred_at DESC);

CREATE INDEX IF NOT EXISTS idx_outbox_unpublished
    ON public.webhook_outbox_events (created_at)
    WHERE published_at IS NULL;

-- ============================================================================
-- 5. WEBHOOK DELIVERIES (Per-Endpoint Dispatch Queue & State Machine)
-- ============================================================================
CREATE TABLE IF NOT EXISTS public.webhook_deliveries (
    id                  UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id           UUID         NOT NULL REFERENCES public.tenants(id) ON DELETE CASCADE,
    event_id            UUID         NOT NULL REFERENCES public.webhook_outbox_events(id) ON DELETE CASCADE,
    endpoint_id         UUID         NOT NULL REFERENCES public.webhook_endpoints(id) ON DELETE CASCADE,
    status              VARCHAR(32)  NOT NULL DEFAULT 'pending'
                        CHECK (status IN ('pending', 'processing', 'retrying', 'delivered', 'failed_dlq', 'cancelled')),
    attempt_count       INTEGER      NOT NULL DEFAULT 0 CHECK (attempt_count >= 0),
    max_retries         INTEGER      NOT NULL DEFAULT 5 CHECK (max_retries >= 0),
    next_attempt_at     TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    locked_by           VARCHAR(128) NULL,
    locked_until        TIMESTAMPTZ  NULL,
    last_http_status    SMALLINT     NULL,
    last_error_code     VARCHAR(64)  NULL,
    last_error_message  TEXT         NULL,
    response_body_excerpt TEXT       NULL,
    delivered_at        TIMESTAMPTZ  NULL,
    created_at          TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    updated_at          TIMESTAMPTZ  NOT NULL DEFAULT NOW(),

    CONSTRAINT uq_delivery_event_endpoint UNIQUE (event_id, endpoint_id)
);

-- Index utama untuk polling Go dispatcher (SKIP LOCKED / due jobs)
CREATE INDEX IF NOT EXISTS idx_deliveries_due_poll
    ON public.webhook_deliveries (next_attempt_at, created_at)
    WHERE status IN ('pending', 'retrying');

CREATE INDEX IF NOT EXISTS idx_deliveries_tenant_status
    ON public.webhook_deliveries (tenant_id, status, updated_at DESC);

CREATE INDEX IF NOT EXISTS idx_deliveries_endpoint_status
    ON public.webhook_deliveries (endpoint_id, status);

DROP TRIGGER IF EXISTS trg_deliveries_updated_at ON public.webhook_deliveries;
CREATE TRIGGER trg_deliveries_updated_at
BEFORE UPDATE ON public.webhook_deliveries
FOR EACH ROW EXECUTE FUNCTION public.set_updated_at();

-- ============================================================================
-- 6. WEBHOOK DELIVERY ATTEMPTS (Opsional: histori detail tiap percobaan HTTP)
-- ============================================================================
CREATE TABLE IF NOT EXISTS public.webhook_delivery_attempts (
    id                  UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    delivery_id         UUID         NOT NULL REFERENCES public.webhook_deliveries(id) ON DELETE CASCADE,
    attempt_number      INTEGER      NOT NULL CHECK (attempt_number >= 1),
    request_headers_json JSONB       NOT NULL DEFAULT '{}'::jsonb,
    http_status         SMALLINT     NULL,
    error_code          VARCHAR(64)  NULL,
    error_message       TEXT         NULL,
    latency_ms          INTEGER      NULL CHECK (latency_ms >= 0),
    started_at          TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    finished_at         TIMESTAMPTZ  NULL,

    CONSTRAINT uq_attempt_delivery_num UNIQUE (delivery_id, attempt_number)
);

CREATE INDEX IF NOT EXISTS idx_attempts_delivery
    ON public.webhook_delivery_attempts (delivery_id, attempt_number DESC);

-- ============================================================================
-- 7. WEBHOOK AUDIT LOGS (Partitioned by occurred_at)
-- ============================================================================
CREATE TABLE IF NOT EXISTS public.webhook_audit_logs (
    audit_id        UUID         NOT NULL DEFAULT gen_random_uuid(),
    tenant_id       UUID         NOT NULL,
    event_id        UUID         NOT NULL,
    delivery_id     UUID         NULL,
    endpoint_id     UUID         NULL,
    action          VARCHAR(64)  NOT NULL,
    http_status     SMALLINT     NULL,
    error_code      VARCHAR(64)  NULL,
    metadata_json   JSONB        NOT NULL DEFAULT '{}'::jsonb,
    occurred_at     TIMESTAMPTZ  NOT NULL DEFAULT NOW(),

    PRIMARY KEY (audit_id, occurred_at)
) PARTITION BY RANGE (occurred_at);

-- Partisi default (catch-all agar insert tidak gagal bila partisi bulanan belum dibuat)
CREATE TABLE IF NOT EXISTS public.webhook_audit_logs_default
    PARTITION OF public.webhook_audit_logs DEFAULT;

-- Contoh partisi bulanan (sesuaikan dengan rentang uji/produksi)
CREATE TABLE IF NOT EXISTS public.webhook_audit_logs_2026_12
    PARTITION OF public.webhook_audit_logs
    FOR VALUES FROM ('2026-12-01 00:00:00+00') TO ('2027-01-01 00:00:00+00');

CREATE TABLE IF NOT EXISTS public.webhook_audit_logs_2027_01
    PARTITION OF public.webhook_audit_logs
    FOR VALUES FROM ('2027-01-01 00:00:00+00') TO ('2027-02-01 00:00:00+00');

CREATE INDEX IF NOT EXISTS idx_audit_tenant_occurred
    ON public.webhook_audit_logs (tenant_id, occurred_at DESC);

CREATE INDEX IF NOT EXISTS idx_audit_delivery_occurred
    ON public.webhook_audit_logs (delivery_id, occurred_at DESC)
    WHERE delivery_id IS NOT NULL;

CREATE INDEX IF NOT EXISTS idx_audit_event_occurred
    ON public.webhook_audit_logs (event_id, occurred_at DESC);

CREATE INDEX IF NOT EXISTS idx_audit_action_occurred
    ON public.webhook_audit_logs (action, occurred_at DESC);

-- ============================================================================
-- 8. SEED TENANT AWAL (Opsional untuk smoke test)
-- ============================================================================
INSERT INTO public.tenants (id, slug, name, status)
VALUES ('01950000-0000-7000-8000-000000000123', 'default-tenant', 'Default Tenant', 'active')
ON CONFLICT (id) DO NOTHING;


CREATE OR REPLACE FUNCTION trg_webhook_deliveries_sync_error_fields()
RETURNS trigger
LANGUAGE plpgsql
AS $$
DECLARE
	v_code text;
	v_msg  text;
BEGIN
	-- Jika transisi ke delivered, bersihkan error lama
	IF NEW.status = 'delivered' THEN
		NEW.last_error_code    := NULL;
		NEW.last_error_message := NULL;
		RETURN NEW;
	END IF;

	v_code := NULLIF(BTRIM(NEW.last_error_code), '');
	v_msg  := NULLIF(BTRIM(NEW.last_error_message), '');

	-- Jika ada error baru, normalisasi whitespace/kosong -> NULL
	IF v_code IS NOT NULL OR v_msg IS NOT NULL THEN
		NEW.last_error_code    := LEFT(v_code, 64);
		NEW.last_error_message := v_msg;
		RETURN NEW;
	END IF;

	-- Jika error baru kosong dan status sebelumnya bukan delivered/ok, pertahankan error lama
	IF OLD.status IS DISTINCT FROM 'delivered' THEN
		NEW.last_error_code    := OLD.last_error_code;
		NEW.last_error_message := OLD.last_error_message;
	ELSE
		NEW.last_error_code    := NULL;
		NEW.last_error_message := NULL;
	END IF;

	RETURN NEW;
END;
$$;

DROP TRIGGER IF EXISTS trg_webhook_deliveries_sync_error_fields ON webhook_deliveries;

CREATE TRIGGER trg_webhook_deliveries_sync_error_fields
BEFORE UPDATE ON webhook_deliveries
FOR EACH ROW
EXECUTE FUNCTION trg_webhook_deliveries_sync_error_fields();

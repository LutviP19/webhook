<?php

declare(strict_types=1);


require 'init.php';

// dd(function_exists("normalize_path"));
// dd(env('DB_CONNECTION'));

use App\WebhookRedisGuard;
use Predis\Client;

header('Content-Type: application/json; charset=utf-8');

$redis = new Client([
    'scheme'   => 'tcp',
    'host'     => env('REDIS_HOST'),
    'port'     => (int) env('REDIS_PORT'),
    'database' => 1,
]);

$dsn = env('DB_CONNECTION') . ':host=' . env('DB_HOST') . ';port=' . env('DB_PORT') . ';dbname=' . env('DB_DATABASE');
$pdo = new PDO(
    $dsn,
    env('DB_USERNAME'),
    env('DB_PASSWORD'),
    [
        PDO::ATTR_ERRMODE            => PDO::ERRMODE_EXCEPTION,
        PDO::ATTR_DEFAULT_FETCH_MODE => PDO::FETCH_ASSOC,
        PDO::ATTR_EMULATE_PREPARES   => false,
    ]
);

$guard = new WebhookRedisGuard($redis, env: 'prod');

// Example of inbound input (should be from a validated JSON request body)
$isService = (isset($_SERVER['HTTP_X_WEBHOOK_TENANT_ID']) && isset($_SERVER['HTTP_X_WEBHOOK_EVENT_ID']));
$tenantUuid = $_SERVER['HTTP_X_WEBHOOK_TENANT_ID'] ?? '01950000-0000-7000-8000-000000000123';
$eventId    = $_SERVER['HTTP_X_WEBHOOK_EVENT_ID'] ?? '01a2c301-a739-7bd0-82bd-68b009299388'; // The external idempotency key of the sender
$eventType  = 'order.paid';
$payload    = ['event' => $eventType, 'order_id' => 'ORD-9981', 'amount' => 150000];
$occurredAt = (new DateTimeImmutable('now', new DateTimeZone('UTC')))->format(DateTimeInterface::ATOM);

// Simple UUIDv7 helper for PostgreSQL UUID columns
$uuidv7 = static function (): string {
    $data = random_bytes(16);
    $unixMs = (int) floor(microtime(true) * 1000);

    $data[0] = chr(($unixMs >> 40) & 0xff);
    $data[1] = chr(($unixMs >> 32) & 0xff);
    $data[2] = chr(($unixMs >> 24) & 0xff);
    $data[3] = chr(($unixMs >> 16) & 0xff);
    $data[4] = chr(($unixMs >> 8) & 0xff);
    $data[5] = chr($unixMs & 0xff);

    $data[6] = chr((ord($data[6]) & 0x0f) | 0x70); // version 7
    $data[8] = chr((ord($data[8]) & 0x3f) | 0x80); // variant RFC 4122

    return vsprintf('%s%s-%s-%s-%s-%s%s%s', str_split(bin2hex($data), 4));
};

// Idempotency key per tenant + external event_id
$idempotencyKey = $eventId;
$idemKey = sprintf('wh:prod:v1:idem:%s:%s', $tenantUuid, $idempotencyKey);

if (!$guard->claimIdempotency($tenantUuid, $idempotencyKey, ttlSeconds: 86400)) {
    http_response_code(202);
    echo json_encode([
        'status'   => 'duplicate_ignored',
        'event_id' => $eventId,
        'idem_id'  => $idempotencyKey,
    ], JSON_THROW_ON_ERROR) . PHP_EOL;
    exit;
}

$outboxEventId = $uuidv7();

try {
    $pdo->beginTransaction();

    // 1) Save to webhook_outbox_events (source of truth when domain events occur)
    $stmtOutbox = $pdo->prepare(<<<'SQL'
        INSERT INTO webhook_outbox_events (
            id,
            idempotency_key,
            external_event_id,
            tenant_id,
            event_type,
            payload_json,
            occurred_at,
            published_at
        ) VALUES (
            :id::uuid,
            :idempotency_key,
            :external_event_id,
            :tenant_id::uuid,
            :event_type,
            :payload_json::jsonb,
            :occurred_at::timestamptz,
            NULL
        )
        RETURNING id
    SQL);

    $stmtOutbox->execute([
        ':id'                => $outboxEventId,
        ':idempotency_key'   => $idempotencyKey, // or a separate idempotency key if any
        ':external_event_id' => $eventId,
        ':tenant_id'         => $tenantUuid,
        ':event_type'        => $eventType,
        ':payload_json'      => json_encode($payload, JSON_THROW_ON_ERROR),
        ':occurred_at'       => $occurredAt,
    ]);

    $persistedEventId = (string) $stmtOutbox->fetchColumn();

    // 2) Optional: fan-out the initial line to webhook_deliveries for all tenant active endpoints
    $stmtEndpoints = $pdo->prepare(<<<'SQL'
        SELECT id
        FROM webhook_endpoints
        WHERE tenant_id = :tenant_id
          AND status = 'active'
    SQL);
    $stmtEndpoints->execute([':tenant_id' => $tenantUuid]);
    $endpoints = $stmtEndpoints->fetchAll(PDO::FETCH_COLUMN);

    if ($endpoints !== []) {
        $stmtDelivery = $pdo->prepare(<<<'SQL'
            INSERT INTO webhook_deliveries (
                id,
                event_id,
                endpoint_id,
                tenant_id,
                status,
                attempt_count,
                next_attempt_at,
                created_at,
                updated_at
            ) VALUES (
                :delivery_id,
                :event_id,
                :endpoint_id,
                :tenant_id,
                'pending',
                0,
                NOW(),
                NOW(),
                NOW()
            )
            ON CONFLICT (event_id, endpoint_id) DO NOTHING
        SQL);

        foreach ($endpoints as $endpointId) {
            $stmtDelivery->execute([
                ':delivery_id' => $uuidv7(),
                ':event_id'    => $persistedEventId,
                ':endpoint_id' => (string) $endpointId,
                ':tenant_id'   => $tenantUuid,
            ]);
        }
    }

    $pdo->commit();

    if(!$isService) {
        http_response_code(202);
        echo json_encode([
            'status'          => 'queued',
            'event_id'        => $eventId,
            'outbox_event_id' => $outboxEventId,
            'deliveries'      => count($endpoints),
        ], JSON_THROW_ON_ERROR) . PHP_EOL;
    }
    
} catch (Throwable $e) {
    if ($pdo->inTransaction()) {
        $pdo->rollBack();
    }

    // Remove the idempotency claim so that the sender can retry if it fails to save to DB
    try {
        $redis->del([$idemKey]);
    } catch (Throwable) {
        // Ignore Redis cleanup errors so that the main exception is still reported
        throw($e);
    }

    write_log('[webhook-inbound] failed to persist outbox: ' . $e->getMessage(), 'inbound', 'error');

    if(!$isService) {
        http_response_code(500);
        echo json_encode([
            'status'  => 'error',
            'message' => 'Failed to persist webhook event',
        ]) . PHP_EOL;
    }
}

<?php

declare(strict_types=1);

require 'init.php';

$dsn = env('DB_CONNECTION') . ':host=' . env('DB_HOST') . ';port=' . env('DB_PORT') . ';dbname=' . env('DB_DATABASE');
$dbUser = env('DB_USERNAME') ?: 'postgres';
$dbPass = env('DB_PASSWORD') ?: 'postgres';

$tenantId = '01950000-0000-7000-8000-000000000123';

$endpoints = [
    [
        'id'                => '01950000-0000-7000-8000-000000000e01',
        'tenant_id'         => $tenantId,
        'target_url'        => 'http://127.0.0.1:18080/webhook-test',
        'status'            => 'active',
        'signing_secret'    => bin2hex(random_bytes(32)),
        'timeout_ms'        => 10000,
        'max_retries'       => 5,
        'rate_limit_rps'    => 20,
        'failure_threshold' => 5,
        'cooldown_ms'       => 30000,
    ],
];

$pdo = new PDO($dsn, $dbUser, $dbPass, [
    PDO::ATTR_ERRMODE            => PDO::ERRMODE_EXCEPTION,
    PDO::ATTR_DEFAULT_FETCH_MODE => PDO::FETCH_ASSOC,
]);

$pdo->beginTransaction();

try {
    // Sesuaikan nama kolom opsional (timeout_ms, max_retries, dll.) dengan skema tabel Anda
    $stmt = $pdo->prepare(<<<'SQL'
        INSERT INTO public.webhook_endpoints (
            id,
            tenant_id,
            target_url,
            status,
            signing_secret,
            timeout_ms,
            max_retries,
            rate_limit_rps,
            failure_threshold,
            cooldown_ms,
            created_at,
            updated_at
        ) VALUES (
            :id,
            :tenant_id,
            :target_url,
            :status,
            :signing_secret,
            :timeout_ms,
            :max_retries,
            :rate_limit_rps,
            :failure_threshold,
            :cooldown_ms,
            NOW(),
            NOW()
        )
        ON CONFLICT (id) DO NOTHING
    SQL);

    $inserted = [];

    foreach ($endpoints as $ep) {
        $stmt->execute([
            ':id'                => $ep['id'],
            ':tenant_id'         => $ep['tenant_id'],
            ':target_url'        => $ep['target_url'],
            ':status'            => $ep['status'],
            ':signing_secret'    => $ep['signing_secret'],
            ':timeout_ms'        => $ep['timeout_ms'],
            ':max_retries'       => $ep['max_retries'],
            ':rate_limit_rps'    => $ep['rate_limit_rps'],
            ':failure_threshold' => $ep['failure_threshold'],
            ':cooldown_ms'       => $ep['cooldown_ms'],
        ]);

        if ($stmt->rowCount() > 0) {
            $inserted[] = $ep;
        }
    }

    // Opsional: catat ke webhook_audit_logs jika ada endpoint baru yang masuk
    if ($inserted !== []) {
        $auditId = sprintf(
            '%08x-%04x-7%03x-%04x-%012x',
            random_int(0, 0xffffffff),
            random_int(0, 0xffff),
            random_int(0, 0x0fff),
            (random_int(0, 0x3fff) | 0x8000),
            random_int(0, 0xffffffffffff)
        );

        $stmtAudit = $pdo->prepare(<<<'SQL'
            INSERT INTO public.webhook_audit_logs (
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
                :audit_id,
                :tenant_id,
                :event_id,
                NULL,
                :endpoint_id,
                'endpoint.seeded',
                NULL,
                NULL,
                :metadata_json::jsonb,
                NOW()
            )
        SQL);

        foreach ($inserted as $ep) {
            $stmtAudit->execute([
                ':audit_id'      => $auditId,
                ':tenant_id'     => $ep['tenant_id'],
                ':event_id'      => $ep['tenant_id'], // atau UUID placeholder khusus bila event_id wajib UUID
                ':endpoint_id'   => $ep['id'],
                ':metadata_json' => json_encode([
                    'tenant_id'  => $ep['tenant_id'],
                    'target_url' => $ep['target_url'],
                    'source'     => 'seed_endpoints.php',
                ], JSON_THROW_ON_ERROR),
            ]);
        }
    }

    $pdo->commit();

    echo json_encode([
        'status'   => 'ok',
        'inserted' => count($inserted),
    ], JSON_THROW_ON_ERROR) . PHP_EOL;
} catch (Throwable $e) {
    $pdo->rollBack();
    fwrite(STDERR, 'Seed failed: ' . $e->getMessage() . PHP_EOL);
    exit(1);
}

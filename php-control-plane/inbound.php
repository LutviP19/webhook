<?php 

require_once('vendor/autoload.php');

use App\WebhookRedisGuard;
use Predis\Client;

$redis = new Client([
    'scheme' => 'tcp',
    'host'   => '127.0.0.1',
    'port'   => 6379,
    'database' => 1,
]);

$guard = new WebhookRedisGuard($redis, env: 'prod');

$tenantId = 'tenant_123';
$eventId  = 'evt_9f8a';

if (!$guard->claimIdempotency($tenantId, $eventId)) {
    // Sudah pernah diterima, kembalikan 200/202 idempotent
    echo json_encode(['status' => 'duplicate_ignored']) . PHP_EOL;
    exit;
}

// Lanjut simpan ke webhook_outbox_events dalam transaksi PostgreSQL

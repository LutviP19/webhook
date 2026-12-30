<?php

declare(strict_types=1);

require __DIR__ . '/../init.php';

$uriPath = parse_url($_SERVER['REQUEST_URI'] ?? '/', PHP_URL_PATH) ?: '/';
$method = strtoupper($_SERVER['REQUEST_METHOD'] ?? 'GET');
$deliveryId = $_SERVER['HTTP_X_WEBHOOK_DELIVERY_ID'] ?? '';
$eventId = $_SERVER['HTTP_X_WEBHOOK_EVENT_ID'] ?? '';

$stateFile = __DIR__ . "/tmp/webhook_test_state_{$deliveryId}.json";
$mockMode = 'ok'; // ok | 502 | 503 | 400 | 404 | slow | fail_n | random
$defaultState = [
    'mode'        => $mockMode, 
    'fail_n'      => 5,       // number of consecutive failures before 200 OK (for fail_n mode)
    'delay_sec'   => 15,      // delay for slow mode
    'hits'        => 0,
    'last_events' => [],
];

$loadState = static function () use ($stateFile, $defaultState): array {
    if (!is_file($stateFile)) {
        return $defaultState;
    }
    $raw = @file_get_contents($stateFile);
    if ($raw === false || $raw === '') {
        return $defaultState;
    }
    $decoded = json_decode($raw, true);
     return is_array($decoded) ? array_merge($defaultState, $decoded) : $defaultState;
};

$saveState = static function (array $state) use ($stateFile): void {
    $tmp = $stateFile . '.' . getmypid() . '.tmp';
    file_put_contents($tmp, json_encode($state, JSON_PRETTY_PRINT | JSON_UNESCAPED_SLASHES), LOCK_EX);
    rename($tmp, $stateFile);
};

$jsonResponse = static function (int $status, array $payload): void {
    http_response_code($status);
    header('Content-Type: application/json; charset=utf-8');
    echo json_encode($payload, JSON_PRETTY_PRINT | JSON_UNESCAPED_SLASHES) . PHP_EOL;
};

// Control endpoint: check/change mode dynamically
if ($uriPath === '/webhook-test/_mode') {
    $state = $loadState();

    if ($method === 'POST') {
        $input = json_decode(file_get_contents('php://input') ?: '{}', true) ?: [];
        if (isset($input['mode']) && is_string($input['mode'])) {
            $state['mode'] = $input['mode'];
        }
        if (isset($input['fail_n']) && is_numeric($input['fail_n'])) {
            $state['fail_n'] = max(0, (int) $input['fail_n']);
        }
        if (isset($input['delay_sec']) && is_numeric($input['delay_sec'])) {
            $state['delay_sec'] = max(1, (int) $input['delay_sec']);
        }
        $saveState($state);
    }

    $jsonResponse(200, [
        'ok'    => true,
        'state' => $state,
    ]);
    exit;
}

// Control endpoints: counter reset & history
if ($uriPath === '/webhook-test/_reset') {
    $state = $loadState();
    $state['hits'] = 0;
    $state['last_events'] = [];
    $saveState($state);

    $jsonResponse(200, [
        'ok'    => true,
        'state' => $state,
    ]);
    exit;
}

// Only accept /webhook-test for simulated dispatch
if ($uriPath !== '/webhook-test') {
    $jsonResponse(404, [
        'error' => 'not_found',
        'path'  => $uriPath,
    ]);
    exit;
}

$rawBody = file_get_contents('php://input') ?: '';
$contentType = $_SERVER['CONTENT_TYPE'] ?? '';

// Optional per-request override via query (?mode=502&delay=2) or X-Mock-Mode header
$overrideMode = $_GET['mode'] ?? ($_SERVER['HTTP_X_MOCK_MODE'] ?? null);
$overrideDelay = isset($_GET['delay']) ? max(1, (int) $_GET['delay']) : null;

$state = $loadState();
$state['mode'] = $overrideMode ?? $mockMode;
$state['hits']++;
$mode = is_string($overrideMode) && $overrideMode !== '' ? $overrideMode : (string) $state['mode'];

$status = match ($mode) {
    '502'    => 502,
    '503'    => 503,
    '400'    => 400,
    '404'    => 404,
    'slow'   => 200,
    'fail_n' => ($state['hits'] <= (int) $state['fail_n']) ? 500 : 200,
    'random' => [200, 200, 500, 502, 404][array_rand([200, 200, 500, 502, 404])],
    default  => 200,
};

if ($mode === 'slow') {
    $sleepSec = $overrideDelay ?? (int) $state['delay_sec'];
    sleep($sleepSec);
}

$record = [
    'at'           => gmdate('c'),
    'method'       => $method,
    'delivery_id'  => $deliveryId,
    'event_id'     => $eventId,
    'content_type' => $contentType,
    'mode'         => $mode,
    'hit'          => $state['hits'],
    'status'       => $status,
    'bytes'        => strlen($rawBody),
];

$state['last_events'][] = $record;
if (count($state['last_events']) > 20) {
    $state['last_events'] = array_slice($state['last_events'], -20);
}
$saveState($state);

if (defined('STDERR') && is_resource(STDERR)) {
    fwrite(STDERR, sprintf(
        "[webhook-test] hit=%d mode=%s status=%d delivery=%s event_id=%s bytes=%d\n",
        $state['hits'],
        $mode,
        $status,
        $deliveryId !== '' ? $deliveryId : '-',
        $eventId !== '' ? $eventId : '-',
        strlen($rawBody)
    ));
}

$jsonResponse($status, [
    'received'    => true,
    'mode'        => $mode,
    'hit'         => $state['hits'],
    'delivery_id' => $deliveryId,
    'event_id'    => $eventId,
    'status'      => $status,
]);

exit;
<?php

declare(strict_types=1);

namespace App;


use Predis\ClientInterface;

final class WebhookRedisGuard
{
    private string $checkSha;
    private string $recordSha;
    private string $releaseSha;
    private string $luaDir;

    public function __construct(
        private readonly ClientInterface $redis,
        private readonly string $env = 'prod',
        string $luaDir = __DIR__ . '/../../go-dispatcher/redis-lua',
    ) {
        $this->luaDir = normalize_path($luaDir);
        $checkLua   = (string) file_get_contents($this->luaDir . '/check_dispatch.lua');
        $recordLua  = (string) file_get_contents($this->luaDir . '/record_outcome.lua');
        $releaseLua = (string) file_get_contents($this->luaDir . '/release_lock.lua');

        $this->checkSha   = (string) $this->redis->script('LOAD', $checkLua);
        $this->recordSha  = (string) $this->redis->script('LOAD', $recordLua);
        $this->releaseSha = (string) $this->redis->script('LOAD', $releaseLua);
    }

    /**
     * Prevent duplicate processing of inbound events per tenant (TTL in seconds).
     */
    public function claimIdempotency(string $tenantId, string $eventId, int $ttlSeconds = 86400): bool
    {
        $key = sprintf('wh:%s:v1:idem:%s:%s', $this->env, $tenantId, $eventId);
        $res = $this->redis->set($key, '1', 'EX', $ttlSeconds, 'NX');

        return $res !== null;
    }

    /**
     * @return array{allowed: bool, reason: string, retry_after_ms: int}
     */
    public function allowDispatch(string $endpointId, int $limitRps, int $windowSec = 1): array
    {
        $cbKey = sprintf('wh:%s:v1:cb:{%s}:state', $this->env, $endpointId);
        $rlKey = sprintf('wh:%s:v1:rl:{%s}:sec', $this->env, $endpointId);
        $nowMs = (string) (int) (microtime(true) * 1000);

        $raw = $this->evalShaWithFallback(
            $this->checkSha,
            $this->luaDir . '/check_dispatch.lua',
            [$cbKey, $rlKey],
            [$nowMs, (string) $limitRps, (string) $windowSec],
        );

        return [
            'allowed'        => (int) ($raw[0] ?? 0) === 1,
            'reason'         => (string) ($raw[1] ?? 'unknown'),
            'retry_after_ms' => (int) ($raw[2] ?? 0),
        ];
    }

    /**
     * @return array{status: string, failures: int, cooldown_ms: int}
     */
    public function recordOutcome(
        string $endpointId,
        bool $success,
        int $failureThreshold = 5,
        int $cooldownMs = 30000,
        int $ttlSec = 3600,
    ): array {
        $cbKey = sprintf('wh:%s:v1:cb:{%s}:state', $this->env, $endpointId);
        $nowMs = (string) (int) (microtime(true) * 1000);

        $raw = $this->evalShaWithFallback(
            $this->recordSha,
            $this->luaDir . '/record_outcome.lua',
            [$cbKey],
            [
                $success ? '1' : '0',
                $nowMs,
                (string) $failureThreshold,
                (string) $cooldownMs,
                (string) $ttlSec,
            ],
        );

        return [
            'status'      => (string) ($raw[0] ?? 'closed'),
            'failures'    => (int) ($raw[1] ?? 0),
            'cooldown_ms' => (int) ($raw[2] ?? 0),
        ];
    }

    public function releaseLock(string $deliveryId, string $token): bool
    {
        $key = sprintf('wh:%s:v1:lock:delivery:%s', $this->env, $deliveryId);
        $raw = $this->evalShaWithFallback(
            $this->releaseSha,
            $this->luaDir . '/release_lock.lua',
            [$key],
            [$token],
        );

        return (int) ($raw ?? 0) === 1;
    }

    /**
     * @param list<string> $keys
     * @param list<string> $args
     */
    private function evalShaWithFallback(string &$sha, string $luaPath, array $keys, array $args): mixed
    {
        $numKeys = count($keys);
        try {
            return $this->redis->evalsha($sha, $numKeys, ...$keys, ...$args);
        } catch (\Throwable $e) {
            if (!str_contains($e->getMessage(), 'NOSCRIPT')) {
                throw $e;
            }
            $lua = (string) file_get_contents($luaPath);
            $sha = (string) $this->redis->script('LOAD', $lua);
            return $this->redis->evalsha($sha, $numKeys, ...$keys, ...$args);
        }
    }
}

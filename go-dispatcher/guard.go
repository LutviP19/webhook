package main

import (
	"context"
	_ "embed"
	"fmt"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
)

//go:embed redis-lua/check_dispatch.lua
var checkDispatchLua string

//go:embed redis-lua/record_outcome.lua
var recordOutcomeLua string

//go:embed redis-lua/release_lock.lua
var releaseLockLua string

type Guard struct {
	rdb           *redis.Client
	checkScript   *redis.Script
	recordScript  *redis.Script
	releaseScript *redis.Script
	env           string
}

type DispatchDecision struct {
	Allowed bool
	Reason  string
	Value   int64
}

func NewGuard(rdb *redis.Client, env string) *Guard {
	return &Guard{
		rdb:           rdb,
		checkScript:   redis.NewScript(checkDispatchLua),
		recordScript:  redis.NewScript(recordOutcomeLua),
		releaseScript: redis.NewScript(releaseLockLua),
		env:           env,
	}
}

func (g *Guard) cbKey(endpointID string) string {
	return fmt.Sprintf("wh:%s:v1:cb:{%s}:state", g.env, endpointID)
}

func (g *Guard) rlKey(endpointID string) string {
	return fmt.Sprintf("wh:%s:v1:rl:{%s}:sec", g.env, endpointID)
}

func (g *Guard) lockKey(deliveryID string) string {
	return fmt.Sprintf("wh:%s:v1:lock:delivery:%s", g.env, deliveryID)
}

func (g *Guard) AllowDispatch(ctx context.Context, endpointID string, limitRPS int) (DispatchDecision, error) {
	nowMs := time.Now().UnixMilli()

	res, err := g.checkScript.Run(
		ctx,
		g.rdb,
		[]string{g.cbKey(endpointID), g.rlKey(endpointID)},
		nowMs,
		limitRPS,
		1,
	).Result()
	if err != nil {
		return DispatchDecision{}, err
	}

	arr, ok := res.([]any)
	if !ok || len(arr) < 3 {
		return DispatchDecision{}, fmt.Errorf("unexpected lua result: %#v", res)
	}

	allowed, _ := toInt64(arr[0])
	reason, _ := arr[1].(string)
	val, _ := toInt64(arr[2])

	return DispatchDecision{
		Allowed: allowed == 1,
		Reason:  reason,
		Value:   val,
	}, nil
}

func (g *Guard) RecordOutcome(
	ctx context.Context,
	endpointID string,
	success bool,
	failureThreshold int,
	cooldown time.Duration,
) (status string, failures int64, err error) {
	nowMs := time.Now().UnixMilli()
	okFlag := "0"
	if success {
		okFlag = "1"
	}

	cooldownMs := cooldown.Milliseconds()
	if cooldownMs < 0 {
		cooldownMs = 0
	}

	ttlSec := int64(3600)
	if minTTL := (cooldownMs / 1000) + 60; minTTL > ttlSec {
		ttlSec = minTTL
	}

	res, err := g.recordScript.Run(
		ctx,
		g.rdb,
		[]string{g.cbKey(endpointID)},
		okFlag,
		nowMs,
		failureThreshold,
		cooldownMs,
		ttlSec,
	).Result()
	if err != nil {
		return "", 0, err
	}

	items, ok := res.([]any)
	if !ok || len(items) < 2 {
		return "", 0, fmt.Errorf("unexpected lua result: %#v", res)
	}

	state, _ := items[0].(string)
	switch v := items[1].(type) {
	case int64:
		failures = v
	case string:
		n, convErr := strconv.ParseInt(v, 10, 64)
		if convErr != nil {
			return "", 0, fmt.Errorf("invalid failures count %q: %w", v, convErr)
		}
		failures = n
	default:
		return "", 0, fmt.Errorf("unexpected failures type: %T", items[1])
	}

	return state, failures, nil
}

func (g *Guard) AcquireDeliveryLock(ctx context.Context, deliveryID, token string, ttl time.Duration) (bool, error) {
	return g.rdb.SetNX(ctx, g.lockKey(deliveryID), token, ttl).Result()
}

func (g *Guard) ReleaseDeliveryLock(ctx context.Context, deliveryID, token string) error {
	_, err := g.releaseScript.Run(ctx, g.rdb, []string{g.lockKey(deliveryID)}, token).Result()
	return err
}

func toInt64(v any) (int64, error) {
	switch x := v.(type) {
	case int64:
		return x, nil
	case int:
		return int64(x), nil
	case string:
		return strconv.ParseInt(x, 10, 64)
	default:
		return 0, fmt.Errorf("cannot convert %T to int64", v)
	}
}

package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"common_lib/redis"

	goredis "github.com/redis/go-redis/v9"
	"go.uber.org/zap"
)

// updateContactScript 는 Redis에 대상 키가 존재하고 UserAgent 또는 IPAddress가 변경된 경우에만 업데이트하는 Lua 스크립트입니다.
// 반환값: {changed(0|1), currentState, finalIP}
var updateContactScript = goredis.NewScript(`
if redis.call('EXISTS', KEYS[1]) == 0 then
    return {0, '', ''}
end

local curState = redis.call('HGET', KEYS[1], 'state') or ''
local curIP    = redis.call('HGET', KEYS[1], 'ip_address') or ''
local curUA    = redis.call('HGET', KEYS[1], 'user_agent') or ''

local nextUA = ARGV[1]
local nextIP = ARGV[2]
if nextIP == '' then
    nextIP = curIP
end

if curUA == nextUA and curIP == nextIP then
    return {0, curState, curIP}
end

if ARGV[2] ~= '' then
    redis.call('HSET', KEYS[1], 'user_agent', nextUA, 'ip_address', nextIP)
else
    redis.call('HSET', KEYS[1], 'user_agent', nextUA)
end

return {1, curState, nextIP}
`)

// updateReachablePreserveUAScript 는 state와 ip_address를 갱신하면서 기존 user_agent를 원자적으로 보존하고 반환합니다.
var updateReachablePreserveUAScript = goredis.NewScript(`
local curUA = redis.call('HGET', KEYS[1], 'user_agent') or ''
redis.call('HSET', KEYS[1],
    'state', ARGV[1],
    'ip_address', ARGV[2],
    'user_agent', curUA)
return curUA
`)

// syncDeviceStateIfChangedScript 는 Redis의 현재 DeviceState Hash 값과 비교하여 변경된 경우에만 저장합니다.
// ARGV[5] == '1'(전체 동기화 시 활성 통화인데 로컬 채널 메타가 없는 경우)이면 기존 Redis의 활성 통화 메타정보를 보존합니다.
// 반환값: {changed(0|1), finalClass, finalNum, finalName}
var syncDeviceStateIfChangedScript = goredis.NewScript(`
local curState = redis.call('HGET', KEYS[1], 'state')
local curClass = redis.call('HGET', KEYS[1], 'call_class')
local curNum   = redis.call('HGET', KEYS[1], 'connected_line_num')
local curName  = redis.call('HGET', KEYS[1], 'connected_line_name')

local nextState    = ARGV[1]
local nextClass    = ARGV[2]
local nextNum      = ARGV[3]
local nextName     = ARGV[4]
local preserveMeta = ARGV[5]

if preserveMeta == '1' and curState and curState ~= '' and curState ~= 'Idle' and curState ~= 'Unavailable' and curState ~= 'Unknown' then
    if curClass and curClass ~= '' then
        nextClass = curClass
    end
    if curNum then
        nextNum = curNum
    end
    if curName then
        nextName = curName
    end
end

if curState == nextState and curClass == nextClass and curNum == nextNum and curName == nextName then
    return {0, nextClass, nextNum, nextName}
end

redis.call('HSET', KEYS[1],
    'state', nextState,
    'call_class', nextClass,
    'connected_line_num', nextNum,
    'connected_line_name', nextName)
return {1, nextClass, nextNum, nextName}
`)

// syncReachableStateIfChangedScript 는 Redis의 현재 Reachability Hash 값과 비교하여 변경된 경우에만 저장합니다.
// ARGV[3](user_agent)이 비어 있으면 UserAgent를 알 수 없다는 뜻이므로 기존 값을 보존합니다. (일시적 조회 실패로 빈 값을 덮어쓰지 않기 위함)
// 실제로 상태가 변경된 경우 1, 변경되지 않은 경우 0을 반환합니다.
var syncReachableStateIfChangedScript = goredis.NewScript(`
local curState = redis.call('HGET', KEYS[1], 'state')
local curIP    = redis.call('HGET', KEYS[1], 'ip_address')
local curUA    = redis.call('HGET', KEYS[1], 'user_agent')

local nextUA = ARGV[3]
if nextUA == '' and curUA then
    nextUA = curUA
end

if curState == ARGV[1] and curIP == ARGV[2] and curUA == nextUA then
    return 0
end

redis.call('HSET', KEYS[1],
    'state', ARGV[1],
    'ip_address', ARGV[2],
    'user_agent', nextUA)
return 1
`)

// redisStore 는 단말 상태/도달성/Contact 정보의 Redis 저장, 삭제 및 Pub/Sub 발행을 담당합니다.
// 락 순서 불변식: syncEndpointsChunk는 writeMu를 보유한 상태에서 콜백을 통해 stateTracker.mu를 획득할 수 있습니다.
// 따라서 stateTracker.mu를 보유한 상태에서 redisStore 메서드를 호출하는 역방향 락 획득은 금지합니다.
type redisStore struct {
	client  *redis.RedisClient
	writeMu sync.Mutex
	now     func() time.Time
}

func newRedisStore(client *redis.RedisClient, now func() time.Time) *redisStore {
	return &redisStore{
		client: client,
		now:    now,
	}
}

// syncDeviceStateIfChanged Redis의 현재 값과 비교해 변경된 경우에만 저장하고 이벤트를 발행합니다.
func (r *redisStore) syncDeviceStateIfChanged(ctx context.Context, exten string, snap deviceStateSnapshot) {
	key := deviceStateKey(exten)
	preserveFlag := "0"
	if snap.preserveMeta {
		preserveFlag = "1"
	}

	r.writeMu.Lock()
	cmd := syncDeviceStateIfChangedScript.Run(ctx, r.client, []string{key},
		string(snap.state),
		snap.callClass,
		snap.connectedLineNum,
		snap.connectedLineName,
		preserveFlag)
	changed, finalClass, finalNum, finalName, err := parseDeviceStateScriptResult(cmd)
	r.writeMu.Unlock()
	if err != nil {
		zap.S().Errorf("[Redis] DeviceState 비교-설정 실패 (Exten: %s, State: %s): %v", exten, snap.state, err)
		return
	}

	if !changed {
		return
	}

	event := DeviceStateChangeEvent{
		EventType:         "DeviceState",
		CallClass:         finalClass,
		Exten:             exten,
		State:             string(snap.state),
		ConnectedLineNum:  finalNum,
		ConnectedLineName: finalName,
		Timestamp:         r.now().Local().Format(time.RFC3339),
	}

	r.publishEvent(ctx, redisChannelDeviceState, "DeviceState", event)
}

// updateReachableState Redis에 네트워크 상태를 원자적으로 저장(기존 user_agent 보존)하고 이벤트를 발행합니다.
func (r *redisStore) updateReachableState(ctx context.Context, exten string, state ReachableState, ipaddr string) string {
	key := reachabilityKey(exten)

	r.writeMu.Lock()
	curUA, err := updateReachablePreserveUAScript.Run(ctx, r.client, []string{key}, string(state), ipaddr).Text()
	r.writeMu.Unlock()
	if err != nil {
		zap.S().Errorf("[Redis] ReachableState 저장 실패 (Exten: %s, State: %s): %v", exten, state, err)
		return ""
	}

	event := ReachableStateChangeEvent{
		EventType: "ReachableState",
		Exten:     exten,
		State:     string(state),
		IPAddress: ipaddr,
		UserAgent: curUA,
		Timestamp: r.now().Local().Format(time.RFC3339),
	}

	r.publishEvent(ctx, redisChannelReachableState, "ReachableState", event)

	return curUA
}

// updateContactDetail 단건 Contact의 UserAgent/IP를 조건부 갱신하고 변경 시 이벤트를 발행합니다.
func (r *redisStore) updateContactDetail(ctx context.Context, endpoint string, userAgent string, ip string) {
	reachKey := reachabilityKey(endpoint)

	r.writeMu.Lock()
	cmd := updateContactScript.Run(ctx, r.client, []string{reachKey}, userAgent, ip)
	changed, curState, finalIP, err := parseContactUpdateScriptResult(cmd)
	r.writeMu.Unlock()
	if err != nil {
		zap.S().Errorf("[Redis] ContactStatusDetail 업데이트 실패 (Exten: %s): %v", endpoint, err)
		return
	}

	if !changed {
		zap.S().Debugf("[ContactStatusDetail] 변경 사항 없음: %s (IP=%s, UA=%s)", endpoint, finalIP, userAgent)
		return
	}

	zap.S().Infof("[ContactStatusDetail] UserAgent 갱신: %s (State=%s, IP=%s, UA=%s)", endpoint, curState, finalIP, userAgent)

	event := ReachableStateChangeEvent{
		EventType: "ReachableState",
		Exten:     endpoint,
		State:     curState,
		IPAddress: finalIP,
		UserAgent: userAgent,
		Timestamp: r.now().Local().Format(time.RFC3339),
	}

	r.publishEvent(ctx, redisChannelReachableState, "ReachableState", event)
}

// fetchExistingUserAgents 기존 Redis에 저장된 UserAgent를 Pipeline으로 일괄 조회합니다(유실 방지).
func (r *redisStore) fetchExistingUserAgents(ctx context.Context, devices []string) map[string]string {
	existingUAs := make(map[string]string, len(devices))

	for i := 0; i < len(devices); i += redisBatchSize {
		chunk := devices[i:min(i+redisBatchSize, len(devices))]

		pipe := r.client.Pipeline()
		cmds := make(map[string]*goredis.StringCmd, len(chunk))
		for _, dev := range chunk {
			cmds[dev] = pipe.HGet(ctx, reachabilityKey(dev), "user_agent")
		}

		_, _ = pipe.Exec(ctx) // 개별 명령 결과로 판단합니다. (키 미존재 redis.Nil은 정상)

		var failed int

		for dev, cmd := range cmds {
			val, err := cmd.Result()

			switch {
			case err == nil && val != "":
				existingUAs[dev] = val
			case err != nil && !errors.Is(err, goredis.Nil):
				failed++
			}
		}

		if failed > 0 {
			zap.S().Warnf("[Redis] 기존 UserAgent 조회에 실패한 단말이 %d개 있습니다. 해당 단말의 UserAgent는 덮어쓰지 않고 보존합니다.", failed)
		}
	}

	return existingUAs
}

// syncEndpointsBatch EndpointList 버퍼를 Pipeline 배치로 Redis에 반영하고 변경된 항목만 Pub/Sub 발행합니다.
func (r *redisStore) syncEndpointsBatch(
	ctx context.Context,
	buffer map[string]EndpointData,
	resolveDevice func(exten string, state DeviceState) (deviceStateSnapshot, bool),
	shouldSyncReach func(exten string) bool,
) {
	if err := syncDeviceStateIfChangedScript.Load(ctx, r.client).Err(); err != nil {
		zap.S().Errorf("[Redis] DeviceState 비교-설정 스크립트 로드 실패: %v", err)
		return
	}

	if err := syncReachableStateIfChangedScript.Load(ctx, r.client).Err(); err != nil {
		zap.S().Errorf("[Redis] ReachableState 비교-설정 스크립트 로드 실패: %v", err)
		return
	}

	devices := make([]string, 0, len(buffer))
	for d := range buffer {
		devices = append(devices, d)
	}

	existingUAs := r.fetchExistingUserAgents(ctx, devices)
	nowKST := r.now().Local().Format(time.RFC3339)

	for i := 0; i < len(devices); i += redisBatchSize {
		chunk := devices[i:min(i+redisBatchSize, len(devices))]
		r.syncEndpointsChunk(ctx, chunk, buffer, existingUAs, nowKST, resolveDevice, shouldSyncReach)
	}
}

type pendingDevSync struct {
	exten string
	snap  deviceStateSnapshot
	cmd   *goredis.Cmd
}

type pendingReachSync struct {
	exten string
	state ReachableState
	ip    string
	ua    string
	cmd   *goredis.Cmd
}

func (r *redisStore) syncEndpointsChunk(
	ctx context.Context,
	chunk []string,
	buffer map[string]EndpointData,
	existingUAs map[string]string,
	nowKST string,
	resolveDevice func(exten string, state DeviceState) (deviceStateSnapshot, bool),
	shouldSyncReach func(exten string) bool,
) {
	r.writeMu.Lock()

	pipe := r.client.Pipeline()
	devPending := make([]pendingDevSync, 0, len(chunk))
	reachPending := make([]pendingReachSync, 0, len(chunk))

	for _, dev := range chunk {
		data := buffer[dev]
		ua := data.UserAgent
		if ua == "" {
			ua = existingUAs[dev]
		}

		if snap, ok := resolveDevice(dev, data.DeviceState); ok {
			preserveFlag := "0"
			if snap.preserveMeta {
				preserveFlag = "1"
			}

			cmd := syncDeviceStateIfChangedScript.EvalSha(ctx, pipe, []string{deviceStateKey(dev)},
				string(snap.state),
				snap.callClass,
				snap.connectedLineNum,
				snap.connectedLineName,
				preserveFlag)
			devPending = append(devPending, pendingDevSync{
				exten: dev,
				snap:  snap,
				cmd:   cmd,
			})
		}

		if shouldSyncReach(dev) {
			reachCmd := syncReachableStateIfChangedScript.EvalSha(ctx, pipe, []string{reachabilityKey(dev)},
				string(data.ReachableState),
				data.IPAddress,
				ua)
			reachPending = append(reachPending, pendingReachSync{
				exten: dev,
				state: data.ReachableState,
				ip:    data.IPAddress,
				ua:    ua,
				cmd:   reachCmd,
			})
		}
	}

	_, execErr := pipe.Exec(ctx)
	r.writeMu.Unlock()

	if execErr != nil {
		zap.S().Errorf("[Redis] 단말 상태 Pipeline 업데이트 실패: %v", execErr)
		return
	}

	r.publishEndpointChunkEvents(ctx, devPending, reachPending, nowKST)
}

func (r *redisStore) publishEndpointChunkEvents(
	ctx context.Context,
	devPending []pendingDevSync,
	reachPending []pendingReachSync,
	nowKST string,
) {
	pubPipe := r.client.Pipeline()
	pubCount := 0

	for _, item := range devPending {
		changed, finalClass, finalNum, finalName, err := parseDeviceStateScriptResult(item.cmd)
		if err != nil {
			zap.S().Errorf("[Redis] DeviceState 스크립트 결과 파싱 실패 (Exten: %s): %v", item.exten, err)
			continue
		}

		if !changed {
			continue
		}

		devEvent := DeviceStateChangeEvent{
			EventType:         "DeviceState",
			CallClass:         finalClass,
			Exten:             item.exten,
			State:             string(item.snap.state),
			ConnectedLineNum:  finalNum,
			ConnectedLineName: finalName,
			Timestamp:         nowKST,
		}
		devPayload, err := json.Marshal(devEvent)
		if err != nil {
			zap.S().Errorf("[Redis] DeviceState 이벤트 직렬화 실패 (Exten: %s): %v", item.exten, err)
			continue
		}

		pubPipe.Publish(ctx, redisChannelDeviceState, devPayload)
		pubCount++
	}

	for _, item := range reachPending {
		changed, err := item.cmd.Int()
		if err != nil {
			zap.S().Errorf("[Redis] ReachableState 스크립트 결과 파싱 실패 (Exten: %s): %v", item.exten, err)
			continue
		}

		if changed == 0 {
			continue
		}

		reachEvent := ReachableStateChangeEvent{
			EventType: "ReachableState",
			Exten:     item.exten,
			State:     string(item.state),
			IPAddress: item.ip,
			UserAgent: item.ua,
			Timestamp: nowKST,
		}
		reachPayload, err := json.Marshal(reachEvent)
		if err != nil {
			zap.S().Errorf("[Redis] ReachableState 이벤트 직렬화 실패 (Exten: %s): %v", item.exten, err)
			continue
		}

		pubPipe.Publish(ctx, redisChannelReachableState, reachPayload)
		pubCount++
	}

	if pubCount > 0 {
		if _, err := pubPipe.Exec(ctx); err != nil {
			zap.S().Errorf("[Redis] 단말 상태 변경 이벤트 Pipeline 발행 실패: %v", err)
		}
	}
}

// syncContactsBatch 수집된 Contact 목록을 Pipeline으로 Redis에 일괄 반영하고 변경된 건수를 반환합니다.
func (r *redisStore) syncContactsBatch(ctx context.Context, contacts []ContactItem) int {
	// 파이프라인 내에서는 Script.Run의 NOSCRIPT 폴백이 동작하지 않으므로, 사전에 스크립트를 Redis에 로드합니다.
	if err := updateContactScript.Load(ctx, r.client).Err(); err != nil {
		zap.S().Errorf("[Redis] Contact 업데이트 스크립트 로드 실패: %v", err)
		return 0
	}

	nowKST := r.now().Local().Format(time.RFC3339)
	updatedCount := 0

	for i := 0; i < len(contacts); i += redisBatchSize {
		chunk := contacts[i:min(i+redisBatchSize, len(contacts))]
		updatedCount += r.syncContactsChunk(ctx, chunk, nowKST)
	}

	return updatedCount
}

type pendingContactUpdate struct {
	item ContactItem
	cmd  *goredis.Cmd
}

func (r *redisStore) syncContactsChunk(ctx context.Context, chunk []ContactItem, nowKST string) int {
	r.writeMu.Lock()
	pipe := r.client.Pipeline()
	pending := make([]pendingContactUpdate, 0, len(chunk))

	for _, item := range chunk {
		cmd := updateContactScript.EvalSha(ctx, pipe, []string{reachabilityKey(item.Endpoint)}, item.UserAgent, item.IPAddress)
		pending = append(pending, pendingContactUpdate{
			item: item,
			cmd:  cmd,
		})
	}

	_, execErr := pipe.Exec(ctx)
	r.writeMu.Unlock()
	if execErr != nil {
		zap.S().Errorf("[Redis] ContactList Pipeline 업데이트 실패: %v", execErr)
		return 0
	}

	pubPipe := r.client.Pipeline()
	pubCount := 0
	updatedCount := 0

	for _, entry := range pending {
		changed, curState, finalIP, err := parseContactUpdateScriptResult(entry.cmd)
		if err != nil {
			zap.S().Errorf("[Redis] Contact 업데이트 스크립트 결과 파싱 실패 (Exten: %s): %v", entry.item.Endpoint, err)
			continue
		}

		if !changed {
			continue
		}

		updatedCount++
		reachEvent := ReachableStateChangeEvent{
			EventType: "ReachableState",
			Exten:     entry.item.Endpoint,
			State:     curState,
			IPAddress: finalIP,
			UserAgent: entry.item.UserAgent,
			Timestamp: nowKST,
		}
		reachPayload, err := json.Marshal(reachEvent)
		if err != nil {
			zap.S().Errorf("[Redis] ReachableState 이벤트 직렬화 실패 (Exten: %s): %v", entry.item.Endpoint, err)
			continue
		}

		pubPipe.Publish(ctx, redisChannelReachableState, reachPayload)
		pubCount++
	}

	if pubCount > 0 {
		if _, err := pubPipe.Exec(ctx); err != nil {
			zap.S().Errorf("[Redis] Contact 변경 이벤트 Pipeline 발행 실패: %v", err)
		}
	}

	return updatedCount
}

// cleanupDeletedEndpoints Asterisk에서 삭제된 단말을 SCAN 커서로 안전하게 감지하여 Redis에서 일괄 제거합니다.
func (r *redisStore) cleanupDeletedEndpoints(ctx context.Context, currentEndpoints map[string]struct{}) {
	deletedExtens := make(map[string]struct{})

	// KEYS 대신 SCAN 커서를 사용하여 Redis 블로킹(Stop-the-World) 방지
	iter := r.client.Scan(ctx, 0, redisKeyExtenPattern, redisBatchSize).Iterator()
	for iter.Next(ctx) {
		key := iter.Val()
		parts := strings.Split(key, ":")
		if len(parts) >= 3 && parts[0] == "asterisk" && parts[1] == "exten" {
			exten := parts[2]
			if _, exists := currentEndpoints[exten]; !exists {
				deletedExtens[exten] = struct{}{}
			}
		}
	}

	if err := iter.Err(); err != nil {
		zap.S().Errorf("[Redis] 삭제 단말 정리 중 SCAN 실패: %v", err)
		return
	}

	if len(deletedExtens) == 0 {
		return
	}

	keysToDelete := make([]string, 0, len(deletedExtens)*2)
	for exten := range deletedExtens {
		zap.S().Debugf("[SyncService] 삭제된 단말 발견: exten=%s", exten)
		keysToDelete = append(keysToDelete, deviceStateKey(exten), reachabilityKey(exten))
	}

	for i := 0; i < len(keysToDelete); i += redisBatchSize {
		chunk := keysToDelete[i:min(i+redisBatchSize, len(keysToDelete))]
		if err := r.client.Del(ctx, chunk...).Err(); err != nil {
			zap.S().Errorf("[Redis] 삭제된 단말의 키 제거 실패: %v", err)
		}
	}

	zap.S().Infof("[SyncService] Redis에서 삭제된 단말 %d개(키 %d개)를 제거했습니다.", len(deletedExtens), len(keysToDelete))
}

// publishEvent 이벤트를 직렬화하여 지정된 채널에 발행합니다.
func (r *redisStore) publishEvent(ctx context.Context, channel string, eventName string, event any) {
	payload, err := json.Marshal(event)
	if err != nil {
		zap.S().Errorf("[Redis] %s 이벤트 직렬화 실패: %v", eventName, err)
		return
	}

	if err := r.client.Publish(ctx, channel, payload).Err(); err != nil {
		zap.S().Errorf("[Redis] %s 이벤트 발행 실패 (Channel: %s): %v", eventName, channel, err)
	}
}

func parseDeviceStateScriptResult(cmd *goredis.Cmd) (bool, string, string, string, error) {
	res, err := cmd.Result()
	if err != nil {
		return false, "", "", "", err
	}

	arr, ok := res.([]any)
	if !ok || len(arr) < 4 {
		return false, "", "", "", fmt.Errorf("예상하지 못한 Lua 반환 형식: %T", res)
	}

	changedVal, ok := arr[0].(int64)
	if !ok {
		return false, "", "", "", fmt.Errorf("예상하지 못한 changed 타입: %T", arr[0])
	}

	classStr, _ := arr[1].(string)
	numStr, _ := arr[2].(string)
	nameStr, _ := arr[3].(string)

	return changedVal == 1, classStr, numStr, nameStr, nil
}

func parseContactUpdateScriptResult(cmd *goredis.Cmd) (bool, string, string, error) {
	res, err := cmd.Result()
	if err != nil {
		return false, "", "", err
	}

	arr, ok := res.([]any)
	if !ok || len(arr) < 3 {
		return false, "", "", fmt.Errorf("예상하지 못한 Lua 반환 형식: %T", res)
	}

	changedVal, ok := arr[0].(int64)
	if !ok {
		return false, "", "", fmt.Errorf("예상하지 못한 changed 타입: %T", arr[0])
	}

	stateStr, _ := arr[1].(string)
	ipStr, _ := arr[2].(string)

	return changedVal == 1, stateStr, ipStr, nil
}

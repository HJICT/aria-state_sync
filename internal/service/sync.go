package service

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	ami "common_lib/asterisk"
	"common_lib/logger"
	"common_lib/redis"

	goredis "github.com/redis/go-redis/v9"
	"go.uber.org/zap"
)

// DeviceState 는 시스템 내부에서 관리하는 장치 상태 표준 타입입니다.
type DeviceState string

const (
	DeviceStateIdle        DeviceState = "Idle"
	DeviceStateUse         DeviceState = "Use"
	DeviceStateBusy        DeviceState = "Busy"
	DeviceStateRinging     DeviceState = "Ringing"
	DeviceStateRingUse     DeviceState = "RingUse"
	DeviceStateHold        DeviceState = "Hold"
	DeviceStateUnavailable DeviceState = "Unavailable"
	DeviceStateUnknown     DeviceState = "Unknown"
)

// ReachableState 는 시스템 내부에서 관리하는 네트워크(장치) 상태 표준 타입입니다.
type ReachableState string

const (
	ReachableStateAvailable   ReachableState = "Reachable"
	ReachableStateUnavailable ReachableState = "Unreachable"
	ReachableStateUnknown     ReachableState = "Unknown"
)

// Asterisk AMI ChannelState 정수값 (https://docs.asterisk.org/Asterisk_20_Documentation/API_Documentation/AMI_Events/Newstate/)
const (
	chanStateRing    = 4 // Ring
	chanStateRinging = 5 // Ringing
	chanStateUp      = 6 // Up
	chanStateBusy    = 7 // Busy
)

const (
	staleChannelGracePeriod   = 2 * time.Second
	contactSyncCoalesceDelay  = 1 * time.Second
	contactSyncBatchThreshold = 20
	contactListTimeout        = 5 * time.Second
	amiActionTimeout          = 5 * time.Second
)

var (
	sipIPv4Regex      = regexp.MustCompile(`sip:(?:[^@]+@)?((?:(?:25[0-5]|2[0-4][0-9]|[01]?[0-9][0-9]?)\.){3}(?:25[0-5]|2[0-4][0-9]|[01]?[0-9][0-9]?))`)
	pjsipChannelRegex = regexp.MustCompile(`^PJSIP/(.+)-[0-9a-fA-F]{8}$`)
)

// StateChangeEvent 는 Redis Pub/Sub을 통해 전송되는 상태 변경 이벤트 데이터 구조입니다.
type DeviceStateChangeEvent struct {
	EventType         string `json:"event_type"`
	CallClass         string `json:"class"`
	Exten             string `json:"exten"`
	State             string `json:"state"`
	ConnectedLineNum  string `json:"connected_line_num"`
	ConnectedLineName string `json:"connected_line_name"`
	Timestamp         string `json:"timestamp"`
}

type ReachableStateChangeEvent struct {
	EventType string `json:"event_type"`
	Exten     string `json:"exten"`
	State     string `json:"state"`
	IPAddress string `json:"ip_address"`
	UserAgent string `json:"user_agent"`
	Timestamp string `json:"timestamp"`
}

// ContactItem 은 ContactList 이벤트 버퍼링을 위한 데이터 구조입니다.
type ContactItem struct {
	Endpoint  string
	UserAgent string
	IPAddress string
}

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
// 실제로 상태가 변경된 경우 1, 변경되지 않은 경우 0을 반환합니다.
var syncReachableStateIfChangedScript = goredis.NewScript(`
local curState = redis.call('HGET', KEYS[1], 'state')
local curIP    = redis.call('HGET', KEYS[1], 'ip_address')
local curUA    = redis.call('HGET', KEYS[1], 'user_agent')

if curState == ARGV[1] and curIP == ARGV[2] and curUA == ARGV[3] then
    return 0
end

redis.call('HSET', KEYS[1],
    'state', ARGV[1],
    'ip_address', ARGV[2],
    'user_agent', ARGV[3])
return 1
`)

// chanMeta 는 내선별 활성 채널의 상대방/보류 메타정보를 보관합니다.
type chanMeta struct {
	exten     string
	uniqueid  string
	cidNum    string
	cidName   string
	chanState int
	onHold    bool
	updated   time.Time
}

// extenView 는 내선 단말의 최신 Asterisk 집계 상태와 활성 채널 메타 집합을 관리합니다.
type extenView struct {
	devState      DeviceState
	lastDSCAt     time.Time
	lastContactAt time.Time
	chans         map[string]*chanMeta
}

// deviceStateSnapshot 은 Redis 저장 및 Pub/Sub 발행에 사용되는 단말 상태 스냅샷입니다.
type deviceStateSnapshot struct {
	state             DeviceState
	callClass         string
	connectedLineNum  string
	connectedLineName string
	preserveMeta      bool
}

// EndpointData 는 Redis 업데이트 전 버퍼링을 위한 데이터 구조입니다.
type EndpointData struct {
	DeviceState    DeviceState
	ReachableState ReachableState
	IPAddress      string
	UserAgent      string
}

// SyncService Asterisk의 상태 정보를 Redis로 동기화하는 비즈니스 로직을 담당합니다.
type SyncService struct {
	ami          *ami.AmiClient
	redis        *redis.RedisClient
	syncInterval time.Duration

	bufferMu             sync.Mutex
	endpointBuffer       map[string]EndpointData
	bufferTimer          *time.Timer
	expectedItems        int
	contactsRequested    bool
	contactsResyncNeeded bool

	contactSyncTimer        *time.Timer
	pendingContactEndpoints map[string]struct{}
	contactMu               sync.Mutex
	contactBuffer           map[string]ContactItem
	contactBufferTimer      *time.Timer
	contactExpected         int
	contactReceived         int

	stateMu        sync.Mutex
	redisWriteMu   sync.Mutex
	views          map[string]*extenView
	chanIndex      map[string]string
	knownEndpoints map[string]struct{}
	syncStartedAt  time.Time
	nowFunc        func() time.Time
}

// NewSyncService 새로운 SyncService 인스턴스를 생성합니다.
func NewSyncService(ami *ami.AmiClient, redis *redis.RedisClient, syncInterval time.Duration) *SyncService {
	if syncInterval <= 0 {
		syncInterval = time.Hour
	}

	return &SyncService{
		ami:                     ami,
		redis:                   redis,
		syncInterval:            syncInterval,
		endpointBuffer:          make(map[string]EndpointData),
		pendingContactEndpoints: make(map[string]struct{}),
		contactBuffer:           make(map[string]ContactItem),
		views:                   make(map[string]*extenView),
		chanIndex:               make(map[string]string),
		knownEndpoints:          make(map[string]struct{}),
		nowFunc:                 time.Now,
	}
}

// Start AMI 이벤트를 구독하고 Redis 동기화 로직을 실행합니다.
func (s *SyncService) Start(ctx context.Context) {
	zap.S().Info("[SyncService] Asterisk-Redis 상태 동기화 서비스를 시작합니다.")

	// EndpointList 이벤트 처리 (초기 및 주기 상태 정보 조회)
	s.ami.SubscribeEvent("EndpointList", func(msg ami.Message) {
		s.handlerEndpointList(ctx, msg)
	})

	// EndpointListComplete 이벤트 처리 (Endpoint 상태 정보 조회 완료)
	s.ami.SubscribeEvent("EndpointListComplete", func(msg ami.Message) {
		s.handlerEndpointListComplete(ctx, msg)
	})

	// ContactList 이벤트 처리 (Contact 및 UserAgent 정보 수신)
	s.ami.SubscribeEvent("ContactList", func(msg ami.Message) {
		s.handlerContactList(ctx, msg)
	})

	// ContactListComplete 이벤트 처리 (Contact 정보 조회 완료)
	s.ami.SubscribeEvent("ContactListComplete", func(msg ami.Message) {
		s.handlerContactListComplete(ctx, msg)
	})

	// ContactStatusDetail 이벤트 처리 (단건 PJSIPShowEndpoint 조회 결과로 UserAgent 갱신)
	s.ami.SubscribeEvent("ContactStatusDetail", func(msg ami.Message) {
		s.handlerContactStatusDetail(ctx, msg)
	})

	// ContactStatus 이벤트 처리 (장치 상태 변경 감지)
	s.ami.SubscribeEvent("ContactStatus", func(msg ami.Message) {
		s.handlerContactStateChange(ctx, msg)
	})

	// DeviceStateChange 이벤트 처리 (Asterisk 집계 단말 상태 변경 감지)
	s.ami.SubscribeEvent("DeviceStateChange", func(msg ami.Message) {
		s.handlerDeviceStateChange(ctx, msg)
	})

	// Newchannel 이벤트 처리 (채널 생성 시 메타정보 초기화)
	s.ami.SubscribeEvent("Newchannel", func(msg ami.Message) {
		s.handlerNewChannel(ctx, msg)
	})

	// Newstate 이벤트 처리 (채널 통화 상태 및 상대방 정보 갱신)
	s.ami.SubscribeEvent("Newstate", func(msg ami.Message) {
		s.handlerNewStateChange(ctx, msg)
	})

	// NewConnectedLine 이벤트 처리 (통화 중 전환/COLP 상대방 정보 갱신)
	s.ami.SubscribeEvent("NewConnectedLine", func(msg ami.Message) {
		s.handlerNewConnectedLine(ctx, msg)
	})

	// Hold / Unhold 이벤트 처리 (채널 보류 상태 갱신)
	s.ami.SubscribeEvent("Hold", func(msg ami.Message) {
		s.handlerHoldChange(ctx, msg, true)
	})
	s.ami.SubscribeEvent("Unhold", func(msg ami.Message) {
		s.handlerHoldChange(ctx, msg, false)
	})

	// Rename 이벤트 처리 (Masquerade/Pickup 시 채널 내선 재매핑 및 Zombie 정리)
	s.ami.SubscribeEvent("Rename", func(msg ami.Message) {
		s.handlerRename(ctx, msg)
	})

	// Hangup 이벤트 처리 (종료 채널 메타 제거)
	s.ami.SubscribeEvent("Hangup", func(msg ami.Message) {
		s.handlerHangup(ctx, msg)
	})

	// AMI 재연결 시 초기 동기화 처리
	s.ami.SubscribeEvent("_ClientConnected", func(msg ami.Message) {
		zap.S().Info("[SyncService] AMI 연결됨. 전체 상태 동기화를 시작합니다.")
		s.triggerFullSync(ctx)
	})

	// 주기적 전체 동기화 타이머 고루틴 시작
	go s.startPeriodicSync(ctx)
}

// startPeriodicSync 설정된 주기마다 전체 동기화 및 삭제 단말 정리를 실행합니다.
func (s *SyncService) startPeriodicSync(ctx context.Context) {
	ticker := time.NewTicker(s.syncInterval)
	defer ticker.Stop()

	zap.S().Infof("[SyncService] 주기 동기화 타이머를 시작합니다. (주기: %v)", s.syncInterval)

	for {
		select {
		case <-ctx.Done():
			s.stopTimers()
			zap.S().Info("[SyncService] 주기 동기화 고루틴을 종료합니다.")
			return
		case <-ticker.C:
			zap.S().Infof("[SyncService] 동기화 주기(%v) 도달. 전체 동기화 및 삭제 단말 정리를 실행합니다.", s.syncInterval)
			s.triggerFullSync(ctx)
		}
	}
}

// stopTimers 서비스 종료 시 활성화된 내부 타이머를 모두 정리합니다.
func (s *SyncService) stopTimers() {
	s.bufferMu.Lock()
	if s.bufferTimer != nil {
		s.bufferTimer.Stop()
		s.bufferTimer = nil
	}

	if s.contactSyncTimer != nil {
		s.contactSyncTimer.Stop()
		s.contactSyncTimer = nil
	}

	s.bufferMu.Unlock()

	s.contactMu.Lock()
	if s.contactBufferTimer != nil {
		s.contactBufferTimer.Stop()
		s.contactBufferTimer = nil
	}

	s.contactMu.Unlock()
}

// checkActionResponse AMI 액션 응답이 Success가 아니면(예: 권한 부족, 잘못된 액션) 에러로 변환합니다.
// Action은 AMI가 Response: Error로 응답해도 err 없이 반환하므로 호출자가 직접 확인해야 합니다.
func checkActionResponse(resp ami.Message) error {
	if resp["Response"] == "Success" {
		return nil
	}
	return fmt.Errorf("AMI 응답 실패: Response=%q, Message=%q", resp["Response"], resp["Message"])
}

// triggerFullSync 전체 상태 동기화 요청(PJSIPShowEndpoints)을 전송합니다.
func (s *SyncService) triggerFullSync(ctx context.Context) {
	// 이전 동기화(재접속으로 중단된 경우 등)에서 남은 부분 데이터가 새 동기화와 섞이지 않도록 초기화합니다.
	s.bufferMu.Lock()
	s.endpointBuffer = make(map[string]EndpointData)
	s.expectedItems = 0
	if s.bufferTimer != nil {
		s.bufferTimer.Stop()
		s.bufferTimer = nil
	}

	s.bufferMu.Unlock()

	s.stateMu.Lock()
	s.syncStartedAt = s.now()
	s.stateMu.Unlock()

	zap.S().Info("[SyncService] 전체 동기화 요청(PJSIPShowEndpoints)을 전송합니다.")
	resp, err := s.ami.ActionContext(ctx, ami.Message{
		"Action": "PJSIPShowEndpoints",
	})
	if err == nil {
		err = checkActionResponse(resp)
	}
	if err != nil {
		zap.S().Errorf("[SyncService] PJSIPShowEndpoints 요청 실패: %v", err)
	}
}

// handlerEndpointList 장치의 초기 상태 정보 이벤트를 처리 합니다.
func (s *SyncService) handlerEndpointList(ctx context.Context, msg ami.Message) {
	device := msg["ObjectName"]
	state := msg["DeviceState"]
	conacts := msg["Contacts"]

	if device == "" || state == "" {
		zap.S().Warnf("[EndPointList] 이벤트에 사용 가능한 데이터가 없습니다. (ObjectName=%q, DeviceState=%q)", device, state)
		return
	}

	// IP주소 조회
	ipaddr := extractSipIPv4(conacts)

	// DeviceState 문자열을 표준 DeviceState 변환
	deviceState := parseDeviceState(state)

	// DeviceState의 상태값이 'DeviceStateUnavailable'이면 reachableState를 'ReachableStateUnavailable' 으로 설정
	reachableState := ReachableStateAvailable
	if deviceState == DeviceStateUnavailable {
		reachableState = ReachableStateUnavailable
	}

	s.bufferMu.Lock()
	// 버퍼에 데이터 저장
	data := s.endpointBuffer[device]
	data.DeviceState = deviceState
	data.ReachableState = reachableState
	if ipaddr != "" {
		data.IPAddress = ipaddr
	}
	s.endpointBuffer[device] = data
	bufLen, expected := len(s.endpointBuffer), s.expectedItems

	var shouldFlush bool
	if s.expectedItems > 0 && len(s.endpointBuffer) >= s.expectedItems {
		shouldFlush = true
	} else if s.bufferTimer == nil {
		// 첫 데이터 수신 시 5초 타이머 시작 (이벤트 누락 대비)
		s.bufferTimer = time.AfterFunc(5*time.Second, func() {
			zap.S().Warn("[SyncService] EndpointList 타임아웃(5초). 수신된 데이터까지만 업데이트합니다. (삭제 단말 정리는 건너뜁니다)")
			s.flushEndpointBuffer(ctx, false)
		})
	}
	s.bufferMu.Unlock()

	zap.S().Debugf("[EndPointList] 버퍼 저장: %s -> DeviceState=%s, Reachable=%s, IP=%s (버퍼: %d, 예상: %d)", device, deviceState, reachableState, ipaddr, bufLen, expected)

	if shouldFlush {
		// expectedItems를 모두 수신했으므로 완전한 목록입니다.
		s.flushEndpointBuffer(ctx, true)
	}
}

// handlerEndpointListComplete 장치 초기 상태 조회 완료 이벤트를 처리합니다.
func (s *SyncService) handlerEndpointListComplete(ctx context.Context, msg ami.Message) {

	listItemsStr := msg["ListItems"]
	zap.S().Debugf("[EndPointListComplete] 완료 이벤트 수신 (ListItems: %q)", listItemsStr)
	listItems, err := strconv.Atoi(listItemsStr)
	if err != nil {
		zap.S().Warnf("[EndPointListComplete] ListItems 파싱 실패: %v. 즉시 업데이트합니다. (삭제 단말 정리는 건너뜁니다)", err)
		s.flushEndpointBuffer(ctx, false)
		return
	}

	s.bufferMu.Lock()
	s.expectedItems = listItems
	shouldFlush := len(s.endpointBuffer) >= s.expectedItems
	currentCount := len(s.endpointBuffer)
	s.bufferMu.Unlock()

	if shouldFlush {
		s.flushEndpointBuffer(ctx, true)
	} else {
		zap.S().Debugf("[EndPointListComplete] 추가 데이터 대기 중 (예상: %d, 현재: %d)", listItems, currentCount)
	}
}

// flushEndpointBuffer EndpointList에서 조회된 단말 기준으로 Redis를 Pipeline으로 일괄 업데이트하고, 삭제된 단말을 제거한 뒤 ContactList 조회를 요청합니다.
// complete가 true일 때만 삭제된 단말을 정리합니다. 타임아웃 등으로 일부만 수신한 버퍼를 기준으로 정리하면
// 수신하지 못한 정상 단말의 키까지 삭제되기 때문입니다.
func (s *SyncService) flushEndpointBuffer(ctx context.Context, complete bool) {

	s.bufferMu.Lock()

	buffer := s.endpointBuffer
	s.endpointBuffer = make(map[string]EndpointData)
	s.expectedItems = 0

	if s.bufferTimer != nil {
		s.bufferTimer.Stop()
		s.bufferTimer = nil
	}

	s.bufferMu.Unlock()

	if len(buffer) == 0 {
		zap.S().Debug("[SyncService] 단말 버퍼가 비어 있어 업데이트를 건너뜁니다.")
		return
	}

	// 1. 알려진 엔드포인트 목록 갱신 및 Asterisk에서 삭제된 단말 제거
	s.updateKnownEndpoints(buffer, complete)

	if complete {
		s.cleanupDeletedEndpoints(ctx, buffer)
		s.pruneDeletedViews(buffer)
	} else {
		zap.S().Warn("[SyncService] 불완전한 단말 목록이므로 삭제된 단말 정리를 건너뜁니다.")
	}

	// 2. EndpointList에서 조회된 단말 기준으로 Redis 일괄 업데이트 (Pipeline 배치 처리)
	zap.S().Infof("[SyncService] Redis에 단말 %d개를 업데이트합니다. (Pipeline)", len(buffer))

	if err := syncDeviceStateIfChangedScript.Load(ctx, s.redis).Err(); err != nil {
		zap.S().Errorf("[Redis] DeviceState 비교-설정 스크립트 로드 실패: %v", err)
		return
	}

	if err := syncReachableStateIfChangedScript.Load(ctx, s.redis).Err(); err != nil {
		zap.S().Errorf("[Redis] ReachableState 비교-설정 스크립트 로드 실패: %v", err)
		return
	}

	devices := make([]string, 0, len(buffer))
	for d := range buffer {
		devices = append(devices, d)
	}

	const batchSize = 500

	// 2-1. 기존 Redis에 저장된 UserAgent를 Pipeline으로 일괄 조회 (유실 방지)
	existingUAs := make(map[string]string, len(buffer))
	for i := 0; i < len(devices); i += batchSize {
		end := i + batchSize
		if end > len(devices) {
			end = len(devices)
		}
		chunk := devices[i:end]

		pipe := s.redis.Pipeline()
		cmds := make(map[string]*goredis.StringCmd, len(chunk))
		for _, dev := range chunk {
			reachKey := fmt.Sprintf("asterisk:exten:%s:reachability", dev)
			cmds[dev] = pipe.HGet(ctx, reachKey, "user_agent")
		}
		_, _ = pipe.Exec(ctx) // 키 미존재(redis.Nil) 에러는 무시

		for dev, cmd := range cmds {
			if val, err := cmd.Result(); err == nil && val != "" {
				existingUAs[dev] = val
			}
		}
	}

	// 2-2. DeviceState 및 Reachability 상태를 비교-설정(Lua)으로 저장하고, 변경된 항목만 이벤트 발행
	nowKST := s.now().Local().Format(time.RFC3339)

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

	for i := 0; i < len(devices); i += batchSize {
		end := i + batchSize
		if end > len(devices) {
			end = len(devices)
		}
		chunk := devices[i:end]

		s.redisWriteMu.Lock()

		pipe := s.redis.Pipeline()
		devPending := make([]pendingDevSync, 0, len(chunk))
		reachPending := make([]pendingReachSync, 0, len(chunk))

		for _, dev := range chunk {
			data := buffer[dev]
			ua := data.UserAgent
			if ua == "" {
				ua = existingUAs[dev]
			}

			if snap, ok := s.applyFullSyncDeviceState(dev, data.DeviceState); ok {
				devKey := fmt.Sprintf("asterisk:exten:%s:device_state", dev)
				preserveFlag := "0"
				if snap.preserveMeta {
					preserveFlag = "1"
				}

				cmd := syncDeviceStateIfChangedScript.EvalSha(ctx, pipe, []string{devKey},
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

			if s.shouldSyncFullSyncReachability(dev) {
				reachKey := fmt.Sprintf("asterisk:exten:%s:reachability", dev)
				reachCmd := syncReachableStateIfChangedScript.EvalSha(ctx, pipe, []string{reachKey},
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
		s.redisWriteMu.Unlock()

		if execErr != nil {
			zap.S().Errorf("[Redis] 단말 상태 Pipeline 업데이트 실패: %v", execErr)
			continue
		}

		pubPipe := s.redis.Pipeline()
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
			if devPayload, err := json.Marshal(devEvent); err == nil {
				pubPipe.Publish(ctx, "asterisk:device_state", devPayload)
				pubCount++
			}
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
			if reachPayload, err := json.Marshal(reachEvent); err == nil {
				pubPipe.Publish(ctx, "asterisk:reachable_state", reachPayload)
				pubCount++
			}
		}

		if pubCount > 0 {
			if _, err := pubPipe.Exec(ctx); err != nil {
				zap.S().Errorf("[Redis] 단말 상태 변경 이벤트 Pipeline 발행 실패: %v", err)
			}
		}
	}

	// 3. 이후 ContactList로 UserAgent 값을 업데이트
	s.requestContacts(ctx)
}

// cleanupDeletedEndpoints Asterisk에서 삭제된 단말을 SCAN 커서로 안전하게 감지하여 Redis에서 일괄 제거합니다.
func (s *SyncService) cleanupDeletedEndpoints(ctx context.Context, currentEndpoints map[string]EndpointData) {
	deletedExtens := make(map[string]struct{})

	// KEYS 대신 SCAN 커서를 사용하여 Redis 블로킹(Stop-the-World) 방지
	iter := s.redis.Scan(ctx, 0, "asterisk:exten:*", 500).Iterator()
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

	// 일괄 삭제할 키 목록 수집
	keysToDelete := make([]string, 0, len(deletedExtens)*2)
	for exten := range deletedExtens {
		zap.S().Debugf("[SyncService] 삭제된 단말 발견: exten=%s", exten)
		keysToDelete = append(keysToDelete,
			fmt.Sprintf("asterisk:exten:%s:device_state", exten),
			fmt.Sprintf("asterisk:exten:%s:reachability", exten),
		)
	}

	// 청크 단위(500개)로 분할하여 Del 일괄 삭제
	const batchSize = 500
	for i := 0; i < len(keysToDelete); i += batchSize {
		end := i + batchSize
		if end > len(keysToDelete) {
			end = len(keysToDelete)
		}
		chunk := keysToDelete[i:end]
		if err := s.redis.Del(ctx, chunk...).Err(); err != nil {
			zap.S().Errorf("[Redis] 삭제된 단말의 키 제거 실패: %v", err)
		}
	}

	zap.S().Infof("[SyncService] Redis에서 삭제된 단말 %d개(키 %d개)를 제거했습니다.", len(deletedExtens), len(keysToDelete))
}

// pruneDeletedViews 전체 동기화 완료 시 현재 목록에 없는 단말의 메모리 뷰와 채널 인덱스를 정리합니다.
func (s *SyncService) pruneDeletedViews(currentEndpoints map[string]EndpointData) {
	s.stateMu.Lock()
	defer s.stateMu.Unlock()

	for exten, view := range s.views {
		if _, exists := currentEndpoints[exten]; exists {
			continue
		}

		for uid := range view.chans {
			delete(s.chanIndex, uid)
		}

		delete(s.views, exten)
	}
}

// requestContacts Contact 및 UserAgent 조회를 위해 PJSIPShowContacts 액션을 전송합니다.
func (s *SyncService) requestContacts(ctx context.Context) {
	if s.ami == nil || ctx.Err() != nil {
		return
	}

	s.bufferMu.Lock()
	if s.contactsRequested {
		s.contactsResyncNeeded = true
		s.bufferMu.Unlock()
		zap.S().Debug("[SyncService] Contact 목록 조회가 이미 진행 중이어서 완료 후 재요청을 예약합니다.")
		return
	}

	s.contactsRequested = true
	s.contactsResyncNeeded = false
	s.bufferMu.Unlock()

	// Contact 버퍼 초기화 및 무응답 대비 타임아웃 타이머 시작
	s.contactMu.Lock()
	s.contactBuffer = make(map[string]ContactItem)
	s.contactExpected = 0
	s.contactReceived = 0
	if s.contactBufferTimer != nil {
		s.contactBufferTimer.Stop()
	}

	s.contactBufferTimer = time.AfterFunc(contactListTimeout, func() {
		zap.S().Warn("[SyncService] ContactList 타임아웃(5초). 수신된 Contact까지만 업데이트합니다.")
		s.flushContactBuffer(ctx)
	})
	s.contactMu.Unlock()

	zap.S().Info("[SyncService] UserAgent 갱신을 위해 Contact 목록(PJSIPShowContacts)을 요청합니다.")

	reqCtx, cancel := context.WithTimeout(ctx, amiActionTimeout)
	defer cancel()

	resp, err := s.ami.ActionContext(reqCtx, ami.Message{
		"Action": "PJSIPShowContacts",
	})
	if err == nil {
		err = checkActionResponse(resp)
	}

	if err != nil {
		s.contactMu.Lock()
		if s.contactBufferTimer != nil {
			s.contactBufferTimer.Stop()
			s.contactBufferTimer = nil
		}

		s.contactMu.Unlock()

		s.bufferMu.Lock()
		s.contactsRequested = false
		resync := s.contactsResyncNeeded
		s.contactsResyncNeeded = false
		s.bufferMu.Unlock()

		zap.S().Errorf("[SyncService] PJSIPShowContacts 요청 실패: %v", err)

		if resync && ctx.Err() == nil {
			go s.requestContacts(ctx)
		}
	}
}

// requestEndpointDetail 단일 내선의 UserAgent 및 Contact 상세 조회를 위해 PJSIPShowEndpoint 액션을 전송합니다.
func (s *SyncService) requestEndpointDetail(ctx context.Context, exten string) {
	if s.ami == nil || exten == "" || ctx.Err() != nil {
		return
	}

	zap.S().Debugf("[SyncService] 단말 UserAgent 갱신을 위해 PJSIPShowEndpoint를 요청합니다. (Endpoint: %s)", exten)

	reqCtx, cancel := context.WithTimeout(ctx, amiActionTimeout)
	defer cancel()

	resp, err := s.ami.ActionContext(reqCtx, ami.Message{
		"Action":   "PJSIPShowEndpoint",
		"Endpoint": exten,
	})
	if err == nil {
		err = checkActionResponse(resp)
	}

	if err != nil {
		zap.S().Errorf("[SyncService] PJSIPShowEndpoint 요청 실패 (Endpoint: %s): %v", exten, err)
	}
}

// handlerContactStatusDetail PJSIPShowEndpoint 응답(ContactStatusDetail)에서 UserAgent/IP를 추출해 변경 시 Redis 갱신 및 이벤트를 발행합니다.
func (s *SyncService) handlerContactStatusDetail(ctx context.Context, msg ami.Message) {
	endpoint := msg["EndpointName"]
	userAgent := msg["UserAgent"]
	status := msg["Status"]

	if endpoint == "" || userAgent == "" {
		zap.S().Debugf("[ContactStatusDetail] 필수 필드 누락으로 무시: EndpointName=%q, UserAgent=%q", endpoint, userAgent)
		return
	}

	if status != "" && parseContactState(status) != ReachableStateAvailable {
		zap.S().Debugf("[ContactStatusDetail] 비가용 Contact 무시: Endpoint=%s, Status=%q", endpoint, status)
		return
	}

	ip := extractSipIPv4(msg["URI"])
	if ip == "" && msg["ViaAddress"] != "" {
		ip = extractIPFromHostPort(msg["ViaAddress"])
	}

	reachKey := fmt.Sprintf("asterisk:exten:%s:reachability", endpoint)

	s.redisWriteMu.Lock()
	cmd := updateContactScript.Run(ctx, s.redis, []string{reachKey}, userAgent, ip)
	changed, curState, finalIP, err := parseContactUpdateScriptResult(cmd)
	s.redisWriteMu.Unlock()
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
		Timestamp: s.now().Local().Format(time.RFC3339),
	}

	s.publishEvent(ctx, "asterisk:reachable_state", "ReachableState", event)
}

// handlerContactList Contact 정보 이벤트를 버퍼에 수집합니다.
func (s *SyncService) handlerContactList(ctx context.Context, msg ami.Message) {
	endpoint := msg["Endpoint"]
	userAgent := msg["UserAgent"]
	viaAddr := msg["ViaAddr"]
	uri := msg["Uri"]
	status := msg["Status"]

	ip := extractSipIPv4(uri)
	if ip == "" && viaAddr != "" {
		ip = extractIPFromHostPort(viaAddr)
	}

	isAvailable := status == "" || parseContactState(status) == ReachableStateAvailable

	s.contactMu.Lock()
	s.contactReceived++
	if endpoint != "" && userAgent != "" && isAvailable {
		s.contactBuffer[endpoint] = ContactItem{
			Endpoint:  endpoint,
			UserAgent: userAgent,
			IPAddress: ip,
		}
	}

	received, bufLen, expected := s.contactReceived, len(s.contactBuffer), s.contactExpected

	var shouldFlush bool
	if s.contactExpected > 0 && s.contactReceived >= s.contactExpected {
		shouldFlush = true
	} else if s.contactBufferTimer == nil {
		// 첫 데이터 수신 시 5초 타임아웃 타이머 시작 (이벤트 누락 대비)
		s.contactBufferTimer = time.AfterFunc(contactListTimeout, func() {
			zap.S().Warn("[SyncService] ContactList 타임아웃(5초). 수신된 Contact까지만 업데이트합니다.")
			s.flushContactBuffer(ctx)
		})
	}

	s.contactMu.Unlock()

	switch {
	case endpoint == "" || userAgent == "":
		zap.S().Debugf("[ContactList] 필수 필드 누락으로 버퍼 저장 생략: Endpoint=%q, UserAgent=%q (수신: %d, 예상: %d)", endpoint, userAgent, received, expected)
	case !isAvailable:
		zap.S().Debugf("[ContactList] 비가용 Contact 무시: Endpoint=%s, Status=%q (수신: %d, 예상: %d)", endpoint, status, received, expected)
	default:
		zap.S().Debugf("[ContactList] 버퍼 저장: %s -> IP=%s, UA=%s (버퍼: %d, 수신: %d, 예상: %d)", endpoint, ip, userAgent, bufLen, received, expected)
	}

	if shouldFlush {
		s.flushContactBuffer(ctx)
	}
}

// handlerContactListComplete Contact 조회 완료 이벤트를 처리합니다.
func (s *SyncService) handlerContactListComplete(ctx context.Context, msg ami.Message) {
	listItemsStr := msg["ListItems"]
	zap.S().Debugf("[ContactListComplete] 완료 이벤트 수신 (ListItems: %q)", listItemsStr)
	listItems, err := strconv.Atoi(listItemsStr)
	if err != nil {
		zap.S().Warnf("[ContactListComplete] ListItems 파싱 실패: %v. 즉시 업데이트합니다.", err)
		s.flushContactBuffer(ctx)
		return
	}

	s.contactMu.Lock()
	s.contactExpected = listItems
	shouldFlush := s.contactReceived >= s.contactExpected
	currentCount := s.contactReceived
	s.contactMu.Unlock()

	if shouldFlush {
		s.flushContactBuffer(ctx)
	} else {
		zap.S().Debugf("[ContactListComplete] 추가 Contact 대기 중 (예상: %d, 수신: %d)", listItems, currentCount)
	}
}

// flushContactBuffer 수집된 Contact 목록을 Pipeline으로 Redis에 일괄 업데이트하고 변경된 내선만 이벤트를 발행합니다.
func (s *SyncService) flushContactBuffer(ctx context.Context) {
	s.contactMu.Lock()
	buffer := s.contactBuffer
	s.contactBuffer = make(map[string]ContactItem)
	s.contactExpected = 0
	s.contactReceived = 0

	if s.contactBufferTimer != nil {
		s.contactBufferTimer.Stop()
		s.contactBufferTimer = nil
	}

	s.contactMu.Unlock()

	s.bufferMu.Lock()
	s.contactsRequested = false
	resyncNeeded := s.contactsResyncNeeded
	s.contactsResyncNeeded = false
	s.bufferMu.Unlock()

	defer func() {
		if resyncNeeded && ctx.Err() == nil {
			go s.requestContacts(ctx)
		}
	}()

	if len(buffer) == 0 || ctx.Err() != nil {
		zap.S().Debug("[SyncService] Contact 버퍼가 비어 있거나 컨텍스트가 종료되어 업데이트를 건너뜁니다.")
		return
	}

	zap.S().Infof("[ContactList] Redis에 Contact %d개를 업데이트합니다. (Pipeline)", len(buffer))

	contacts := make([]ContactItem, 0, len(buffer))
	for _, item := range buffer {
		contacts = append(contacts, item)
	}

	// 파이프라인 내에서는 Script.Run의 NOSCRIPT 폴백이 동작하지 않으므로, 사전에 스크립트를 Redis에 로드합니다.
	if err := updateContactScript.Load(ctx, s.redis).Err(); err != nil {
		zap.S().Errorf("[Redis] Contact 업데이트 스크립트 로드 실패: %v", err)
		return
	}

	type pendingContactUpdate struct {
		item ContactItem
		cmd  *goredis.Cmd
	}

	nowKST := s.now().Local().Format(time.RFC3339)
	updatedCount := 0

	const batchSize = 500
	for i := 0; i < len(contacts); i += batchSize {
		end := i + batchSize
		if end > len(contacts) {
			end = len(contacts)
		}

		chunk := contacts[i:end]

		s.redisWriteMu.Lock()
		pipe := s.redis.Pipeline()
		pending := make([]pendingContactUpdate, 0, len(chunk))
		for _, item := range chunk {
			reachKey := fmt.Sprintf("asterisk:exten:%s:reachability", item.Endpoint)
			cmd := updateContactScript.EvalSha(ctx, pipe, []string{reachKey}, item.UserAgent, item.IPAddress)
			pending = append(pending, pendingContactUpdate{
				item: item,
				cmd:  cmd,
			})
		}

		_, execErr := pipe.Exec(ctx)
		s.redisWriteMu.Unlock()
		if execErr != nil {
			zap.S().Errorf("[Redis] ContactList Pipeline 업데이트 실패: %v", execErr)
			continue
		}

		pubPipe := s.redis.Pipeline()
		pubCount := 0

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
			if reachPayload, err := json.Marshal(reachEvent); err == nil {
				pubPipe.Publish(ctx, "asterisk:reachable_state", reachPayload)
				pubCount++
			}
		}

		if pubCount > 0 {
			if _, err := pubPipe.Exec(ctx); err != nil {
				zap.S().Errorf("[Redis] Contact 변경 이벤트 Pipeline 발행 실패: %v", err)
			}
		}
	}

	zap.S().Infof("[ContactList] Contact %d건 확인 완료 (변경: %d건)", len(contacts), updatedCount)
}

// handlerContactStateChange 장치 네트워크 상태 변화(ContactStatus) 이벤트를 처리합니다.
// DeviceState는 Asterisk의 DeviceStateChange 이벤트가 단일 진실 원천이므로 여기서는 Reachability만 갱신합니다.
func (s *SyncService) handlerContactStateChange(ctx context.Context, msg ami.Message) {
	device := msg["EndpointName"]
	state := msg["ContactStatus"]
	uri := msg["URI"]

	if device == "" || state == "" {
		zap.S().Warnf("[ContactState] 이벤트에 사용 가능한 데이터가 없습니다. (EndpointName=%q, ContactStatus=%q, URI=%q)", device, state, uri)
		return
	}

	s.recordContactUpdate(device, s.now())

	// URI에서 IP주소 조회
	ipv4 := extractSipIPv4(uri)

	// ContactStatus 문자열을 표준 ReachableState 변환
	reachableState := parseContactState(state)

	zap.S().Debugf("[ContactState] 상태 매핑: %s ContactStatus=%s -> Reachable=%s", device, state, reachableState)

	// Reachability 상태 원자적 저장(기존 user_agent 보존) 및 이벤트 발행
	curUA := s.updateReachableState(ctx, device, reachableState, ipv4)
	zap.S().Infof("[ContactState] %s : %s(%s, UA: %s)", device, state, ipv4, curUA)

	// 단말이 가용 상태(Reachable/Updated/Created/NonQualified)로 갱신된 경우
	// 신규 등록 또는 단말 교체로 UserAgent가 변경되었을 수 있으므로 Contact 조회를 예약합니다.
	if reachableState == ReachableStateAvailable {
		s.triggerDebouncedContactSync(ctx, device)
	}
}

// triggerDebouncedContactSync 단말 등록/갱신 발생 시 1초 고정 윈도우로 내선을 수집한 뒤 Contact 조회를 실행합니다.
func (s *SyncService) triggerDebouncedContactSync(ctx context.Context, exten string) {
	if exten == "" {
		return
	}

	s.bufferMu.Lock()
	defer s.bufferMu.Unlock()

	if s.pendingContactEndpoints == nil {
		s.pendingContactEndpoints = make(map[string]struct{})
	}

	s.pendingContactEndpoints[exten] = struct{}{}

	if s.contactSyncTimer != nil {
		return
	}

	s.contactSyncTimer = time.AfterFunc(contactSyncCoalesceDelay, func() {
		s.flushPendingContactSync(ctx)
	})
}

// flushPendingContactSync 수집된 내선 수에 따라 단건(PJSIPShowEndpoint) 또는 전체(PJSIPShowContacts) Contact 조회를 실행합니다.
func (s *SyncService) flushPendingContactSync(ctx context.Context) {
	s.bufferMu.Lock()
	pending := s.pendingContactEndpoints
	s.pendingContactEndpoints = make(map[string]struct{})
	s.contactSyncTimer = nil
	s.bufferMu.Unlock()

	if len(pending) == 0 || ctx.Err() != nil {
		return
	}

	if len(pending) > contactSyncBatchThreshold {
		zap.S().Infof("[SyncService] 다수 단말(%d개)의 Contact 갱신이 감지되어 전체 Contact 목록(PJSIPShowContacts)을 요청합니다.", len(pending))
		s.requestContacts(ctx)
		return
	}

	for exten := range pending {
		if ctx.Err() != nil {
			return
		}

		s.requestEndpointDetail(ctx, exten)
	}
}

// handlerDeviceStateChange Asterisk 집계 단말 상태(DeviceStateChange) 이벤트를 처리합니다.
func (s *SyncService) handlerDeviceStateChange(ctx context.Context, msg ami.Message) {
	exten := extractExtenFromDevice(msg["Device"])
	stateStr := msg["State"]

	if exten == "" || stateStr == "" {
		zap.S().Debugf("[DeviceStateChange] 처리 대상이 아닌 장치 이벤트 무시: Device=%q, State=%q", msg["Device"], stateStr)
		return
	}

	if !s.isAllowedEndpoint(exten) {
		zap.S().Debugf("[DeviceStateChange] 미등록 단말 이벤트 무시: Device=%q, State=%q", msg["Device"], stateStr)
		return
	}

	newState := parseDeviceState(stateStr)
	now := s.now()

	s.stateMu.Lock()
	view := s.getOrCreateViewLocked(exten)
	view.devState = newState
	view.lastDSCAt = now

	if newState == DeviceStateIdle || newState == DeviceStateUnavailable {
		s.gcStaleChannelsLocked(view, now)
	}

	snap := view.snapshot(false)
	s.stateMu.Unlock()

	logger.Verbosef("[DeviceStateChange] 상세: Device=%s, State=%s -> %s, Connected=%s(%s)",
		msg["Device"], stateStr, snap.state, snap.connectedLineNum, snap.connectedLineName)
	zap.S().Infof("[DeviceStateChange] %s(%s) -> %s", exten, snap.state, snap.connectedLineNum)

	s.syncDeviceStateIfChanged(ctx, exten, snap)
}

// handlerNewChannel 채널 생성(Newchannel) 시 채널 메타정보를 초기화합니다.
func (s *SyncService) handlerNewChannel(ctx context.Context, msg ami.Message) {
	exten := extractExtenFromChannel(msg["Channel"])
	uid := msg["Uniqueid"]

	if exten == "" || uid == "" || !s.isAllowedEndpoint(exten) {
		return
	}

	stateInt, _ := strconv.Atoi(msg["ChannelState"])
	cidNum := normalizeConnectedLine(msg["ConnectedLineNum"])
	cidName := normalizeConnectedLine(msg["ConnectedLineName"])
	now := s.now()

	s.stateMu.Lock()
	view := s.getOrCreateViewLocked(exten)
	ch := s.upsertChannelLocked(view, exten, uid, now)
	ch.chanState = stateInt
	if cidNum != "" {
		ch.cidNum = cidNum
	}

	if cidName != "" {
		ch.cidName = cidName
	}

	shouldPublish := isActiveCallState(view.devState) && len(view.chans) > 0
	var snap deviceStateSnapshot
	if shouldPublish {
		snap = view.snapshot(false)
	}

	s.stateMu.Unlock()

	if shouldPublish {
		s.syncDeviceStateIfChanged(ctx, exten, snap)
	}
}

// handlerNewStateChange 채널 상태 변경(Newstate) 시 채널 메타정보를 갱신합니다.
func (s *SyncService) handlerNewStateChange(ctx context.Context, msg ami.Message) {
	exten := extractExtenFromChannel(msg["Channel"])
	uid := msg["Uniqueid"]
	stateStr := msg["ChannelState"]

	if exten == "" || uid == "" {
		zap.S().Debugf("[NewState] 처리 대상이 아닌 채널 무시: Channel=%q, Uniqueid=%q", msg["Channel"], uid)
		return
	}

	if !s.isAllowedEndpoint(exten) {
		zap.S().Debugf("[NewState] 미등록 단말 채널 무시: Exten=%s, Channel=%q", exten, msg["Channel"])
		return
	}

	stateInt, err := strconv.Atoi(stateStr)
	if err != nil {
		zap.S().Warnf("[NewState] ChannelState 숫자 변환 실패: %v", err)
		return
	}

	cidNum := normalizeConnectedLine(msg["ConnectedLineNum"])
	cidName := normalizeConnectedLine(msg["ConnectedLineName"])
	now := s.now()

	s.stateMu.Lock()
	view := s.getOrCreateViewLocked(exten)
	ch := s.upsertChannelLocked(view, exten, uid, now)
	ch.chanState = stateInt
	if cidNum != "" {
		ch.cidNum = cidNum
	}

	if cidName != "" {
		ch.cidName = cidName
	}

	shouldPublish := isActiveCallState(view.devState) && len(view.chans) > 0
	var snap deviceStateSnapshot
	if shouldPublish {
		snap = view.snapshot(false)
	}

	s.stateMu.Unlock()

	logger.Verbosef("[NewState] 상세: Channel=%s, Uniqueid=%s, ChannelState=%d, Connected=%s(%q)",
		msg["Channel"], uid, stateInt, cidNum, cidName)

	if shouldPublish {
		s.syncDeviceStateIfChanged(ctx, exten, snap)
	}
}

// handlerNewConnectedLine 통화 중 상대방 정보 변경(NewConnectedLine) 이벤트를 처리합니다.
func (s *SyncService) handlerNewConnectedLine(ctx context.Context, msg ami.Message) {
	exten := extractExtenFromChannel(msg["Channel"])
	uid := msg["Uniqueid"]

	if exten == "" || uid == "" || !s.isAllowedEndpoint(exten) {
		return
	}

	cidNum := normalizeConnectedLine(msg["ConnectedLineNum"])
	cidName := normalizeConnectedLine(msg["ConnectedLineName"])
	now := s.now()

	s.stateMu.Lock()
	view := s.getOrCreateViewLocked(exten)
	ch := s.upsertChannelLocked(view, exten, uid, now)
	ch.cidNum = cidNum
	ch.cidName = cidName

	shouldPublish := isActiveCallState(view.devState) && len(view.chans) > 0
	var snap deviceStateSnapshot
	if shouldPublish {
		snap = view.snapshot(false)
	}

	s.stateMu.Unlock()

	logger.Verbosef("[NewConnectedLine] 상세: Channel=%s, Uniqueid=%s, Connected=%s(%q)",
		msg["Channel"], uid, cidNum, cidName)

	if shouldPublish {
		s.syncDeviceStateIfChanged(ctx, exten, snap)
	}
}

// handlerHoldChange 보류/보류해제(Hold/Unhold) 시 추적 중인 채널의 보류 플래그를 갱신합니다.
// 미추적 Uniqueid에 대해서는 빈 메타를 생성하지 않아 재기동 직후 보존된 Redis 통화 메타가 덮이는 것을 방지합니다.
func (s *SyncService) handlerHoldChange(ctx context.Context, msg ami.Message, onHold bool) {
	uid := msg["Uniqueid"]
	if uid == "" {
		return
	}

	now := s.now()

	s.stateMu.Lock()
	exten := extractExtenFromChannel(msg["Channel"])
	if exten == "" {
		exten = s.chanIndex[uid]
	}

	if exten == "" || !s.isAllowedEndpointLocked(exten) {
		s.stateMu.Unlock()
		return
	}

	view, ok := s.views[exten]
	if !ok {
		s.stateMu.Unlock()
		return
	}

	ch, exists := view.chans[uid]
	if !exists {
		s.stateMu.Unlock()
		return
	}

	ch.onHold = onHold
	ch.updated = now

	shouldPublish := isActiveCallState(view.devState) && len(view.chans) > 0
	var snap deviceStateSnapshot
	if shouldPublish {
		snap = view.snapshot(false)
	}

	s.stateMu.Unlock()

	if shouldPublish {
		s.syncDeviceStateIfChanged(ctx, exten, snap)
	}
}

// handlerRename 채널 이름 변경(Rename: Masquerade/Pickup/Zombie 등) 시 채널 소유 내선을 재매핑합니다.
func (s *SyncService) handlerRename(ctx context.Context, msg ami.Message) {
	uid := msg["Uniqueid"]
	if uid == "" {
		return
	}

	newExten := extractExtenFromChannel(msg["Newname"])
	now := s.now()

	var (
		oldExten   string
		oldSnap    deviceStateSnapshot
		pubOld     bool
		newSnap    deviceStateSnapshot
		pubNew     bool
		movedEntry *chanMeta
	)

	s.stateMu.Lock()
	oldExten = s.chanIndex[uid]
	if oldExten == "" {
		oldExten = extractExtenFromChannel(msg["Channel"])
	}

	if oldExten != "" {
		if oldView, ok := s.views[oldExten]; ok {
			if ch, exists := oldView.chans[uid]; exists {
				movedEntry = ch
				delete(oldView.chans, uid)
			}

			if len(oldView.chans) > 0 && isActiveCallState(oldView.devState) {
				oldSnap = oldView.snapshot(false)
				pubOld = true
			}
		}

		delete(s.chanIndex, uid)
	}

	if movedEntry != nil && newExten != "" && s.isAllowedEndpointLocked(newExten) {
		newView := s.getOrCreateViewLocked(newExten)
		movedEntry.exten = newExten
		movedEntry.updated = now
		newView.chans[uid] = movedEntry
		s.chanIndex[uid] = newExten

		if isActiveCallState(newView.devState) {
			newSnap = newView.snapshot(false)
			pubNew = true
		}
	}

	s.stateMu.Unlock()

	if pubOld && oldExten != newExten {
		s.syncDeviceStateIfChanged(ctx, oldExten, oldSnap)
	}

	if pubNew {
		s.syncDeviceStateIfChanged(ctx, newExten, newSnap)
	}
}

// handlerHangup 통화 종료(Hangup) 시 종료된 채널 메타를 제거합니다.
// 남은 채널이 없으면 Idle로 직접 바꾸지 않고 Asterisk의 DeviceStateChange(NOT_INUSE)를 기다립니다.
func (s *SyncService) handlerHangup(ctx context.Context, msg ami.Message) {
	uid := msg["Uniqueid"]
	if uid == "" {
		zap.S().Warnf("[Hangup] Uniqueid가 비어 있어 무시: Channel=%q", msg["Channel"])
		return
	}

	var (
		exten         string
		shouldPublish bool
		snap          deviceStateSnapshot
	)

	s.stateMu.Lock()
	exten = s.chanIndex[uid]
	if exten == "" {
		exten = extractExtenFromChannel(msg["Channel"])
	}

	if exten == "" {
		s.stateMu.Unlock()
		return
	}

	delete(s.chanIndex, uid)
	if view, ok := s.views[exten]; ok {
		delete(view.chans, uid)
		if len(view.chans) > 0 && isActiveCallState(view.devState) {
			snap = view.snapshot(false)
			shouldPublish = true
		}
	}

	s.stateMu.Unlock()

	logger.Verbosef("[Hangup] 상세: Channel=%s, Uniqueid=%s, Cause=%s(%s)",
		msg["Channel"], uid, msg["Cause"], msg["Cause-txt"])

	if shouldPublish {
		s.syncDeviceStateIfChanged(ctx, exten, snap)
	}
}

// syncDeviceStateIfChanged Redis의 현재 값과 비교해 변경된 경우에만 저장하고 이벤트를 발행합니다.
func (s *SyncService) syncDeviceStateIfChanged(ctx context.Context, exten string, snap deviceStateSnapshot) {
	key := fmt.Sprintf("asterisk:exten:%s:device_state", exten)
	preserveFlag := "0"
	if snap.preserveMeta {
		preserveFlag = "1"
	}

	s.redisWriteMu.Lock()
	cmd := syncDeviceStateIfChangedScript.Run(ctx, s.redis, []string{key},
		string(snap.state),
		snap.callClass,
		snap.connectedLineNum,
		snap.connectedLineName,
		preserveFlag)
	changed, finalClass, finalNum, finalName, err := parseDeviceStateScriptResult(cmd)
	s.redisWriteMu.Unlock()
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
		Timestamp:         s.now().Local().Format(time.RFC3339),
	}

	s.publishEvent(ctx, "asterisk:device_state", "DeviceState", event)
}

func (s *SyncService) now() time.Time {
	if s.nowFunc != nil {
		return s.nowFunc()
	}

	return time.Now()
}

func (s *SyncService) updateKnownEndpoints(buffer map[string]EndpointData, complete bool) {
	s.stateMu.Lock()
	defer s.stateMu.Unlock()

	if complete {
		next := make(map[string]struct{}, len(buffer))
		for dev := range buffer {
			next[dev] = struct{}{}
		}

		s.knownEndpoints = next

		return
	}

	for dev := range buffer {
		s.knownEndpoints[dev] = struct{}{}
	}
}

func (s *SyncService) recordContactUpdate(exten string, now time.Time) {
	if exten == "" {
		return
	}

	s.stateMu.Lock()
	s.knownEndpoints[exten] = struct{}{}
	view := s.getOrCreateViewLocked(exten)
	view.lastContactAt = now
	s.stateMu.Unlock()
}

func (s *SyncService) shouldSyncFullSyncReachability(exten string) bool {
	s.stateMu.Lock()
	defer s.stateMu.Unlock()

	view, ok := s.views[exten]
	if !ok {
		return true
	}

	if !s.syncStartedAt.IsZero() && !view.lastContactAt.IsZero() && !view.lastContactAt.Before(s.syncStartedAt) {
		return false
	}

	return true
}

func (s *SyncService) isAllowedEndpoint(exten string) bool {
	s.stateMu.Lock()
	defer s.stateMu.Unlock()

	return s.isAllowedEndpointLocked(exten)
}

func (s *SyncService) isAllowedEndpointLocked(exten string) bool {
	if exten == "" {
		return false
	}

	if len(s.knownEndpoints) == 0 {
		return true
	}

	_, ok := s.knownEndpoints[exten]

	return ok
}

func (s *SyncService) getOrCreateViewLocked(exten string) *extenView {
	view, ok := s.views[exten]
	if !ok {
		view = &extenView{
			chans: make(map[string]*chanMeta),
		}
		s.views[exten] = view
	}

	return view
}

func (s *SyncService) upsertChannelLocked(view *extenView, exten string, uid string, now time.Time) *chanMeta {
	if prevExten, ok := s.chanIndex[uid]; ok && prevExten != exten {
		if prevView, exists := s.views[prevExten]; exists {
			delete(prevView.chans, uid)
		}
	}

	ch, ok := view.chans[uid]
	if !ok {
		ch = &chanMeta{
			exten:    exten,
			uniqueid: uid,
		}
		view.chans[uid] = ch
	}

	ch.exten = exten
	ch.updated = now
	s.chanIndex[uid] = exten

	return ch
}

func (s *SyncService) gcStaleChannelsLocked(view *extenView, now time.Time) {
	for uid, ch := range view.chans {
		if now.Sub(ch.updated) >= staleChannelGracePeriod {
			delete(view.chans, uid)
			delete(s.chanIndex, uid)
		}
	}
}

func (s *SyncService) applyFullSyncDeviceState(exten string, state DeviceState) (deviceStateSnapshot, bool) {
	now := s.now()

	s.stateMu.Lock()
	defer s.stateMu.Unlock()

	view := s.getOrCreateViewLocked(exten)

	// 전체 동기화 시작 이후 실시간 DeviceStateChange가 먼저 도착했다면 오래된 EndpointList 값으로 덮어쓰지 않습니다.
	if !s.syncStartedAt.IsZero() && !view.lastDSCAt.IsZero() && !view.lastDSCAt.Before(s.syncStartedAt) {
		return deviceStateSnapshot{}, false
	}

	view.devState = state
	if state == DeviceStateIdle || state == DeviceStateUnavailable {
		s.gcStaleChannelsLocked(view, now)
	}

	preserveMeta := isActiveCallState(state) && len(view.chans) == 0

	return view.snapshot(preserveMeta), true
}

func (v *extenView) snapshot(preserveMeta bool) deviceStateSnapshot {
	snap := deviceStateSnapshot{
		state:        v.devState,
		callClass:    "Normal",
		preserveMeta: preserveMeta,
	}

	if !isActiveCallState(v.devState) {
		return snap
	}

	rep := selectRepresentativeChannel(v.chans)
	if rep == nil {
		return snap
	}

	snap.connectedLineNum = rep.cidNum
	snap.connectedLineName = rep.cidName
	if strings.Contains(rep.cidName, "Broadcasting") {
		snap.callClass = "Broadcast"
	}

	return snap
}

func selectRepresentativeChannel(chans map[string]*chanMeta) *chanMeta {
	var best *chanMeta
	bestRank := -1

	for _, ch := range chans {
		rank := channelMetaPriority(ch)
		if best == nil || isBetterRepresentative(ch, rank, best, bestRank) {
			best = ch
			bestRank = rank
		}
	}

	return best
}

func channelMetaPriority(ch *chanMeta) int {
	switch {
	case ch.chanState == chanStateUp && !ch.onHold:
		return 5
	case ch.chanState == chanStateUp && ch.onHold:
		return 4
	case ch.chanState == chanStateBusy:
		return 3
	case ch.chanState == chanStateRing:
		return 2
	case ch.chanState == chanStateRinging:
		return 1
	default:
		return 0
	}
}

func isBetterRepresentative(cand *chanMeta, candRank int, cur *chanMeta, curRank int) bool {
	if candRank != curRank {
		return candRank > curRank
	}

	candHasInfo := cand.cidNum != "" || cand.cidName != ""
	curHasInfo := cur.cidNum != "" || cur.cidName != ""
	if candHasInfo != curHasInfo {
		return candHasInfo
	}

	if !cand.updated.Equal(cur.updated) {
		return cand.updated.After(cur.updated)
	}

	return cand.uniqueid < cur.uniqueid
}

func isActiveCallState(state DeviceState) bool {
	switch state {
	case DeviceStateUse, DeviceStateBusy, DeviceStateRinging, DeviceStateRingUse, DeviceStateHold:
		return true
	default:
		return false
	}
}

func normalizeConnectedLine(val string) string {
	if val == "<unknown>" {
		return ""
	}

	return val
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

// updateReachableState Redis에 네트워크 상태를 원자적으로 저장(기존 user_agent 보존)하고 이벤트를 발행합니다.
func (s *SyncService) updateReachableState(ctx context.Context, exten string, state ReachableState, ipaddr string) string {
	key := fmt.Sprintf("asterisk:exten:%s:reachability", exten)

	s.redisWriteMu.Lock()
	curUA, err := updateReachablePreserveUAScript.Run(ctx, s.redis, []string{key}, string(state), ipaddr).Text()
	s.redisWriteMu.Unlock()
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
		Timestamp: s.now().Local().Format(time.RFC3339),
	}

	s.publishEvent(ctx, "asterisk:reachable_state", "ReachableState", event)

	return curUA
}

// publishEvent 이벤트를 직렬화하여 지정된 채널에 발행합니다.
func (s *SyncService) publishEvent(ctx context.Context, channel string, eventName string, event any) {
	payload, err := json.Marshal(event)
	if err != nil {
		zap.S().Errorf("[Redis] %s 이벤트 직렬화 실패: %v", eventName, err)
		return
	}

	if err := s.redis.Publish(ctx, channel, payload).Err(); err != nil {
		zap.S().Errorf("[Redis] %s 이벤트 발행 실패 (Channel: %s): %v", eventName, channel, err)
	}
}

// parseDeviceState EndpointList 및 DeviceStateChange 문자열을 표준 DeviceState로 변환합니다.
func parseDeviceState(state string) DeviceState {
	switch state {
	case "Not in use", "NOT_INUSE":
		return DeviceStateIdle
	case "In use", "INUSE":
		return DeviceStateUse
	case "Busy", "BUSY":
		return DeviceStateBusy
	case "Ringing", "RINGING":
		return DeviceStateRinging
	case "Ring+Inuse", "RINGINUSE":
		return DeviceStateRingUse
	case "On Hold", "ONHOLD":
		return DeviceStateHold
	case "Unavailable", "UNAVAILABLE":
		return DeviceStateUnavailable
	case "Unknown", "UNKNOWN", "Invalid", "INVALID":
		return DeviceStateUnknown
	default:
		return DeviceStateUnknown
	}
}

// parseContactState ContactStatus 문자열을 표준 ReachableState 변환합니다.
func parseContactState(state string) ReachableState {
	switch state {
	case "Reachable", "Updated", "Created", "NonQualified":
		return ReachableStateAvailable
	case "Unreachable", "Removed":
		return ReachableStateUnavailable
	case "Unknown", "Unqualified":
		return ReachableStateUnknown
	default:
		return ReachableStateUnknown
	}
}

// extractSipIPv4는 `sip:` 뒤에 오는 IPv4 주소를 반환합니다.
func extractSipIPv4(s string) string {
	matches := sipIPv4Regex.FindStringSubmatch(s)
	if len(matches) <= 1 {
		return ""
	}

	return matches[1]
}

// extractIPFromHostPort는 "IP:Port" 또는 "IP" 문자열에서 유효한 IP 주소만 추출합니다.
func extractIPFromHostPort(addr string) string {
	addr = strings.TrimSpace(addr)
	if addr == "" {
		return ""
	}

	host := addr
	if h, _, err := net.SplitHostPort(addr); err == nil {
		host = h
	}

	if net.ParseIP(host) == nil {
		return ""
	}

	return host
}

// extractExtenFromChannel PJSIP 채널 문자열(예: PJSIP/3000-000000e6)에서 엔드포인트(내선) 이름을 추출합니다.
// Local/, SIP/, IAX2/ 및 <ZOMBIE> 채널은 빈 문자열을 반환하여 무시합니다.
func extractExtenFromChannel(channel string) string {
	matches := pjsipChannelRegex.FindStringSubmatch(channel)
	if len(matches) <= 1 {
		return ""
	}

	exten := matches[1]
	if strings.Contains(exten, "unknown") {
		return ""
	}

	return exten
}

// extractExtenFromDevice DeviceStateChange의 Device 문자열(예: PJSIP/3000)에서 엔드포인트 이름을 추출합니다.
func extractExtenFromDevice(device string) string {
	if !strings.HasPrefix(device, "PJSIP/") {
		return ""
	}

	exten := strings.TrimPrefix(device, "PJSIP/")
	if exten == "" || strings.Contains(exten, "unknown") {
		return ""
	}

	return exten
}

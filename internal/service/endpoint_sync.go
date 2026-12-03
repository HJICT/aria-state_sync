package service

import (
	"context"
	"strconv"
	"sync"
	"time"

	ami "common_lib/asterisk"

	"go.uber.org/zap"
)

// endpointBuffer 는 EndpointList 이벤트 수집 버퍼와 타임아웃 타이머를 스레드 안전하게 관리합니다.
type endpointBuffer struct {
	mu            sync.Mutex
	items         map[string]EndpointData
	timer         *time.Timer
	expectedItems int
}

func newEndpointBuffer() *endpointBuffer {
	return &endpointBuffer{
		items: make(map[string]EndpointData),
	}
}

func (b *endpointBuffer) reset() {
	b.mu.Lock()
	defer b.mu.Unlock()

	b.items = make(map[string]EndpointData)
	b.expectedItems = 0
	if b.timer != nil {
		b.timer.Stop()
		b.timer = nil
	}
}

func (b *endpointBuffer) stopTimer() {
	b.mu.Lock()
	defer b.mu.Unlock()

	if b.timer != nil {
		b.timer.Stop()
		b.timer = nil
	}
}

func (b *endpointBuffer) put(
	device string,
	deviceState DeviceState,
	reachableState ReachableState,
	ipaddr string,
	onTimeout func(),
) (bufLen int, expected int, shouldFlush bool) {
	b.mu.Lock()
	defer b.mu.Unlock()

	data := b.items[device]
	data.DeviceState = deviceState
	data.ReachableState = reachableState
	if ipaddr != "" {
		data.IPAddress = ipaddr
	}

	b.items[device] = data
	bufLen = len(b.items)
	expected = b.expectedItems

	if b.expectedItems > 0 && bufLen >= b.expectedItems {
		shouldFlush = true
	} else if b.timer == nil {
		b.timer = time.AfterFunc(endpointListTimeout, onTimeout)
	}

	return bufLen, expected, shouldFlush
}

func (b *endpointBuffer) setExpected(expected int) (currentCount int, shouldFlush bool) {
	b.mu.Lock()
	defer b.mu.Unlock()

	b.expectedItems = expected
	currentCount = len(b.items)
	shouldFlush = currentCount >= b.expectedItems

	return currentCount, shouldFlush
}

func (b *endpointBuffer) drain() map[string]EndpointData {
	b.mu.Lock()
	defer b.mu.Unlock()

	buffer := b.items
	b.items = make(map[string]EndpointData)
	b.expectedItems = 0
	if b.timer != nil {
		b.timer.Stop()
		b.timer = nil
	}

	return buffer
}

// triggerFullSync 전체 상태 동기화 요청(PJSIPShowEndpoints)을 전송합니다.
func (s *SyncService) triggerFullSync(ctx context.Context) {
	if s.ami == nil || ctx.Err() != nil {
		return
	}

	// 이전 동기화(재접속으로 중단된 경우 등)에서 남은 부분 데이터가 새 동기화와 섞이지 않도록 초기화합니다.
	s.endpoints.reset()
	s.tracker.markSyncStarted(s.now())

	zap.S().Info("[SyncService] 전체 동기화 요청(PJSIPShowEndpoints)을 전송합니다.")

	reqCtx, cancel := context.WithTimeout(ctx, amiActionTimeout)
	defer cancel()

	resp, err := s.ami.ActionContext(reqCtx, ami.Message{
		"Action": "PJSIPShowEndpoints",
	})
	if err == nil {
		err = checkActionResponse(resp)
	}

	if err != nil {
		zap.S().Errorf("[SyncService] PJSIPShowEndpoints 요청 실패: %v", err)
	}
}

// handlerEndpointList 장치의 초기 상태 정보 이벤트를 처리합니다.
func (s *SyncService) handlerEndpointList(ctx context.Context, msg ami.Message) {
	device := msg["ObjectName"]
	state := msg["DeviceState"]
	contacts := msg["Contacts"]

	if device == "" || state == "" {
		zap.S().Warnf("[EndPointList] 이벤트에 사용 가능한 데이터가 없습니다. (ObjectName=%q, DeviceState=%q)", device, state)
		return
	}

	ipaddr := extractSipIPv4(contacts)
	deviceState := parseDeviceState(state)

	reachableState := ReachableStateAvailable
	if deviceState == DeviceStateUnavailable {
		reachableState = ReachableStateUnavailable
	}

	bufLen, expected, shouldFlush := s.endpoints.put(device, deviceState, reachableState, ipaddr, func() {
		zap.S().Warn("[SyncService] EndpointList 타임아웃(5초). 수신된 데이터까지만 업데이트합니다. (삭제 단말 정리는 건너뜁니다)")
		s.flushEndpointBuffer(ctx, false)
	})

	zap.S().Debugf("[EndPointList] 버퍼 저장: %s -> DeviceState=%s, Reachable=%s, IP=%s (버퍼: %d, 예상: %d)",
		device, deviceState, reachableState, ipaddr, bufLen, expected)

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

	currentCount, shouldFlush := s.endpoints.setExpected(listItems)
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
	buffer := s.endpoints.drain()
	if len(buffer) == 0 {
		zap.S().Debug("[SyncService] 단말 버퍼가 비어 있어 업데이트를 건너뜁니다.")
		return
	}

	// 1. 알려진 엔드포인트 목록 갱신 및 Asterisk에서 삭제된 단말 제거
	s.tracker.updateKnownEndpoints(buffer, complete)

	if complete {
		s.store.cleanupDeletedEndpoints(ctx, buffer)
		s.tracker.pruneDeletedViews(buffer)
	} else {
		zap.S().Warn("[SyncService] 불완전한 단말 목록이므로 삭제된 단말 정리를 건너뜁니다.")
	}

	// 2. EndpointList에서 조회된 단말 기준으로 Redis 일괄 업데이트 (Pipeline 배치 처리)
	zap.S().Infof("[SyncService] Redis에 단말 %d개를 업데이트합니다. (Pipeline)", len(buffer))

	s.store.syncEndpointsBatch(
		ctx,
		buffer,
		func(exten string, state DeviceState) (deviceStateSnapshot, bool) {
			return s.tracker.applyFullSyncDeviceState(exten, state, s.now())
		},
		s.tracker.shouldSyncFullSyncReachability,
	)

	// 3. 이후 ContactList로 UserAgent 값을 업데이트
	s.requestContacts(ctx)
}

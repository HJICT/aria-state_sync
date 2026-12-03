package service

import (
	"context"
	"strconv"
	"sync"
	"time"

	ami "common_lib/asterisk"

	"go.uber.org/zap"
)

// contactSyncer 는 ContactList 버퍼링, 전체 조회 진행 상태, 단건/배치 디바운스 스케줄링을 관리합니다.
// reqMu와 bufMu는 절대 중첩해서 획득하지 않아 데드락을 방지합니다.
type contactSyncer struct {
	reqMu            sync.Mutex
	reqGen           uint64
	requested        bool
	resyncNeeded     bool
	syncTimer        *time.Timer
	pendingEndpoints map[string]struct{}

	bufMu    sync.Mutex
	bufGen   uint64
	buffer   map[string]ContactItem
	bufTimer *time.Timer
	expected int
	received int
}

func newContactSyncer() *contactSyncer {
	return &contactSyncer{
		pendingEndpoints: make(map[string]struct{}),
		buffer:           make(map[string]ContactItem),
	}
}

func (c *contactSyncer) stopTimers() {
	c.reqMu.Lock()
	if c.syncTimer != nil {
		c.syncTimer.Stop()
		c.syncTimer = nil
	}

	c.reqMu.Unlock()

	c.bufMu.Lock()
	if c.bufTimer != nil {
		c.bufTimer.Stop()
		c.bufTimer = nil
	}

	c.bufMu.Unlock()
}

func (c *contactSyncer) tryBeginRequest() (uint64, bool) {
	c.reqMu.Lock()
	defer c.reqMu.Unlock()

	if c.requested {
		c.resyncNeeded = true
		return 0, false
	}

	c.reqGen++
	c.requested = true
	c.resyncNeeded = false

	return c.reqGen, true
}

func (c *contactSyncer) finishRequest(gen uint64) bool {
	c.reqMu.Lock()
	defer c.reqMu.Unlock()

	if !c.requested || (gen != 0 && c.reqGen != gen) {
		return false
	}

	c.requested = false
	resync := c.resyncNeeded
	c.resyncNeeded = false

	return resync
}

func (c *contactSyncer) resetBufferWithTimeout(gen uint64, onTimeout func()) {
	c.bufMu.Lock()
	defer c.bufMu.Unlock()

	c.bufGen = gen
	c.buffer = make(map[string]ContactItem)
	c.expected = 0
	c.received = 0
	if c.bufTimer != nil {
		c.bufTimer.Stop()
	}

	c.bufTimer = time.AfterFunc(contactListTimeout, onTimeout)
}

func (c *contactSyncer) stopBufferTimer(gen uint64) {
	c.bufMu.Lock()
	defer c.bufMu.Unlock()

	if gen != 0 && c.bufGen != gen {
		return
	}

	if c.bufTimer != nil {
		c.bufTimer.Stop()
		c.bufTimer = nil
	}
}

func (c *contactSyncer) recordItem(item ContactItem, storeItem bool, onTimeout func()) (received int, bufLen int, expected int, shouldFlush bool) {
	c.bufMu.Lock()
	defer c.bufMu.Unlock()

	c.received++
	if storeItem {
		c.buffer[item.Endpoint] = item
	}

	received = c.received
	bufLen = len(c.buffer)
	expected = c.expected

	if c.expected > 0 && c.received >= c.expected {
		shouldFlush = true
	} else if c.bufTimer == nil {
		c.bufTimer = time.AfterFunc(contactListTimeout, onTimeout)
	}

	return received, bufLen, expected, shouldFlush
}

func (c *contactSyncer) setExpected(expected int) (currentCount int, shouldFlush bool) {
	c.bufMu.Lock()
	defer c.bufMu.Unlock()

	c.expected = expected
	currentCount = c.received
	shouldFlush = c.received >= c.expected

	return currentCount, shouldFlush
}

func (c *contactSyncer) drainBuffer(expectedGen uint64) (map[string]ContactItem, uint64, bool) {
	c.bufMu.Lock()
	defer c.bufMu.Unlock()

	if expectedGen != 0 && c.bufGen != expectedGen {
		return nil, 0, false
	}

	gen := c.bufGen
	buffer := c.buffer
	c.bufGen = 0
	c.buffer = make(map[string]ContactItem)
	c.expected = 0
	c.received = 0
	if c.bufTimer != nil {
		c.bufTimer.Stop()
		c.bufTimer = nil
	}

	return buffer, gen, true
}

func (c *contactSyncer) schedulePending(exten string, onFire func()) {
	c.reqMu.Lock()
	defer c.reqMu.Unlock()

	if c.pendingEndpoints == nil {
		c.pendingEndpoints = make(map[string]struct{})
	}

	c.pendingEndpoints[exten] = struct{}{}

	if c.syncTimer != nil {
		return
	}

	c.syncTimer = time.AfterFunc(contactSyncCoalesceDelay, onFire)
}

func (c *contactSyncer) drainPending() map[string]struct{} {
	c.reqMu.Lock()
	defer c.reqMu.Unlock()

	pending := c.pendingEndpoints
	c.pendingEndpoints = make(map[string]struct{})
	if c.syncTimer != nil {
		c.syncTimer.Stop()
		c.syncTimer = nil
	}

	return pending
}

// requestContacts Contact 및 UserAgent 조회를 위해 PJSIPShowContacts 액션을 전송합니다.
func (s *SyncService) requestContacts(ctx context.Context) {
	if s.ami == nil || ctx.Err() != nil {
		return
	}

	gen, ok := s.contacts.tryBeginRequest()
	if !ok {
		zap.S().Debug("[SyncService] Contact 목록 조회가 이미 진행 중이어서 완료 후 재요청을 예약합니다.")
		return
	}

	// Contact 버퍼 초기화 및 무응답 대비 타임아웃 타이머 시작
	s.contacts.resetBufferWithTimeout(gen, func() {
		zap.S().Warn("[SyncService] ContactList 타임아웃(5초). 수신된 Contact까지만 업데이트합니다.")
		s.flushContactBuffer(ctx, gen)
	})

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
		s.contacts.stopBufferTimer(gen)
		resync := s.contacts.finishRequest(gen)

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

	s.store.updateContactDetail(ctx, endpoint, userAgent, ip)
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
	storeItem := endpoint != "" && userAgent != "" && isAvailable

	item := ContactItem{
		Endpoint:  endpoint,
		UserAgent: userAgent,
		IPAddress: ip,
	}

	received, bufLen, expected, shouldFlush := s.contacts.recordItem(item, storeItem, func() {
		zap.S().Warn("[SyncService] ContactList 타임아웃(5초). 수신된 Contact까지만 업데이트합니다.")
		s.flushContactBuffer(ctx, 0)
	})

	switch {
	case endpoint == "" || userAgent == "":
		zap.S().Debugf("[ContactList] 필수 필드 누락으로 버퍼 저장 생략: Endpoint=%q, UserAgent=%q (수신: %d, 예상: %d)", endpoint, userAgent, received, expected)
	case !isAvailable:
		zap.S().Debugf("[ContactList] 비가용 Contact 무시: Endpoint=%s, Status=%q (수신: %d, 예상: %d)", endpoint, status, received, expected)
	default:
		zap.S().Debugf("[ContactList] 버퍼 저장: %s -> IP=%s, UA=%s (버퍼: %d, 수신: %d, 예상: %d)", endpoint, ip, userAgent, bufLen, received, expected)
	}

	if shouldFlush {
		s.flushContactBuffer(ctx, 0)
	}
}

// handlerContactListComplete Contact 조회 완료 이벤트를 처리합니다.
func (s *SyncService) handlerContactListComplete(ctx context.Context, msg ami.Message) {
	listItemsStr := msg["ListItems"]
	zap.S().Debugf("[ContactListComplete] 완료 이벤트 수신 (ListItems: %q)", listItemsStr)

	listItems, err := strconv.Atoi(listItemsStr)
	if err != nil {
		zap.S().Warnf("[ContactListComplete] ListItems 파싱 실패: %v. 즉시 업데이트합니다.", err)
		s.flushContactBuffer(ctx, 0)
		return
	}

	currentCount, shouldFlush := s.contacts.setExpected(listItems)
	if shouldFlush {
		s.flushContactBuffer(ctx, 0)
	} else {
		zap.S().Debugf("[ContactListComplete] 추가 Contact 대기 중 (예상: %d, 수신: %d)", listItems, currentCount)
	}
}

// flushContactBuffer 수집된 Contact 목록을 Pipeline으로 Redis에 일괄 업데이트하고 변경된 내선만 이벤트를 발행합니다.
func (s *SyncService) flushContactBuffer(ctx context.Context, expectedGen uint64) {
	buffer, gen, ok := s.contacts.drainBuffer(expectedGen)
	if !ok {
		return
	}

	resyncNeeded := s.contacts.finishRequest(gen)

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

	updatedCount := s.store.syncContactsBatch(ctx, contacts)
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

	s.tracker.recordContactUpdate(device, s.now())

	ipv4 := extractSipIPv4(uri)
	reachableState := parseContactState(state)

	zap.S().Debugf("[ContactState] 상태 매핑: %s ContactStatus=%s -> Reachable=%s", device, state, reachableState)

	// Reachability 상태 원자적 저장(기존 user_agent 보존) 및 이벤트 발행
	curUA := s.store.updateReachableState(ctx, device, reachableState, ipv4)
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

	s.contacts.schedulePending(exten, func() {
		s.flushPendingContactSync(ctx)
	})
}

// flushPendingContactSync 수집된 내선 수에 따라 단건(PJSIPShowEndpoint) 또는 전체(PJSIPShowContacts) Contact 조회를 실행합니다.
func (s *SyncService) flushPendingContactSync(ctx context.Context) {
	pending := s.contacts.drainPending()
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

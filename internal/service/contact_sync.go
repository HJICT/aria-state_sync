package service

import (
	"context"
	"errors"
	"sync"
	"time"

	ami "common_lib/asterisk"

	"go.uber.org/zap"
)

// contactSyncer 는 Contact 전체 조회(PJSIPShowContacts)의 진행 상태와 단건/배치 디바운스 스케줄링을 관리합니다.
// ContactList 이벤트 수집 자체는 listCollector가 회차(ActionID) 단위로 담당합니다.
//
// 같은 endpoint에 Contact가 여러 개(max_contacts>1)이면 수신 순서상 마지막 항목이 저장됩니다.
// 완료 판정은 항목 수가 아니라 수신한 ContactList 이벤트 수와 ListItems를 비교합니다.
type contactSyncer struct {
	reqMu            sync.Mutex
	requested        bool
	resyncNeeded     bool
	syncTimer        *time.Timer
	pendingEndpoints map[string]struct{}

	list *listCollector[ContactItem]
}

func newContactSyncer(onDone func(collectResult[ContactItem])) *contactSyncer {
	return &contactSyncer{
		pendingEndpoints: make(map[string]struct{}),
		list:             newListCollector(contactListTimeout, contactListMaxDuration, onDone),
	}
}

func (c *contactSyncer) stopTimers() {
	c.reqMu.Lock()
	if c.syncTimer != nil {
		c.syncTimer.Stop()
		c.syncTimer = nil
	}

	c.reqMu.Unlock()

	c.list.stop()
}

// tryBeginRequest 전체 조회가 진행 중이 아니면 진행 중으로 표시하고 true를 반환합니다.
// 이미 진행 중이면 완료 후 재요청하도록 예약하고 false를 반환합니다.
func (c *contactSyncer) tryBeginRequest() bool {
	c.reqMu.Lock()
	defer c.reqMu.Unlock()

	if c.requested {
		c.resyncNeeded = true
		return false
	}

	c.requested = true
	c.resyncNeeded = false

	return true
}

// finishRequest 전체 조회를 종료 상태로 되돌리고, 진행 중 재요청이 예약되었는지 반환합니다.
func (c *contactSyncer) finishRequest() bool {
	c.reqMu.Lock()
	defer c.reqMu.Unlock()

	c.requested = false
	resync := c.resyncNeeded
	c.resyncNeeded = false

	return resync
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

// requestContacts Contact 및 UserAgent 조회를 위해 PJSIPShowContacts 액션을 전송하고 새 수집 회차를 시작합니다.
func (s *SyncService) requestContacts(ctx context.Context) {
	if s.ami == nil || ctx.Err() != nil {
		return
	}

	if !s.contacts.tryBeginRequest() {
		zap.S().Debug("[SyncService] Contact 목록 조회가 이미 진행 중이어서 완료 후 재요청을 예약합니다.")
		return
	}

	zap.S().Info("[SyncService] UserAgent 갱신을 위해 Contact 목록(PJSIPShowContacts)을 요청합니다.")

	err := s.contacts.list.begin(func(onActionID func(string)) error {
		reqCtx, cancel := context.WithTimeout(ctx, amiActionTimeout)
		defer cancel()

		resp, err := s.ami.ActionContextWithID(reqCtx, ami.Message{"Action": "PJSIPShowContacts"}, onActionID)
		if err == nil {
			err = checkActionResponse(resp)
		}

		return err
	})
	if err == nil {
		return
	}

	resync := s.contacts.finishRequest()

	if ctx.Err() != nil {
		zap.S().Debugf("[SyncService] 종료 중이라 PJSIPShowContacts 요청을 중단합니다: %v", err)
		return
	}

	zap.S().Errorf("[SyncService] PJSIPShowContacts 요청 실패: %v", err)

	if resync {
		go s.run(func() { s.requestContacts(ctx) })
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

// handlerContactList Contact 정보 이벤트를 현재 수집 회차에 반영합니다.
func (s *SyncService) handlerContactList(_ context.Context, msg ami.Message) {
	endpoint := msg["Endpoint"]
	userAgent := msg["UserAgent"]
	viaAddr := msg["ViaAddr"]
	uri := msg["Uri"]
	status := msg["Status"]
	actionID := msg["ActionID"]

	ip := extractSipIPv4(uri)
	if ip == "" && viaAddr != "" {
		ip = extractIPFromHostPort(viaAddr)
	}

	isAvailable := status == "" || parseContactState(status) == ReachableStateAvailable
	storeItem := endpoint != "" && userAgent != "" && isAvailable

	info := s.contacts.list.add(actionID, endpoint, ContactItem{
		Endpoint:  endpoint,
		UserAgent: userAgent,
		IPAddress: ip,
	}, storeItem)
	if !info.Accepted {
		zap.S().Debugf("[ContactList] 현재 Contact 조회 회차의 이벤트가 아니어서 폐기합니다. (Endpoint=%q, ActionID=%q)", endpoint, actionID)
		return
	}

	switch {
	case endpoint == "" || userAgent == "":
		zap.S().Debugf("[ContactList] 필수 필드 누락으로 버퍼 저장 생략: Endpoint=%q, UserAgent=%q (수신: %d, 예상: %d)", endpoint, userAgent, info.Received, info.Expected)
	case !isAvailable:
		zap.S().Debugf("[ContactList] 비가용 Contact 무시: Endpoint=%s, Status=%q (수신: %d, 예상: %d)", endpoint, status, info.Received, info.Expected)
	default:
		zap.S().Debugf("[ContactList] 버퍼 저장: %s -> IP=%s, UA=%s (수신: %d, 예상: %d)", endpoint, ip, userAgent, info.Received, info.Expected)
	}
}

// handlerContactListComplete Contact 조회 완료 이벤트를 처리합니다.
// 수신한 이벤트 수가 ListItems에 도달하면 회차가 종료되어 onContactRoundDone이 호출됩니다.
func (s *SyncService) handlerContactListComplete(_ context.Context, msg ami.Message) {
	listItems := msg["ListItems"]
	actionID := msg["ActionID"]

	zap.S().Debugf("[ContactListComplete] 완료 이벤트 수신 (ListItems: %q)", listItems)

	received, expected, err := s.contacts.list.complete(actionID, listItems)

	switch {
	case errors.Is(err, errNoRound):
		zap.S().Debugf("[ContactListComplete] 현재 Contact 조회 회차의 이벤트가 아니어서 폐기합니다. (ActionID=%q)", actionID)
	case err != nil:
		zap.S().Warnf("[ContactListComplete] ListItems 해석 실패: %v. 수신된 데이터만 즉시 업데이트합니다.", err)
	default:
		zap.S().Debugf("[ContactListComplete] 수신 %d / 예상 %d", received, expected)
	}
}

// onContactRoundDone 종료된 Contact 조회 회차의 결과를 Redis에 일괄 반영하고 변경된 내선만 이벤트를 발행합니다.
// 조회 중 재요청이 예약되었다면 이어서 다시 요청합니다.
func (s *SyncService) onContactRoundDone(res collectResult[ContactItem]) {
	s.run(func() {
		ctx := s.runCtx()

		resync := s.contacts.finishRequest()

		defer func() {
			if resync && ctx.Err() == nil {
				go s.run(func() { s.requestContacts(ctx) })
			}
		}()

		if !res.Complete {
			zap.S().Warnf("[SyncService] ContactList를 끝까지 수신하지 못했습니다. 수신된 Contact %d개까지만 업데이트합니다.", len(res.Items))
		}

		if len(res.Items) == 0 || ctx.Err() != nil {
			zap.S().Debug("[SyncService] Contact 버퍼가 비어 있거나 컨텍스트가 종료되어 업데이트를 건너뜁니다.")
			return
		}

		zap.S().Infof("[ContactList] Redis에 Contact %d개를 업데이트합니다. (Pipeline)", len(res.Items))

		contacts := make([]ContactItem, 0, len(res.Items))
		for _, item := range res.Items {
			contacts = append(contacts, item)
		}

		updatedCount := s.store.syncContactsBatch(ctx, contacts)
		zap.S().Infof("[ContactList] Contact %d건 확인 완료 (변경: %d건)", len(contacts), updatedCount)
	})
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

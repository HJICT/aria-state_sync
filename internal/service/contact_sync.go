package service

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	ami "common_lib/asterisk"

	"go.uber.org/zap"
)

// contactSyncer 는 단말 등록 이벤트의 Contact 조회 디바운스 스케줄링을 관리합니다.
// ContactList 이벤트 수집은 listCollector가 회차(ActionID) 단위로 담당하며, 조회 자체는 이벤트 워커(contactLoop)가 실행합니다.
//
// 같은 endpoint에 Contact가 여러 개(max_contacts>1)이면 수신 순서상 마지막 항목이 저장됩니다.
// 완료 판정은 항목 수가 아니라 수신한 ContactList 이벤트 수와 ListItems를 비교합니다.
type contactSyncer struct {
	reqMu            sync.Mutex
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

// requeue 조회에 실패한 내선을 대기열에 되돌립니다. 재조회 시점은 동기화 루프가 정하므로 타이머는 만들지 않습니다.
func (c *contactSyncer) requeue(extens map[string]struct{}) {
	c.reqMu.Lock()
	defer c.reqMu.Unlock()

	for exten := range extens {
		c.pendingEndpoints[exten] = struct{}{}
	}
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

// requestEndpointDetail 단일 내선의 UserAgent 및 Contact 상세 조회를 위해 PJSIPShowEndpoint 액션을 전송합니다.
// 응답(ContactStatusDetail 이벤트)은 이벤트 고루틴에서 반영됩니다.
func (s *SyncService) requestEndpointDetail(ctx context.Context, exten string) error {
	if s.sendSimple == nil {
		return errNoAMI
	}

	zap.S().Debugf("[SyncService] 단말 UserAgent 갱신을 위해 PJSIPShowEndpoint를 요청합니다. (Endpoint: %s)", exten)

	reqCtx, cancel := context.WithTimeout(ctx, amiActionTimeout)
	defer cancel()

	resp, err := s.sendSimple(reqCtx, ami.Message{
		"Action":   "PJSIPShowEndpoint",
		"Endpoint": exten,
	})
	if err == nil {
		err = checkActionResponse(resp)
	}

	if err != nil {
		zap.S().Errorf("[SyncService] PJSIPShowEndpoint 요청 실패 (Endpoint: %s): %v", exten, err)
	}

	return err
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

	item := ContactItem{Endpoint: endpoint, UserAgent: userAgent, IPAddress: ip}

	// 전체 동기화와 이벤트 워커가 각자의 수집기로 회차를 진행하며, ActionID가 일치하는 쪽만 받아들입니다.
	info := s.fullContacts.add(actionID, endpoint, item, storeItem)
	if !info.Accepted {
		info = s.contacts.list.add(actionID, endpoint, item, storeItem)
	}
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

	received, expected, err := s.fullContacts.complete(actionID, listItems)
	if errors.Is(err, errNoRound) {
		received, expected, err = s.contacts.list.complete(actionID, listItems)
	}

	switch {
	case errors.Is(err, errNoRound):
		zap.S().Debugf("[ContactListComplete] 현재 Contact 조회 회차의 이벤트가 아니어서 폐기합니다. (ActionID=%q)", actionID)
	case err != nil:
		zap.S().Warnf("[ContactListComplete] ListItems 해석 실패: %v. 수신된 데이터만 즉시 업데이트합니다.", err)
	default:
		zap.S().Debugf("[ContactListComplete] 수신 %d / 예상 %d", received, expected)
	}
}

// onContactRoundDone 이벤트 워커의 Contact 목록 회차 결과를 Redis에 일괄 반영(변경된 내선만 이벤트 발행)한 뒤,
// 기다리는 워커에 완료 여부를 알립니다. Contact 조회는 단말을 삭제하지 않습니다.
func (s *SyncService) onContactRoundDone(res collectResult[ContactItem]) {
	s.run(func() {
		defer logApplyElapsed("ContactList(이벤트 조회)", len(res.Items), time.Now())

		s.applyContactItems(s.runCtx(), res)
		notifyRoundDone(s.contactsDone, res.Complete)
	})
}

// onFullContactRoundDone 전체 동기화의 Contact 목록 회차 결과를 반영한 뒤 동기화 루프에 완료 여부를 알립니다.
func (s *SyncService) onFullContactRoundDone(res collectResult[ContactItem]) {
	s.run(func() {
		defer logApplyElapsed("ContactList(전체 동기화)", len(res.Items), time.Now())

		s.applyContactItems(s.runCtx(), res)
		notifyRoundDone(s.fullContactsDone, res.Complete)
	})
}

func (s *SyncService) applyContactItems(ctx context.Context, res collectResult[ContactItem]) {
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

	ipv4 := extractSipIPv4(uri)
	reachableState := parseContactState(state)

	// 이벤트 시각을 기록합니다. 가용 상태(등록)이면 신규 단말을 추가하고 진행 중인 전체 동기화의 삭제 정리에서 제외하며,
	// 그 외 상태는 알려진 단말만 처리합니다. (완전한 목록은 마지막 항목을 받는 시점에 같은 AMI 이벤트 고루틴에서 반영되므로 동시에 돌지 않습니다. 시간 초과로 끝난 불완전 회차는 타이머 고루틴에서 반영되지만 삭제 정리를 하지 않습니다)
	if !s.tracker.recordContactUpdate(device, reachableState == ReachableStateAvailable, s.now()) {
		zap.S().Debugf("[ContactState] 알려지지 않은 단말의 비가용 이벤트 무시: %s ContactStatus=%s", device, state)
		return
	}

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

// triggerDebouncedContactSync 단말 등록/갱신 발생 시 1초 고정 윈도우로 내선을 모은 뒤 이벤트 워커에 UA 조회를 요청합니다.
// 조회(단건 또는 목록)는 이벤트 워커(contactLoop)가 단일 고루틴에서 실행하며, 실패하면 retryDelay 뒤 다시 조회합니다.
func (s *SyncService) triggerDebouncedContactSync(_ context.Context, exten string) {
	if exten == "" {
		return
	}

	s.contacts.schedulePending(exten, s.requestContactSync)
}

// syncPendingContacts 대기 중인 내선의 UserAgent/IP를 조회합니다. (이벤트 워커 contactLoop 전용)
// 내선이 많으면 Contact 목록(PJSIPShowContacts) 한 번으로, 적으면 내선별 단건(PJSIPShowEndpoint)으로 조회합니다.
// 실패한 내선은 대기열에 되돌리고 오류를 반환해 워커가 retryDelay 뒤 다시 조회하게 합니다.
func (s *SyncService) syncPendingContacts(ctx context.Context) error {
	pending := s.contacts.drainPending()
	if len(pending) == 0 {
		return nil
	}

	if len(pending) > contactSyncBatchThreshold {
		zap.S().Infof("[SyncService] 다수 단말(%d개)의 Contact 갱신이 감지되어 Contact 목록으로 조회합니다.", len(pending))

		if err := s.syncContactList(ctx, s.contacts.list, s.contactsDone); err != nil {
			s.contacts.requeue(pending)
			return err
		}

		return nil
	}

	failed := make(map[string]struct{})

	aborted := false

	for exten := range pending {
		// 전송 오류·타임아웃이 한 번 나면 AMI가 응답하지 않는 것이므로 남은 내선은 조회하지 않고 대기열에 되돌립니다.
		// (내선마다 타임아웃을 기다리며 워커가 오래 막히지 않도록)
		if aborted || ctx.Err() != nil {
			failed[exten] = struct{}{}
			continue
		}

		if err := s.requestEndpointDetail(ctx, exten); err != nil {
			failed[exten] = struct{}{}

			if !errors.Is(err, errAMIResponse) {
				aborted = true
			}
		}
	}

	if len(failed) == 0 {
		return nil
	}

	s.contacts.requeue(failed)

	return fmt.Errorf("단말 %d개의 UserAgent 조회 실패", len(failed))
}

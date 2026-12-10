package service

import (
	"context"
	"errors"
	"time"

	ami "common_lib/asterisk"

	"go.uber.org/zap"
)

// triggerFullSync 전체 상태 동기화 요청(PJSIPShowEndpoints)을 전송하고 새 수집 회차를 시작합니다.
// 이전 회차의 수집 데이터와 타이머는 폐기됩니다.
//
// 요청이 실패(응답 타임아웃 등)하면 늦게 도착하는 이벤트는 어느 요청의 것인지 알 수 없어 폐기되므로,
// 다음 주기 동기화를 기다리지 않고 짧은 간격으로 유한 횟수만 재시도합니다.
func (s *SyncService) triggerFullSync(ctx context.Context) {
	s.triggerFullSyncAttempt(ctx, 1)
}

func (s *SyncService) triggerFullSyncAttempt(ctx context.Context, attempt int) {
	if s.ami == nil || ctx.Err() != nil {
		return
	}

	// 대기 중인 재시도가 있다면 이번 시도가 대신합니다.
	s.cancelFullSyncRetry()

	s.tracker.markSyncStarted(s.now())

	zap.S().Info("[SyncService] 전체 동기화 요청(PJSIPShowEndpoints)을 전송합니다.")

	err := s.endpoints.begin(func(onActionID func(string)) error {
		reqCtx, cancel := context.WithTimeout(ctx, amiActionTimeout)
		defer cancel()

		resp, err := s.ami.ActionContextWithID(reqCtx, ami.Message{"Action": "PJSIPShowEndpoints"}, onActionID)
		if err == nil {
			err = checkActionResponse(resp)
		}

		return err
	})
	if err == nil {
		return
	}

	if ctx.Err() != nil {
		zap.S().Debugf("[SyncService] 종료 중이라 PJSIPShowEndpoints 요청을 중단합니다: %v", err)
		return
	}

	zap.S().Errorf("[SyncService] PJSIPShowEndpoints 요청 실패: %v", err)
	s.scheduleFullSyncRetry(ctx, attempt)
}

// scheduleFullSyncRetry 실패한 전체 동기화를 유한 횟수만 재시도합니다.
// 그 사이 다른 경로(주기 동기화, 재접속)가 새로 시작하면 취소되고, Stop 시에도 취소됩니다.
func (s *SyncService) scheduleFullSyncRetry(ctx context.Context, attempt int) {
	if attempt >= fullSyncMaxAttempts {
		zap.S().Errorf("[SyncService] 전체 동기화 요청이 %d회 연속 실패했습니다. 다음 주기 동기화까지 대기합니다.", attempt)
		return
	}

	zap.S().Warnf("[SyncService] 전체 동기화 요청 실패. %v 후 재시도합니다. (시도 %d/%d)", fullSyncRetryDelay, attempt, fullSyncMaxAttempts)

	s.retryMu.Lock()
	defer s.retryMu.Unlock()

	if s.retryTimer != nil {
		s.retryTimer.Stop()
	}

	s.retryTimer = time.AfterFunc(fullSyncRetryDelay, func() {
		s.run(func() { s.triggerFullSyncAttempt(ctx, attempt+1) })
	})
}

func (s *SyncService) cancelFullSyncRetry() {
	s.retryMu.Lock()
	defer s.retryMu.Unlock()

	if s.retryTimer != nil {
		s.retryTimer.Stop()
		s.retryTimer = nil
	}
}

// handlerEndpointList 장치의 초기 상태 정보 이벤트를 처리합니다.
func (s *SyncService) handlerEndpointList(_ context.Context, msg ami.Message) {
	device := msg["ObjectName"]
	state := msg["DeviceState"]
	contacts := msg["Contacts"]
	actionID := msg["ActionID"]

	if device == "" || state == "" {
		zap.S().Warnf("[EndPointList] 이벤트에 사용 가능한 데이터가 없습니다. (ObjectName=%q, DeviceState=%q)", device, state)

		// 저장은 하지 않지만 수신 수에는 포함해야 Complete 이벤트의 ListItems와 맞아 완전한 목록으로 판정됩니다.
		// ObjectName이 있으면 키만 기록해 삭제 단말 정리에서 보호합니다.
		s.endpoints.add(actionID, device, EndpointData{}, false)

		return
	}

	ipaddr := extractSipIPv4(contacts)
	deviceState := parseDeviceState(state)

	reachableState := ReachableStateAvailable
	if deviceState == DeviceStateUnavailable {
		reachableState = ReachableStateUnavailable
	}

	info := s.endpoints.add(actionID, device, EndpointData{
		DeviceState:    deviceState,
		ReachableState: reachableState,
		IPAddress:      ipaddr,
	}, true)
	if !info.Accepted {
		zap.S().Debugf("[EndPointList] 현재 동기화 회차의 이벤트가 아니어서 폐기합니다. (ObjectName=%s, ActionID=%q)", device, actionID)
		return
	}

	zap.S().Debugf("[EndPointList] 버퍼 저장: %s -> DeviceState=%s, Reachable=%s, IP=%s (수신: %d, 예상: %d)",
		device, deviceState, reachableState, ipaddr, info.Received, info.Expected)
}

// handlerEndpointListComplete 장치 초기 상태 조회 완료 이벤트를 처리합니다.
// 수신한 이벤트 수가 ListItems에 도달하면 회차가 완전한 목록으로 종료되어 onEndpointRoundDone이 호출됩니다.
func (s *SyncService) handlerEndpointListComplete(_ context.Context, msg ami.Message) {
	listItems := msg["ListItems"]
	actionID := msg["ActionID"]

	zap.S().Debugf("[EndPointListComplete] 완료 이벤트 수신 (ListItems: %q)", listItems)

	received, expected, err := s.endpoints.complete(actionID, listItems)

	switch {
	case errors.Is(err, errNoRound):
		zap.S().Debugf("[EndPointListComplete] 현재 동기화 회차의 이벤트가 아니어서 폐기합니다. (ActionID=%q)", actionID)
	case err != nil:
		zap.S().Warnf("[EndPointListComplete] ListItems 해석 실패: %v. 수신된 데이터만 즉시 업데이트합니다. (삭제 단말 정리는 건너뜁니다)", err)
	default:
		zap.S().Debugf("[EndPointListComplete] 수신 %d / 예상 %d", received, expected)
	}
}

// onEndpointRoundDone 종료된 EndpointList 회차의 결과를 반영합니다.
// 완전한 목록(complete)일 때만 삭제된 단말을 정리합니다. 타임아웃 등으로 일부만 수신한 목록을 기준으로 정리하면
// 수신하지 못한 정상 단말의 키까지 삭제되기 때문입니다.
func (s *SyncService) onEndpointRoundDone(res collectResult[EndpointData]) {
	s.run(func() {
		if !res.Complete {
			zap.S().Warnf("[SyncService] EndpointList를 끝까지 수신하지 못했습니다. 수신된 %d개까지만 업데이트합니다. (삭제 단말 정리는 건너뜁니다)", len(res.Items))
		}

		s.flushEndpointItems(s.runCtx(), res)
	})
}

// flushEndpointItems 조회된 단말 기준으로 tracker와 Redis를 갱신하고 삭제된 단말을 정리한 뒤, 갱신이 있었다면 ContactList 조회를 요청합니다.
func (s *SyncService) flushEndpointItems(ctx context.Context, res collectResult[EndpointData]) {
	if len(res.Keys) == 0 && !res.Complete {
		zap.S().Debug("[SyncService] 단말 버퍼가 비어 있어 업데이트를 건너뜁니다.")
		return
	}

	if !s.applyEndpointItems(ctx, res) {
		return
	}

	// 이후 ContactList로 UserAgent 값을 업데이트 (AMI 요청이므로 flushMu 밖에서 수행)
	s.requestContacts(ctx)
}

// applyEndpointItems 단말 목록을 tracker와 Redis에 반영합니다. 반영 구간은 flushMu로 직렬화합니다.
// Redis에 갱신한 단말이 있으면 true를 반환합니다.
func (s *SyncService) applyEndpointItems(ctx context.Context, res collectResult[EndpointData]) bool {
	s.flushMu.Lock()
	defer s.flushMu.Unlock()

	// 1. 알려진 엔드포인트 목록 갱신 및 Asterisk에서 삭제된 단말 제거
	s.tracker.updateKnownEndpoints(res.Keys, res.Complete)

	if res.Complete {
		// ListItems: 0 처럼 목록이 비어 있어도 완전한 목록이면 모든 단말이 삭제된 것이므로 정리합니다.
		s.store.cleanupDeletedEndpoints(ctx, res.Keys)
		s.tracker.pruneDeletedViews(res.Keys)
	}

	if len(res.Items) == 0 {
		zap.S().Debug("[SyncService] 업데이트할 단말이 없어 Redis 갱신을 건너뜁니다.")
		return false
	}

	// 2. 조회된 단말 기준으로 Redis 일괄 업데이트 (Pipeline 배치 처리)
	zap.S().Infof("[SyncService] Redis에 단말 %d개를 업데이트합니다. (Pipeline)", len(res.Items))

	s.store.syncEndpointsBatch(
		ctx,
		res.Items,
		func(exten string, state DeviceState) (deviceStateSnapshot, bool) {
			return s.tracker.applyFullSyncDeviceState(exten, state, s.now())
		},
		s.tracker.shouldSyncFullSyncReachability,
	)

	return true
}

package service

import (
	"context"
	"errors"
	"time"

	ami "common_lib/asterisk"

	"go.uber.org/zap"
)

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

// onEndpointRoundDone 종료된 EndpointList 회차의 결과를 반영한 뒤, 기다리는 동기화 루프에 완료 여부를 알립니다.
// 완전한 목록(complete)일 때만 삭제된 단말을 정리합니다. 타임아웃 등으로 일부만 수신한 목록을 기준으로 정리하면
// 수신하지 못한 정상 단말의 키까지 삭제되기 때문입니다.
func (s *SyncService) onEndpointRoundDone(res collectResult[EndpointData]) {
	s.run(func() {
		if !res.Complete {
			zap.S().Warnf("[SyncService] EndpointList를 끝까지 수신하지 못했습니다. 수신된 %d개까지만 업데이트합니다. (삭제 단말 정리는 건너뜁니다)", len(res.Items))
		}

		defer logApplyElapsed("EndpointList", len(res.Items), time.Now())

		s.flushEndpointItems(s.runCtx(), res)
		notifyRoundDone(s.endpointsDone, res.Complete)
	})
}

// flushEndpointItems 조회된 단말 기준으로 tracker와 Redis를 갱신하고, 완전한 목록이면 삭제된 단말을 정리합니다.
func (s *SyncService) flushEndpointItems(ctx context.Context, res collectResult[EndpointData]) {
	if len(res.Keys) == 0 && !res.Complete {
		zap.S().Debug("[SyncService] 단말 버퍼가 비어 있어 업데이트를 건너뜁니다.")
		return
	}

	s.applyEndpointItems(ctx, res)
}

// applyEndpointItems 단말 목록을 tracker와 Redis에 반영합니다. 반영 구간은 flushMu로 직렬화합니다.
func (s *SyncService) applyEndpointItems(ctx context.Context, res collectResult[EndpointData]) {
	s.flushMu.Lock()
	defer s.flushMu.Unlock()

	// 1. 알려진 단말 목록 갱신. 완전한 목록이면 Asterisk에서 삭제된 단말도 제거합니다. (삭제는 여기서만 일어납니다)
	// 이 회차 요청 이후 실시간 이벤트로 추가·갱신된 단말은 스냅샷에 없을 수 있으므로 삭제 대상에서 제외합니다.
	// 완전한 회차(Complete)는 마지막 항목을 받는 AMI 이벤트 고루틴에서 반영되므로, 아래 보호 집합 계산과 갱신·삭제 사이에 이벤트 핸들러가 끼어들지 않습니다.
	// 시간 초과로 끝나는 불완전 회차는 타이머 고루틴에서 실행될 수 있으나 삭제 정리를 하지 않고 알려진 단말에 합치기만 합니다.
	keep := res.Keys
	if res.Complete {
		keep = withRegistered(res.Keys, s.tracker.eventsSince(res.StartedAt))
	}

	s.tracker.updateKnownEndpoints(keep, res.Complete)

	if res.Complete {
		// ListItems: 0 처럼 목록이 비어 있어도 완전한 목록이면 모든 단말이 삭제된 것이므로 정리합니다.
		s.store.cleanupDeletedEndpoints(ctx, keep)
		s.tracker.pruneDeletedViews(keep)
	}

	if len(res.Items) == 0 {
		zap.S().Debug("[SyncService] 업데이트할 단말이 없어 Redis 갱신을 건너뜁니다.")
		return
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
}

// withRegistered 스냅샷 키 집합에 실시간 이벤트로 추가·갱신된 단말을 합친 새 집합을 반환합니다. 입력 집합은 변경하지 않습니다.
func withRegistered(keys, registered map[string]struct{}) map[string]struct{} {
	if len(registered) == 0 {
		return keys
	}

	out := make(map[string]struct{}, len(keys)+len(registered))
	for k := range keys {
		out[k] = struct{}{}
	}

	for k := range registered {
		out[k] = struct{}{}
	}

	return out
}

// logApplyElapsed 목록 결과를 반영하는 데 걸린 시간을 남깁니다.
// 반영은 AMI 이벤트 고루틴에서 실행되므로 이 시간만큼 뒤따르는 실시간 이벤트 처리가 지연됩니다.
// 지연이 길면(1초 이상) Warn으로 남겨 구조 변경 필요 여부를 판단할 수 있게 합니다.
func logApplyElapsed(kind string, items int, startedAt time.Time) {
	elapsed := time.Since(startedAt)

	if elapsed >= time.Second {
		zap.S().Warnf("[SyncService] %s 반영에 %s 걸렸습니다. (항목 %d개) 이 시간 동안 실시간 이벤트 처리가 지연되었습니다.", kind, elapsed.Round(time.Millisecond), items)
		return
	}

	zap.S().Infof("[SyncService] %s 반영 완료: %s (항목 %d개)", kind, elapsed.Round(time.Millisecond), items)
}

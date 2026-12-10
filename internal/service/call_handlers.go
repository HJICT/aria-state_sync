package service

import (
	"context"
	"strconv"

	ami "common_lib/asterisk"
	"common_lib/logger"

	"go.uber.org/zap"
)

// handlerDeviceStateChange Asterisk 집계 단말 상태(DeviceStateChange) 이벤트를 처리합니다.
func (s *SyncService) handlerDeviceStateChange(ctx context.Context, msg ami.Message) {
	exten := extractExtenFromDevice(msg["Device"])
	stateStr := msg["State"]

	if exten == "" || stateStr == "" {
		zap.S().Debugf("[DeviceStateChange] 처리 대상이 아닌 장치 이벤트 무시: Device=%q, State=%q", msg["Device"], stateStr)
		return
	}

	// INVALID는 Asterisk가 모르는 장치(삭제·설정 변경 중 등)라는 뜻입니다. 삭제 판단은 전체 동기화에서만 하므로 상태에 반영하지 않습니다.
	if isInvalidDeviceState(stateStr) {
		zap.S().Debugf("[DeviceStateChange] INVALID 장치 상태 무시: Device=%q", msg["Device"])
		return
	}

	newState := parseDeviceState(stateStr)
	snap, allowed := s.tracker.applyDeviceStateChange(exten, newState, s.now())
	if !allowed {
		zap.S().Debugf("[DeviceStateChange] 알려지지 않은 단말 이벤트 무시: Device=%q, State=%q", msg["Device"], stateStr)
		return
	}

	logger.Verbosef("[DeviceStateChange] 상세: Device=%s, State=%s -> %s, Connected=%s(%s)",
		msg["Device"], stateStr, snap.state, snap.connectedLineNum, snap.connectedLineName)
	zap.S().Infof("[DeviceStateChange] %s(%s) -> %s", exten, snap.state, snap.connectedLineNum)

	s.store.syncDeviceStateIfChanged(ctx, exten, snap)
}

// handlerNewChannel 채널 생성(Newchannel) 시 채널 메타정보를 초기화합니다.
func (s *SyncService) handlerNewChannel(ctx context.Context, msg ami.Message) {
	exten := extractExtenFromChannel(msg["Channel"])
	uid := msg["Uniqueid"]

	if exten == "" || uid == "" {
		return
	}

	stateInt, _ := strconv.Atoi(msg["ChannelState"])
	cidNum := normalizeConnectedLine(msg["ConnectedLineNum"])
	cidName := normalizeConnectedLine(msg["ConnectedLineName"])

	snap, _, shouldPublish := s.tracker.upsertChannelMeta(exten, uid, s.now(), func(ch *chanMeta) {
		ch.chanState = stateInt
		if cidNum != "" {
			ch.cidNum = cidNum
		}

		if cidName != "" {
			ch.cidName = cidName
		}
	})

	if shouldPublish {
		s.store.syncDeviceStateIfChanged(ctx, exten, snap)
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

	stateInt, err := strconv.Atoi(stateStr)
	if err != nil {
		zap.S().Warnf("[NewState] ChannelState 숫자 변환 실패: %v", err)
		return
	}

	cidNum := normalizeConnectedLine(msg["ConnectedLineNum"])
	cidName := normalizeConnectedLine(msg["ConnectedLineName"])

	snap, allowed, shouldPublish := s.tracker.upsertChannelMeta(exten, uid, s.now(), func(ch *chanMeta) {
		ch.chanState = stateInt
		if cidNum != "" {
			ch.cidNum = cidNum
		}

		if cidName != "" {
			ch.cidName = cidName
		}
	})
	if !allowed {
		zap.S().Debugf("[NewState] 알려지지 않은 단말 채널 무시: Exten=%s, Channel=%q", exten, msg["Channel"])
		return
	}

	logger.Verbosef("[NewState] 상세: Channel=%s, Uniqueid=%s, ChannelState=%d, Connected=%s(%q)",
		msg["Channel"], uid, stateInt, cidNum, cidName)

	if shouldPublish {
		s.store.syncDeviceStateIfChanged(ctx, exten, snap)
	}
}

// handlerNewConnectedLine 통화 중 상대방 정보 변경(NewConnectedLine) 이벤트를 처리합니다.
func (s *SyncService) handlerNewConnectedLine(ctx context.Context, msg ami.Message) {
	exten := extractExtenFromChannel(msg["Channel"])
	uid := msg["Uniqueid"]

	if exten == "" || uid == "" {
		return
	}

	cidNum := normalizeConnectedLine(msg["ConnectedLineNum"])
	cidName := normalizeConnectedLine(msg["ConnectedLineName"])

	snap, allowed, shouldPublish := s.tracker.upsertChannelMeta(exten, uid, s.now(), func(ch *chanMeta) {
		ch.cidNum = cidNum
		ch.cidName = cidName
	})
	if !allowed {
		return
	}

	logger.Verbosef("[NewConnectedLine] 상세: Channel=%s, Uniqueid=%s, Connected=%s(%q)",
		msg["Channel"], uid, cidNum, cidName)

	if shouldPublish {
		s.store.syncDeviceStateIfChanged(ctx, exten, snap)
	}
}

// handlerHoldChange 보류/보류해제(Hold/Unhold) 시 추적 중인 채널의 보류 플래그를 갱신합니다.
// 미추적 Uniqueid에 대해서는 빈 메타를 생성하지 않아 재기동 직후 보존된 Redis 통화 메타가 덮이는 것을 방지합니다.
func (s *SyncService) handlerHoldChange(ctx context.Context, msg ami.Message, onHold bool) {
	uid := msg["Uniqueid"]
	if uid == "" {
		return
	}

	exten, snap, shouldPublish := s.tracker.applyHoldChange(msg["Channel"], uid, onHold, s.now())
	if shouldPublish {
		s.store.syncDeviceStateIfChanged(ctx, exten, snap)
	}
}

// handlerRename 채널 이름 변경(Rename: Masquerade/Pickup/Zombie 등) 시 채널 소유 내선을 재매핑합니다.
func (s *SyncService) handlerRename(ctx context.Context, msg ami.Message) {
	uid := msg["Uniqueid"]
	if uid == "" {
		return
	}

	outcome := s.tracker.applyRename(msg["Channel"], msg["Newname"], uid, s.now())

	if outcome.pubOld && outcome.oldExten != outcome.newExten {
		s.store.syncDeviceStateIfChanged(ctx, outcome.oldExten, outcome.oldSnap)
	}

	if outcome.pubNew {
		s.store.syncDeviceStateIfChanged(ctx, outcome.newExten, outcome.newSnap)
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

	exten, snap, shouldPublish := s.tracker.applyHangup(msg["Channel"], uid)
	if exten == "" {
		return
	}

	logger.Verbosef("[Hangup] 상세: Channel=%s, Uniqueid=%s, Cause=%s(%s)",
		msg["Channel"], uid, msg["Cause"], msg["Cause-txt"])

	if shouldPublish {
		s.store.syncDeviceStateIfChanged(ctx, exten, snap)
	}
}

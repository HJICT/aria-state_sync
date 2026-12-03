package service

import (
	"context"
	"time"

	ami "common_lib/asterisk"
	"common_lib/redis"

	"go.uber.org/zap"
)

// SyncService Asterisk의 상태 정보를 Redis로 동기화하는 비즈니스 로직을 담당합니다.
type SyncService struct {
	ami          *ami.AmiClient
	syncInterval time.Duration

	endpoints *endpointBuffer
	contacts  *contactSyncer
	tracker   *stateTracker
	store     *redisStore

	nowFunc func() time.Time
}

// NewSyncService 새로운 SyncService 인스턴스를 생성합니다.
func NewSyncService(ami *ami.AmiClient, redis *redis.RedisClient, syncInterval time.Duration) *SyncService {
	if syncInterval <= 0 {
		syncInterval = time.Hour
	}

	svc := &SyncService{
		ami:          ami,
		syncInterval: syncInterval,
		endpoints:    newEndpointBuffer(),
		contacts:     newContactSyncer(),
		tracker:      newStateTracker(),
		nowFunc:      time.Now,
	}
	svc.store = newRedisStore(redis, svc.now)

	return svc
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
	s.endpoints.stopTimer()
	s.contacts.stopTimers()
}

func (s *SyncService) now() time.Time {
	if s.nowFunc != nil {
		return s.nowFunc()
	}

	return time.Now()
}

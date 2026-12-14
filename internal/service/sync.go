package service

import (
	"context"
	"sync"
	"time"

	ami "common_lib/asterisk"
	"common_lib/redis"

	"go.uber.org/zap"
)

// SyncService Asterisk의 상태 정보를 Redis로 동기화하는 비즈니스 로직을 담당합니다.
type SyncService struct {
	ami          *ami.AmiClient
	syncInterval time.Duration
	retryDelay   time.Duration // 동기화 실패 시 재시도 간격 (기본 syncRetryDelay)

	flushMu      sync.Mutex // 단말 목록의 tracker/Redis 반영을 직렬화합니다.
	endpoints    *listCollector[EndpointData]
	contacts     *contactSyncer              // 이벤트 후 UserAgent 조회용 (대기 내선 + 이벤트 워커 전용 Contact 목록 수집기)
	fullContacts *listCollector[ContactItem] // 전체 동기화 전용 Contact 목록 수집기. ActionID로 이벤트 워커의 회차와 구분됩니다.
	tracker      *stateTracker
	store        *redisStore

	// sendAction 목록형 AMI 액션을 ActionID와 함께 전송합니다. (AmiClient.ActionContextWithID, 테스트에서 대체)
	sendAction func(ctx context.Context, action ami.Message, onActionID func(string)) (ami.Message, error)
	// sendSimple 단건 AMI 액션을 전송합니다. (AmiClient.ActionContext, 테스트에서 대체)
	sendSimple func(ctx context.Context, action ami.Message) (ami.Message, error)

	fullSyncReq      chan struct{} // 즉시 전체 동기화 요청 (AMI 재접속)
	contactSyncReq   chan struct{} // 단말 등록 이벤트 뒤 UserAgent 조회 요청 (대기 내선은 contacts.pendingEndpoints)
	endpointsDone    chan bool     // 단말 목록 회차 반영 완료 알림 (완전 여부)
	contactsDone     chan bool     // 이벤트 워커의 Contact 목록 회차 반영 완료 알림 (완전 여부)
	fullContactsDone chan bool     // 전체 동기화의 Contact 목록 회차 반영 완료 알림 (완전 여부)

	lifeMu  sync.Mutex         // ctx, cancel, stopped를 보호합니다.
	ctx     context.Context    // Start에서 설정되는 서비스 컨텍스트. 타이머 콜백이 사용합니다.
	cancel  context.CancelFunc // Stop에서 진행 중인 Redis/AMI 호출을 중단합니다.
	stopped bool
	wg      sync.WaitGroup // 주기 고루틴과 타이머/재시도 콜백이 실행하는 작업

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
		retryDelay:   syncRetryDelay,
		tracker:      newStateTracker(),
		nowFunc:      time.Now,

		fullSyncReq:      make(chan struct{}, 1),
		contactSyncReq:   make(chan struct{}, 1),
		endpointsDone:    make(chan bool, 1),
		contactsDone:     make(chan bool, 1),
		fullContactsDone: make(chan bool, 1),
	}
	if ami != nil {
		svc.sendAction = ami.ActionContextWithID
		svc.sendSimple = ami.ActionContext
	}
	svc.endpoints = newListCollector(endpointListTimeout, endpointListMaxDuration, svc.onEndpointRoundDone)
	svc.contacts = newContactSyncer(svc.onContactRoundDone)
	// 결과의 시작 시각을 tracker와 같은 시계로 기록해 오래된 결과 판별이 시계 교체(테스트)에도 일관되게 합니다.
	svc.endpoints.now = svc.now
	svc.contacts.list.now = svc.now
	svc.fullContacts = newListCollector(contactListTimeout, contactListMaxDuration, svc.onFullContactRoundDone)
	svc.fullContacts.now = svc.now
	svc.store = newRedisStore(redis, svc.now)

	return svc
}

// Start AMI 이벤트를 구독하고 Redis 동기화 로직을 실행합니다.
func (s *SyncService) Start(parent context.Context) {
	zap.S().Info("[SyncService] Asterisk-Redis 상태 동기화 서비스를 시작합니다.")

	ctx, cancel := context.WithCancel(parent)

	s.lifeMu.Lock()
	s.ctx, s.cancel = ctx, cancel
	s.lifeMu.Unlock()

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
		zap.S().Info("[SyncService] AMI 연결됨. 전체 상태 동기화를 요청합니다.")
		s.requestFullSync() // 이벤트 고루틴을 막지 않도록 동기화 루프에 넘깁니다.
	})

	// 전체 동기화 루프와 이벤트 후 UserAgent 조회 워커를 각각 단일 고루틴으로 실행합니다.
	s.wg.Go(func() { s.syncLoop(ctx) })
	s.wg.Go(func() { s.contactLoop(ctx) })
	context.AfterFunc(ctx, s.stopTimers)
}

// Stop 서비스를 정지합니다. 진행 중인 수집 회차와 타이머, 재시도를 폐기하고 서비스 컨텍스트를 취소해
// 진행 중인 AMI/Redis 호출을 중단시킵니다. 이후 타이머 콜백이 실행되어도 아무 작업도 하지 않습니다.
// AMI 연결을 닫기 전에 호출한 뒤 Wait로 실행 중인 작업이 끝나기를 기다리세요.
func (s *SyncService) Stop() {
	s.lifeMu.Lock()
	s.stopped = true
	cancel := s.cancel
	s.lifeMu.Unlock()

	if cancel != nil {
		cancel()
	}

	s.stopTimers()
}

// Wait Stop 이후 실행 중이던 주기 고루틴과 타이머 작업이 모두 끝날 때까지 기다립니다.
func (s *SyncService) Wait() {
	s.wg.Wait()
}

// run 타이머/재시도/수집 종료 콜백처럼 이벤트 루프 밖에서 실행되는 작업을 Wait가 기다릴 수 있도록 등록해 실행합니다.
// Stop 이후에는 실행하지 않습니다.
func (s *SyncService) run(fn func()) {
	s.lifeMu.Lock()
	if s.stopped {
		s.lifeMu.Unlock()
		return
	}

	s.wg.Add(1)
	s.lifeMu.Unlock()

	defer s.wg.Done()

	fn()
}

// runCtx 서비스 컨텍스트를 반환합니다. Start 전(테스트 등)에는 Background를 반환합니다.
func (s *SyncService) runCtx() context.Context {
	s.lifeMu.Lock()
	defer s.lifeMu.Unlock()

	if s.ctx == nil {
		return context.Background()
	}

	return s.ctx
}

// stopTimers 서비스 종료 시 활성화된 내부 타이머를 모두 정리합니다.
func (s *SyncService) stopTimers() {
	s.endpoints.stop()
	s.fullContacts.stop()
	s.contacts.stopTimers()
}

func (s *SyncService) now() time.Time {
	if s.nowFunc != nil {
		return s.nowFunc()
	}

	return time.Now()
}

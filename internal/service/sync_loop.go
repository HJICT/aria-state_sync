package service

import (
	"context"
	"errors"
	"time"

	ami "common_lib/asterisk"

	"go.uber.org/zap"
)

var (
	errNoAMI          = errors.New("AMI 클라이언트가 없습니다")
	errIncompleteList = errors.New("목록을 끝까지 수신하지 못했습니다")
)

// syncLoop 전체 동기화를 단일 고루틴에서 실행합니다.
//
//   - 전체 동기화(단말 목록 → Contact 목록)는 한 번에 하나만 진행됩니다. 다음 주기는 동기화가 끝난 뒤부터 잽니다.
//   - 실패(요청 오류, 목록 불완전)하면 retryDelay(기본 10초) 뒤 다시 시도하며, 성공할 때까지 반복합니다.
//   - AMI 재접속 시(requestFullSync) 대기 중인 주기를 기다리지 않고 즉시 전체 동기화합니다.
//
// 단말 삭제는 전체 동기화의 완전한 단말 목록을 반영할 때만 일어나며, 실시간 이벤트와 UA 조회는 추가·갱신만 합니다.
// 이벤트 후 UserAgent 조회는 별도의 단일 고루틴(contactLoop)이 처리하므로 전체 동기화가 길어져도 기다리지 않습니다.
func (s *SyncService) syncLoop(ctx context.Context) {
	zap.S().Infof("[SyncService] 전체 동기화 루프를 시작합니다. (주기: %v, 실패 시 재시도: %v)", s.syncInterval, s.retryDelay)

	next := time.NewTimer(s.syncInterval)
	defer next.Stop()

	for {
		select {
		case <-ctx.Done():
			zap.S().Info("[SyncService] 전체 동기화 루프를 종료합니다.")
			return

		case <-next.C:
			zap.S().Infof("[SyncService] 동기화 주기(%v) 도달. 전체 동기화를 실행합니다.", s.syncInterval)
			s.runFullSync(ctx, next)

		case <-s.fullSyncReq:
			s.runFullSync(ctx, next)
		}
	}
}

// contactLoop 단말 등록 이벤트 뒤 UserAgent 조회를 단일 고루틴에서 순서대로 실행합니다. (이벤트 워커)
// 대기 내선을 꺼내 단건 또는 목록으로 조회하며(전용 수집기 사용), 실패하면 retryDelay 뒤 다시 조회합니다.
func (s *SyncService) contactLoop(ctx context.Context) {
	var retry <-chan time.Time

	for {
		select {
		case <-ctx.Done():
			return

		case <-s.contactSyncReq:
			retry = s.runContactSync(ctx)

		case <-retry:
			retry = s.runContactSync(ctx)
		}
	}
}

// runFullSync 전체 동기화를 실행하고, 결과에 따라 다음 실행 시점(주기 또는 재시도)으로 타이머를 다시 맞춥니다.
func (s *SyncService) runFullSync(ctx context.Context, next *time.Timer) {
	err := s.fullSync(ctx)
	if ctx.Err() != nil {
		return
	}

	delay := s.syncInterval
	if err != nil {
		delay = s.retryDelay
		zap.S().Warnf("[SyncService] 전체 동기화 실패: %v. %v 후 재시도합니다.", err, delay)
	} else {
		zap.S().Infof("[SyncService] 전체 동기화 완료. 다음 동기화는 %v 후입니다.", delay)
	}

	resetTimer(next, delay)
}

// runContactSync 대기 중인 내선의 UserAgent를 조회하고, 실패하면 재조회 시점을 반환합니다.
func (s *SyncService) runContactSync(ctx context.Context) <-chan time.Time {
	err := s.syncPendingContacts(ctx)
	if err == nil || ctx.Err() != nil {
		return nil
	}

	zap.S().Warnf("[SyncService] UserAgent 조회 실패: %v. %v 후 다시 조회합니다.", err, s.retryDelay)

	return time.After(s.retryDelay)
}

// fullSync 단말 목록(PJSIPShowEndpoints)을 조회해 반영(삭제 단말 정리 포함)한 뒤 Contact 목록으로 UserAgent/IP를 갱신합니다.
// 단말 목록이 불완전하면 수신분만 반영하고(삭제 정리는 건너뜀) 오류를 반환합니다.
func (s *SyncService) fullSync(ctx context.Context) error {
	s.tracker.markSyncStarted(s.now())

	zap.S().Info("[SyncService] 전체 동기화 요청(PJSIPShowEndpoints)을 전송합니다.")

	complete, err := runListRound(ctx, s.endpoints, s.endpointsDone, s.listSender("PJSIPShowEndpoints"))
	if err != nil {
		return err
	}

	if !complete {
		return errIncompleteList
	}

	return s.syncContactList(ctx, s.fullContacts, s.fullContactsDone)
}

// syncContactList 수집기 c로 Contact 목록(PJSIPShowContacts)을 조회해 UserAgent/IP를 갱신합니다. 단말을 삭제하지 않습니다.
// 전체 동기화와 이벤트 워커가 각자의 수집기를 쓰므로 동시에 진행되어도 회차가 섞이지 않습니다.
func (s *SyncService) syncContactList(ctx context.Context, c *listCollector[ContactItem], done chan bool) error {
	zap.S().Info("[SyncService] UserAgent 갱신을 위해 Contact 목록(PJSIPShowContacts)을 요청합니다.")

	complete, err := runListRound(ctx, c, done, s.listSender("PJSIPShowContacts"))
	if err != nil {
		return err
	}

	if !complete {
		return errIncompleteList
	}

	return nil
}

// listSender 목록형 액션을 전송하는 send 함수를 만듭니다. 응답이 Success가 아니면 오류입니다.
func (s *SyncService) listSender(action string) func(ctx context.Context, onActionID func(string)) error {
	return func(ctx context.Context, onActionID func(string)) error {
		if s.sendAction == nil {
			return errNoAMI
		}

		reqCtx, cancel := context.WithTimeout(ctx, amiActionTimeout)
		defer cancel()

		resp, err := s.sendAction(reqCtx, ami.Message{"Action": action}, onActionID)
		if err != nil {
			return err
		}

		return checkActionResponse(resp)
	}
}

// runListRound 회차를 시작하고, 결과가 반영(onDone)되어 done으로 완료 여부가 전달될 때까지 기다립니다.
// 수집기마다 한 고루틴이 회차를 하나씩만 진행하므로 done에는 이 회차의 결과만 도착합니다. (남아 있던 값은 시작 전에 비웁니다)
func runListRound[T any](ctx context.Context, c *listCollector[T], done chan bool, send func(context.Context, func(string)) error) (bool, error) {
	select {
	case <-done:
	default:
	}

	if err := c.begin(func(onActionID func(string)) error { return send(ctx, onActionID) }); err != nil {
		return false, err
	}

	select {
	case <-ctx.Done():
		return false, ctx.Err()
	case complete := <-done:
		return complete, nil
	}
}

// notifyRoundDone 회차 결과 반영이 끝났음을 루프에 알립니다. 기다리는 루프가 없어도 막히지 않습니다.
func notifyRoundDone(done chan bool, complete bool) {
	select {
	case done <- complete:
	default:
	}
}

// requestFullSync 다음 주기를 기다리지 않고 전체 동기화를 요청합니다. (AMI 재접속 시) 이미 요청되어 있으면 합쳐집니다.
func (s *SyncService) requestFullSync() {
	select {
	case s.fullSyncReq <- struct{}{}:
	default:
	}
}

// requestContactSync 대기 중인 내선의 UserAgent 조회를 이벤트 워커에 요청합니다. 이미 요청되어 있으면 합쳐집니다.
func (s *SyncService) requestContactSync() {
	select {
	case s.contactSyncReq <- struct{}{}:
	default:
	}
}

// resetTimer 타이머를 멈추고 남은 발화를 비운 뒤 d 후로 다시 맞춥니다.
func resetTimer(t *time.Timer, d time.Duration) {
	if !t.Stop() {
		select {
		case <-t.C:
		default:
		}
	}

	t.Reset(d)
}

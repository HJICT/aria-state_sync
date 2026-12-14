package service

import (
	"context"
	"errors"
	"strconv"
	"sync"
	"testing"
	"time"

	ami "common_lib/asterisk"
)

// fakeLister 는 sendAction을 대체해 목록형 액션 요청을 기록하고, 정해진 결과(이벤트 전송 또는 오류)로 응답합니다.
// 이벤트는 실제 AMI처럼 요청 고루틴과 별개의 고루틴에서 핸들러로 전달됩니다.
type fakeLister struct {
	t   *testing.T
	svc *SyncService

	mu      sync.Mutex
	calls   []string
	started []time.Time
	seq     int

	// respond 는 액션별 n번째(0부터) 요청에 대한 응답을 정합니다. nil 오류면 send가 이벤트를 전달합니다.
	respond func(action string, n int, id string) error
}

func newFakeLister(t *testing.T, svc *SyncService) *fakeLister {
	f := &fakeLister{t: t, svc: svc}
	svc.sendAction = f.send

	return f
}

func (f *fakeLister) send(_ context.Context, action ami.Message, onActionID func(string)) (ami.Message, error) {
	name := action["Action"]

	f.mu.Lock()
	n := f.countLocked(name)
	f.calls = append(f.calls, name)
	f.started = append(f.started, time.Now())
	f.seq++
	id := name + "-" + strconv.Itoa(f.seq)
	f.mu.Unlock()

	onActionID(id)

	if err := f.respond(name, n, id); err != nil {
		return nil, err
	}

	return ami.Message{"Response": "Success"}, nil
}

func (f *fakeLister) countLocked(name string) int {
	n := 0

	for _, c := range f.calls {
		if c == name {
			n++
		}
	}

	return n
}

func (f *fakeLister) count(name string) int {
	f.mu.Lock()
	defer f.mu.Unlock()

	return f.countLocked(name)
}

func (f *fakeLister) callList() []string {
	f.mu.Lock()
	defer f.mu.Unlock()

	return append([]string(nil), f.calls...)
}

// endpoints 단말 목록 이벤트와 Complete를 별도 고루틴에서 전달합니다. complete가 false면 Complete를 보내지 않습니다.
func (f *fakeLister) endpoints(id string, delay time.Duration, complete bool, extens ...string) {
	go func() {
		time.Sleep(delay)

		for _, e := range extens {
			f.svc.handlerEndpointList(context.Background(), endpointListMsg(id, e, "Not in use"))
		}

		if complete {
			f.svc.handlerEndpointListComplete(context.Background(), ami.Message{"ActionID": id, "ListItems": strconv.Itoa(len(extens))})
		}
	}()
}

// contacts Contact 목록 이벤트(exten → UA)와 Complete를 별도 고루틴에서 전달합니다.
func (f *fakeLister) contacts(id string, uas map[string]string) {
	go func() {
		for e, ua := range uas {
			f.svc.handlerContactList(context.Background(), ami.Message{"ActionID": id, "Endpoint": e, "UserAgent": ua, "ViaAddr": "10.0.0.1"})
		}

		f.svc.handlerContactListComplete(context.Background(), ami.Message{"ActionID": id, "ListItems": strconv.Itoa(len(uas))})
	}()
}

func TestFullSync_AppliesEndpointsThenContactsAndCleansUp(t *testing.T) {
	svc, mr := newTestSyncServiceWithMiniRedis(t)
	f := newFakeLister(t, svc)
	f.respond = func(action string, _ int, id string) error {
		if action == "PJSIPShowEndpoints" {
			f.endpoints(id, 0, true, "1001")
		} else {
			f.contacts(id, map[string]string{"1001": "Phone/1.0"})
		}

		return nil
	}

	seedEndpointKeys(mr, "1002") // 목록에 없는(삭제된) 단말

	if err := svc.fullSync(context.Background()); err != nil {
		t.Fatalf("fullSync: %v", err)
	}

	if got := f.callList(); len(got) != 2 || got[0] != "PJSIPShowEndpoints" || got[1] != "PJSIPShowContacts" {
		t.Fatalf("요청 순서 = %v, want [PJSIPShowEndpoints PJSIPShowContacts]", got)
	}

	if !mr.Exists(deviceStateKey("1001")) {
		t.Error("수신한 단말 1001이 반영되지 않았습니다")
	}

	if mr.Exists(deviceStateKey("1002")) {
		t.Error("완전한 목록에 없는 단말 1002가 정리되지 않았습니다")
	}

	if got := mr.HGet(reachabilityKey("1001"), "user_agent"); got != "Phone/1.0" {
		t.Errorf("user_agent = %q, want Phone/1.0", got)
	}
}

func TestFullSync_RequestErrorStopsBeforeContacts(t *testing.T) {
	svc, _ := newTestSyncServiceWithMiniRedis(t)
	f := newFakeLister(t, svc)
	f.respond = func(string, int, string) error { return errors.New("timeout") }

	if err := svc.fullSync(context.Background()); err == nil {
		t.Fatal("요청 실패인데 오류가 반환되지 않았습니다")
	}

	if f.count("PJSIPShowContacts") != 0 {
		t.Error("단말 목록 요청이 실패했는데 Contact 목록을 요청했습니다")
	}
}

func TestFullSync_IncompleteListIsErrorAndSkipsCleanup(t *testing.T) {
	svc, mr := newTestSyncServiceWithMiniRedis(t)
	svc.endpoints = newListCollector(40*time.Millisecond, time.Second, svc.onEndpointRoundDone)
	f := newFakeLister(t, svc)
	f.respond = func(_ string, _ int, id string) error {
		f.endpoints(id, 0, false, "1001") // Complete 없이 idle 타임아웃

		return nil
	}

	seedEndpointKeys(mr, "1002")

	if err := svc.fullSync(context.Background()); !errors.Is(err, errIncompleteList) {
		t.Fatalf("err = %v, want errIncompleteList", err)
	}

	if !mr.Exists(deviceStateKey("1001")) {
		t.Error("불완전해도 수신한 단말은 반영되어야 합니다")
	}

	if !mr.Exists(deviceStateKey("1002")) {
		t.Error("불완전한 목록으로 단말을 삭제하면 안 됩니다")
	}

	if f.count("PJSIPShowContacts") != 0 {
		t.Error("불완전한 전체 동기화에서 Contact 목록을 요청했습니다")
	}
}

func startTestLoop(t *testing.T, svc *SyncService) {
	t.Helper()

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})

	go func() {
		var wg sync.WaitGroup
		wg.Go(func() { svc.syncLoop(ctx) })
		wg.Go(func() { svc.contactLoop(ctx) })
		wg.Wait()
		close(done)
	}()

	t.Cleanup(func() {
		cancel()
		<-done
	})
}

func TestSyncLoop_RetriesFailedFullSyncThenWaitsForInterval(t *testing.T) {
	svc, _ := newTestSyncServiceWithMiniRedis(t)
	svc.syncInterval = time.Hour
	svc.retryDelay = 20 * time.Millisecond

	f := newFakeLister(t, svc)
	f.respond = func(action string, n int, id string) error {
		if action == "PJSIPShowEndpoints" {
			if n < 2 {
				return errors.New("timeout") // 처음 두 번 실패
			}

			f.endpoints(id, 0, true, "1001")

			return nil
		}

		f.contacts(id, map[string]string{"1001": "Phone/1.0"})

		return nil
	}

	startTestLoop(t, svc)
	svc.requestFullSync()

	waitUntil(t, "재시도 후 성공", func() bool { return f.count("PJSIPShowContacts") == 1 })

	// 성공 후에는 주기(1시간)를 기다리므로 더 요청하지 않아야 합니다.
	time.Sleep(100 * time.Millisecond)

	if got := f.callList(); len(got) != 4 {
		t.Errorf("요청 = %v, want 실패 2회 + 성공(단말·Contact) 2회", got)
	}
}

func TestSyncLoop_NextIntervalStartsAfterSyncCompletes(t *testing.T) {
	svc, _ := newTestSyncServiceWithMiniRedis(t)
	svc.syncInterval = 300 * time.Millisecond
	svc.retryDelay = time.Hour

	var (
		mu        sync.Mutex
		completed []time.Time
	)

	f := newFakeLister(t, svc)
	f.respond = func(action string, _ int, id string) error {
		if action == "PJSIPShowEndpoints" {
			f.endpoints(id, 200*time.Millisecond, true, "1001") // 동기화에 200ms 소요

			return nil
		}

		go func() {
			f.contacts(id, map[string]string{})
			time.Sleep(10 * time.Millisecond)

			mu.Lock()
			completed = append(completed, time.Now())
			mu.Unlock()
		}()

		return nil
	}

	startTestLoop(t, svc)
	svc.requestFullSync()

	waitUntil(t, "두 번째 동기화 시작", func() bool { return f.count("PJSIPShowEndpoints") == 2 })

	f.mu.Lock()
	secondStart := f.started[2] // [E1, C1, E2]
	f.mu.Unlock()

	mu.Lock()
	firstDone := completed[0]
	mu.Unlock()

	// 고정 주기(ticker)였다면 첫 시작 후 300ms(= 완료 후 약 100ms)에 시작합니다. 완료 후부터 재야 합니다.
	if gap := secondStart.Sub(firstDone); gap < 250*time.Millisecond {
		t.Errorf("완료 후 다음 동기화까지 %v, want 주기(300ms) 이상", gap)
	}
}

func TestSyncLoop_ContactSyncRequestRunsContactsOnlyAndRetries(t *testing.T) {
	svc, mr := newTestSyncServiceWithMiniRedis(t)
	svc.syncInterval = time.Hour
	svc.retryDelay = 20 * time.Millisecond

	mr.HSet(reachabilityKey("1001"), "state", string(ReachableStateAvailable), "user_agent", "Old/1.0")
	seedEndpointKeys(mr, "1002") // Contact 조회는 단말을 삭제하지 않아야 합니다.

	f := newFakeLister(t, svc)
	f.respond = func(_ string, n int, id string) error {
		if n == 0 {
			return errors.New("timeout")
		}

		f.contacts(id, map[string]string{"1001": "New/2.0"})

		return nil
	}

	// 기준(contactSyncBatchThreshold)보다 많은 내선이 대기 중이면 Contact 목록으로 조회합니다.
	many := map[string]struct{}{"1001": {}}
	for i := 0; i < contactSyncBatchThreshold; i++ {
		many[strconv.Itoa(5000+i)] = struct{}{}
	}

	svc.contacts.requeue(many)

	startTestLoop(t, svc)
	svc.requestContactSync()

	waitUntil(t, "Contact 재조회 후 갱신", func() bool { return mr.HGet(reachabilityKey("1001"), "user_agent") == "New/2.0" })

	if f.count("PJSIPShowEndpoints") != 0 {
		t.Error("Contact 조회 요청이 전체 동기화를 실행했습니다")
	}

	if !mr.Exists(deviceStateKey("1002")) {
		t.Error("Contact 조회가 단말을 삭제했습니다")
	}
}

func TestEvents_OnlyRegistrationAddsNewEndpoint(t *testing.T) {
	// 신규 단말은 등록 이벤트(ContactStatus 가용)로만 추가됩니다. 그 외 이벤트는 알려진 단말만 갱신합니다.
	svc, mr := newTestSyncServiceWithMiniRedis(t)
	ctx := context.Background()

	base := time.Date(2026, 12, 10, 10, 0, 0, 0, time.Local)
	svc.nowFunc = func() time.Time { return base.Add(time.Second) }

	// 알려지지 않은 단말의 DSC, INVALID, 비가용 ContactStatus는 키를 만들지 않습니다.
	svc.handlerDeviceStateChange(ctx, ami.Message{"Device": "PJSIP/4000", "State": "NOT_INUSE"})
	svc.handlerContactStateChange(ctx, ami.Message{"EndpointName": "4001", "ContactStatus": "Unreachable", "URI": "sip:4001@10.0.0.4:5060"})

	if mr.Exists(deviceStateKey("4000")) || mr.Exists(reachabilityKey("4001")) {
		t.Fatal("등록 이벤트가 아닌 이벤트가 신규 단말을 만들었습니다")
	}

	// 등록 이벤트는 신규 단말을 추가하고, 이후 DSC는 그 단말을 갱신합니다.
	svc.handlerContactStateChange(ctx, ami.Message{"EndpointName": "4002", "ContactStatus": "Reachable", "URI": "sip:4002@10.0.0.5:5060"})
	svc.handlerDeviceStateChange(ctx, ami.Message{"Device": "PJSIP/4002", "State": "NOT_INUSE"})

	if !mr.Exists(reachabilityKey("4002")) || !mr.Exists(deviceStateKey("4002")) {
		t.Fatal("등록된 신규 단말이 추가·갱신되지 않았습니다")
	}

	// 4002는 이 회차 스냅샷에 없지만 회차 요청 이후 등록되었으므로 이번에는 삭제되지 않습니다.
	round := testEndpointRound(map[string]EndpointData{
		"1001": {DeviceState: DeviceStateIdle, ReachableState: ReachableStateAvailable},
	}, true)
	round.StartedAt = base
	svc.flushEndpointItems(ctx, round)

	if !mr.Exists(reachabilityKey("4002")) {
		t.Error("회차 요청 이후 등록된 단말이 삭제되었습니다")
	}

	// 다음 회차(등록 이후 요청)의 완전한 목록에도 없으면 삭제됩니다.
	next := round
	next.StartedAt = base.Add(time.Minute)
	svc.flushEndpointItems(ctx, next)

	if mr.Exists(reachabilityKey("4002")) {
		t.Error("등록 이후 요청된 회차의 완전한 목록에 없는 단말은 삭제되어야 합니다")
	}
}

func TestEvents_InvalidDeviceStateIsIgnored(t *testing.T) {
	svc, mr := newTestSyncServiceWithMiniRedis(t)
	ctx := context.Background()

	svc.tracker.updateKnownEndpoints(map[string]struct{}{"1001": {}}, true)
	svc.handlerDeviceStateChange(ctx, ami.Message{"Device": "PJSIP/1001", "State": "NOT_INUSE"})
	svc.handlerDeviceStateChange(ctx, ami.Message{"Device": "PJSIP/1001", "State": "INVALID"})

	if got := mr.HGet(deviceStateKey("1001"), "state"); got != string(DeviceStateIdle) {
		t.Errorf("INVALID 이벤트가 상태를 바꿨습니다: state = %q, want %q", got, DeviceStateIdle)
	}
}

func TestSyncLoop_SingleEndpointLookupRunsInLoopAndRetries(t *testing.T) {
	svc, _ := newTestSyncServiceWithMiniRedis(t)
	svc.syncInterval = time.Hour
	svc.retryDelay = 20 * time.Millisecond

	lister := newFakeLister(t, svc)
	lister.respond = func(string, int, string) error { return nil }

	var (
		mu    sync.Mutex
		calls []string
	)

	svc.sendSimple = func(_ context.Context, action ami.Message) (ami.Message, error) {
		mu.Lock()
		defer mu.Unlock()

		calls = append(calls, action["Endpoint"])
		if len(calls) == 1 {
			return nil, errors.New("timeout") // 첫 조회 실패 → 대기열에 되돌린 뒤 재조회
		}

		return ami.Message{"Response": "Success"}, nil
	}

	startTestLoop(t, svc)
	svc.triggerDebouncedContactSync(context.Background(), "1001") // 1초 디바운스 뒤 루프가 조회

	waitUntil(t, "단건 조회 재시도", func() bool {
		mu.Lock()
		defer mu.Unlock()

		return len(calls) == 2
	})

	time.Sleep(60 * time.Millisecond)

	mu.Lock()
	got := append([]string(nil), calls...)
	mu.Unlock()

	if len(got) != 2 || got[0] != "1001" || got[1] != "1001" {
		t.Errorf("단건 조회 = %v, want [1001 1001] (실패 1회 후 성공, 이후 추가 조회 없음)", got)
	}

	if n := len(lister.callList()); n != 0 {
		t.Errorf("단건 조회 경로에서 목록 요청이 %d건 나갔습니다", n)
	}
}

func TestSyncLoop_EventLookupDoesNotWaitForFullSync(t *testing.T) {
	// 전체 동기화와 이벤트 후 UA 조회는 별도 고루틴입니다. 전체 동기화가 길어져도 이벤트 조회는 바로 진행됩니다.
	svc, _ := newTestSyncServiceWithMiniRedis(t)
	svc.syncInterval = time.Hour
	svc.retryDelay = time.Hour

	fullDone := make(chan struct{})

	lister := newFakeLister(t, svc)
	lister.respond = func(action string, _ int, id string) error {
		if action == "PJSIPShowEndpoints" {
			lister.endpoints(id, 2*time.Second, true, "1001") // 전체 동기화가 2초 걸림

			return nil
		}

		lister.contacts(id, map[string]string{})
		close(fullDone)

		return nil
	}

	lookedUp := make(chan time.Time, 1)
	svc.sendSimple = func(context.Context, ami.Message) (ami.Message, error) {
		lookedUp <- time.Now()

		return ami.Message{"Response": "Success"}, nil
	}

	startTestLoop(t, svc)
	svc.requestFullSync()
	waitUntil(t, "전체 동기화 시작", func() bool { return lister.count("PJSIPShowEndpoints") == 1 })

	svc.contacts.requeue(map[string]struct{}{"1001": {}})
	svc.requestContactSync()

	select {
	case <-lookedUp:
	case <-fullDone:
		t.Fatal("이벤트 조회가 전체 동기화가 끝날 때까지 기다렸습니다")
	case <-time.After(time.Second):
		t.Fatal("이벤트 조회가 실행되지 않았습니다")
	}
}

func TestContactList_RoutesEventsByActionIDToEachCollector(t *testing.T) {
	// 전체 동기화와 이벤트 워커의 Contact 목록 회차가 동시에 진행되어도 ActionID로 각자의 수집기에 들어갑니다.
	svc, mr := newTestSyncServiceWithMiniRedis(t)
	ctx := context.Background()

	mr.HSet(reachabilityKey("1001"), "state", string(ReachableStateAvailable), "user_agent", "Old/1.0")
	mr.HSet(reachabilityKey("1002"), "state", string(ReachableStateAvailable), "user_agent", "Old/1.0")

	if err := svc.fullContacts.begin(func(onID func(string)) error { onID("FULL"); return nil }); err != nil {
		t.Fatal(err)
	}

	beginTestContactRound(t, svc, "EVT")

	svc.handlerContactList(ctx, ami.Message{"ActionID": "EVT", "Endpoint": "1002", "UserAgent": "Evt/2.0", "ViaAddr": "10.0.0.2"})
	svc.handlerContactList(ctx, ami.Message{"ActionID": "FULL", "Endpoint": "1001", "UserAgent": "Full/2.0", "ViaAddr": "10.0.0.1"})
	svc.handlerContactListComplete(ctx, ami.Message{"ActionID": "FULL", "ListItems": "1"})
	svc.handlerContactListComplete(ctx, ami.Message{"ActionID": "EVT", "ListItems": "1"})

	if got := mr.HGet(reachabilityKey("1001"), "user_agent"); got != "Full/2.0" {
		t.Errorf("전체 동기화 회차의 1001 user_agent = %q, want Full/2.0", got)
	}

	if got := mr.HGet(reachabilityKey("1002"), "user_agent"); got != "Evt/2.0" {
		t.Errorf("이벤트 회차의 1002 user_agent = %q, want Evt/2.0", got)
	}
}

func TestFullSyncList_DefinesKnownEndpointsForEvents(t *testing.T) {
	svc, mr := newTestSyncServiceWithMiniRedis(t)
	ctx := context.Background()

	// 시드 없이 전체 동기화 목록만으로 알려진 단말이 정해져야 합니다.
	svc.flushEndpointItems(ctx, testEndpointRound(map[string]EndpointData{
		"1001": {DeviceState: DeviceStateIdle, ReachableState: ReachableStateAvailable},
		"2000": {DeviceState: DeviceStateIdle, ReachableState: ReachableStateAvailable},
	}, true))

	svc.handlerDeviceStateChange(ctx, ami.Message{"Device": "PJSIP/1001", "State": "INUSE"})
	svc.handlerDeviceStateChange(ctx, ami.Message{"Device": "PJSIP/9999", "State": "INUSE"})

	if got := mr.HGet(deviceStateKey("1001"), "state"); got != string(DeviceStateUse) {
		t.Errorf("목록에 있던 1001의 이벤트가 반영되지 않았습니다: state = %q", got)
	}

	if mr.Exists(deviceStateKey("9999")) {
		t.Error("목록에 없는 9999의 이벤트가 키를 만들었습니다")
	}

	// 다음 완전한 목록에서 2000이 빠지면 알려진 단말에서도 제거되어, 늦은 이벤트가 키를 되살리지 못합니다.
	next := testEndpointRound(map[string]EndpointData{
		"1001": {DeviceState: DeviceStateIdle, ReachableState: ReachableStateAvailable},
	}, true)
	next.StartedAt = time.Now().Add(time.Hour)
	svc.flushEndpointItems(ctx, next)

	if mr.Exists(deviceStateKey("2000")) {
		t.Fatal("완전한 목록에 없는 2000이 정리되지 않았습니다")
	}

	svc.handlerDeviceStateChange(ctx, ami.Message{"Device": "PJSIP/2000", "State": "UNAVAILABLE"})

	if mr.Exists(deviceStateKey("2000")) {
		t.Error("삭제된 단말의 늦은 이벤트가 키를 되살렸습니다")
	}
}

func TestSyncPendingContacts_TransportErrorAbortsRemainingLookups(t *testing.T) {
	svc, _ := newTestSyncServiceWithMiniRedis(t)

	var calls int

	svc.sendSimple = func(context.Context, ami.Message) (ami.Message, error) {
		calls++
		return nil, errors.New("timeout")
	}

	svc.contacts.requeue(map[string]struct{}{"1001": {}, "1002": {}, "1003": {}})

	if err := svc.syncPendingContacts(context.Background()); err == nil {
		t.Fatal("조회 실패가 오류로 반환되어야 합니다")
	}

	if calls != 1 {
		t.Errorf("전송 오류 뒤 남은 내선을 계속 조회했습니다: 요청 %d회, want 1", calls)
	}

	if got := len(svc.contacts.drainPending()); got != 3 {
		t.Errorf("대기열에 되돌린 내선 = %d, want 3", got)
	}
}

func TestSyncPendingContacts_ResponseErrorContinuesWithOthers(t *testing.T) {
	svc, _ := newTestSyncServiceWithMiniRedis(t)

	var calls int

	svc.sendSimple = func(context.Context, ami.Message) (ami.Message, error) {
		calls++
		return ami.Message{"Response": "Error", "Message": "Unable to retrieve endpoint"}, nil
	}

	svc.contacts.requeue(map[string]struct{}{"1001": {}, "1002": {}, "1003": {}})
	_ = svc.syncPendingContacts(context.Background())

	if calls != 3 {
		t.Errorf("응답 오류는 다른 내선 조회를 막지 않아야 합니다: 요청 %d회, want 3", calls)
	}
}

func TestRename_WithoutMovedChannelDoesNotProtectExtension(t *testing.T) {
	svc, _ := newTestSyncServiceWithMiniRedis(t)
	svc.tracker.updateKnownEndpoints(map[string]struct{}{"1001": {}, "2000": {}}, true)

	base := time.Date(2026, 12, 10, 10, 0, 0, 0, time.Local)
	svc.handlerRename(context.Background(), ami.Message{
		"Channel":    "PJSIP/2000-00000001",
		"Newname":    "PJSIP/2000-00000002",
		"Uniqueid":   "untracked-1",
		"Linkedid":   "untracked-1",
		"Uniqueid1":  "untracked-1",
		"Channelnew": "PJSIP/2000-00000002",
	})

	if got := svc.tracker.eventsSince(base.Add(-time.Hour)); len(got) != 0 {
		t.Errorf("옮겨진 채널이 없는 Rename이 이벤트 시각을 남겼습니다: %v", got)
	}
}

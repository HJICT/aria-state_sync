package service

import (
	"errors"
	"sync"
	"testing"
	"time"
)

// collectorHarness 는 종료된 회차 결과를 모아 테스트에서 검사하게 해 줍니다.
type collectorHarness struct {
	c *listCollector[string]

	mu      sync.Mutex
	results []collectResult[string]
	notify  chan struct{}
}

func newCollectorHarness(idle, maxDur time.Duration) *collectorHarness {
	h := &collectorHarness{notify: make(chan struct{}, 16)}
	h.c = newListCollector(idle, maxDur, func(res collectResult[string]) {
		h.mu.Lock()
		h.results = append(h.results, res)
		h.mu.Unlock()

		h.notify <- struct{}{}
	})

	return h
}

// start 지정한 ActionID로 회차를 시작합니다.
func (h *collectorHarness) start(t *testing.T, id string) {
	t.Helper()

	if err := h.c.begin(func(onID func(string)) error {
		onID(id)
		return nil
	}); err != nil {
		t.Fatalf("begin 실패: %v", err)
	}
}

func (h *collectorHarness) count() int {
	h.mu.Lock()
	defer h.mu.Unlock()

	return len(h.results)
}

func (h *collectorHarness) wait(t *testing.T) collectResult[string] {
	t.Helper()

	select {
	case <-h.notify:
	case <-time.After(2 * time.Second):
		t.Fatal("회차가 종료되지 않았습니다")
	}

	h.mu.Lock()
	defer h.mu.Unlock()

	return h.results[len(h.results)-1]
}

func (h *collectorHarness) expectNone(t *testing.T, d time.Duration) {
	t.Helper()

	select {
	case <-h.notify:
		t.Fatal("종료되면 안 되는 회차가 종료되었습니다")
	case <-time.After(d):
	}
}

func TestCollector_CompletesWhenAllEventsReceived(t *testing.T) {
	h := newCollectorHarness(time.Second, 10*time.Second)
	h.start(t, "A")

	h.c.add("A", "1001", "x", true)
	h.c.add("A", "1002", "y", true)

	if _, _, err := h.c.complete("A", "2"); err != nil {
		t.Fatalf("complete 오류: %v", err)
	}

	res := h.wait(t)
	if !res.Complete || len(res.Items) != 2 {
		t.Fatalf("결과 = %+v, want 완전한 2개", res)
	}
}

func TestCollector_CompleteBeforeLastEvents(t *testing.T) {
	// Complete가 마지막 항목보다 먼저 처리되어도 수신 수가 채워지는 시점에 종료됩니다.
	h := newCollectorHarness(time.Second, 10*time.Second)
	h.start(t, "A")

	h.c.add("A", "1001", "x", true)

	if _, _, err := h.c.complete("A", "2"); err != nil {
		t.Fatal(err)
	}

	h.expectNone(t, 50*time.Millisecond)
	h.c.add("A", "1002", "y", true)

	if res := h.wait(t); !res.Complete {
		t.Fatalf("Complete=false, want true")
	}
}

func TestCollector_EmptyListIsCompleteAndExplicit(t *testing.T) {
	// #29: ListItems: 0 은 완전한 빈 목록입니다.
	h := newCollectorHarness(time.Second, 10*time.Second)
	h.start(t, "A")

	if _, _, err := h.c.complete("A", "0"); err != nil {
		t.Fatal(err)
	}

	res := h.wait(t)
	if !res.Complete || len(res.Items) != 0 {
		t.Fatalf("결과 = %+v, want 완전한 빈 목록", res)
	}
}

func TestCollector_DroppedItemsStillCountTowardCompletion(t *testing.T) {
	// #5: 필드 누락으로 저장하지 않은 항목도 수신 수에 포함되어 완전 판정이 가능하고, 키는 보호 목록에 남습니다.
	h := newCollectorHarness(time.Second, 10*time.Second)
	h.start(t, "A")

	h.c.add("A", "1001", "x", true)
	h.c.add("A", "1002", "", false)

	if _, _, err := h.c.complete("A", "2"); err != nil {
		t.Fatal(err)
	}

	res := h.wait(t)
	if !res.Complete {
		t.Fatal("저장하지 않은 항목이 있어도 완전해야 합니다")
	}

	if _, ok := res.Items["1002"]; ok {
		t.Error("저장하지 않은 항목이 Items에 있습니다")
	}

	if _, ok := res.Keys["1002"]; !ok {
		t.Error("저장하지 않은 항목의 키가 Keys에 없습니다 (삭제 정리에서 보호되어야 합니다)")
	}
}

func TestCollector_DuplicateKeysCountOncePerEvent(t *testing.T) {
	// #5: Contact처럼 같은 키로 여러 이벤트가 오면 항목은 1개지만 수신 수는 이벤트 수입니다.
	h := newCollectorHarness(time.Second, 10*time.Second)
	h.start(t, "A")

	h.c.add("A", "1001", "first", true)
	h.c.add("A", "1001", "second", true)

	if _, _, err := h.c.complete("A", "2"); err != nil {
		t.Fatal(err)
	}

	res := h.wait(t)
	if !res.Complete || len(res.Items) != 1 || res.Items["1001"] != "second" {
		t.Fatalf("결과 = %+v, want 완전, 1개, 마지막 수신값 우선", res)
	}
}

func TestCollector_DiscardsEventsOfOtherActionIDs(t *testing.T) {
	h := newCollectorHarness(time.Second, 10*time.Second)
	h.start(t, "A")

	if info := h.c.add("B", "1001", "x", true); info.Accepted {
		t.Fatal("다른 ActionID의 이벤트가 수용되었습니다")
	}

	if _, _, err := h.c.complete("B", "1"); !errors.Is(err, errNoRound) {
		t.Fatalf("다른 ActionID의 Complete 오류 = %v, want errNoRound", err)
	}

	h.c.add("A", "1002", "y", true)

	if _, _, err := h.c.complete("A", "1"); err != nil {
		t.Fatal(err)
	}

	res := h.wait(t)
	if _, ok := res.Items["1001"]; ok || len(res.Items) != 1 {
		t.Fatalf("결과 = %+v, want 1002만", res.Items)
	}
}

func TestCollector_DiscardsEventsWithoutActiveRound(t *testing.T) {
	// #28: 진행 중인 회차가 없거나 이미 끝난 회차의 늦은 이벤트는 저장하지 않고 타이머도 걸지 않습니다.
	h := newCollectorHarness(30*time.Millisecond, time.Second)

	if info := h.c.add("A", "1001", "x", true); info.Accepted {
		t.Fatal("회차 시작 전 이벤트가 수용되었습니다")
	}

	h.start(t, "A")

	if _, _, err := h.c.complete("A", "0"); err != nil {
		t.Fatal(err)
	}

	h.wait(t)

	if info := h.c.add("A", "1001", "late", true); info.Accepted {
		t.Fatal("종료된 회차의 늦은 이벤트가 수용되었습니다")
	}

	h.expectNone(t, 150*time.Millisecond)
}

func TestCollector_IdleTimeoutFlushesPartial(t *testing.T) {
	h := newCollectorHarness(40*time.Millisecond, 5*time.Second)
	h.start(t, "A")

	h.c.add("A", "1001", "x", true)

	res := h.wait(t)
	if res.Complete || len(res.Items) != 1 {
		t.Fatalf("결과 = %+v, want 불완전 1개", res)
	}
}

func TestCollector_IdleTimerExtendsWhileEventsFlow(t *testing.T) {
	idle := 80 * time.Millisecond
	h := newCollectorHarness(idle, 5*time.Second)
	h.start(t, "A")

	// 전체 소요(약 240ms)는 idle(80ms)보다 길지만 이벤트 간격은 idle보다 짧습니다.
	for i := range 6 {
		h.c.add("A", string(rune('a'+i)), "x", true)
		time.Sleep(40 * time.Millisecond)
	}

	if h.count() != 0 {
		t.Fatal("이벤트가 계속 도착하는 동안 부분 종료되었습니다")
	}

	if _, _, err := h.c.complete("A", "6"); err != nil {
		t.Fatal(err)
	}

	if res := h.wait(t); !res.Complete || len(res.Items) != 6 {
		t.Fatalf("결과 = %+v, want 완전 6개", res)
	}
}

func TestCollector_MaxDurationCapsRound(t *testing.T) {
	h := newCollectorHarness(60*time.Millisecond, 150*time.Millisecond)
	h.start(t, "A")

	stop := make(chan struct{})
	go func() {
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			case <-time.After(20 * time.Millisecond):
				h.c.add("A", string(rune('a'+i%26)), "x", true)
			}
		}
	}()
	defer close(stop)

	if res := h.wait(t); res.Complete {
		t.Fatal("상한 초과 종료는 불완전이어야 합니다")
	}
}

func TestCollector_UnparsableListItemsFinishesIncomplete(t *testing.T) {
	h := newCollectorHarness(time.Second, 10*time.Second)
	h.start(t, "A")
	h.c.add("A", "1001", "x", true)

	if _, _, err := h.c.complete("A", "abc"); err == nil || errors.Is(err, errNoRound) {
		t.Fatalf("파싱 오류가 반환되어야 합니다: %v", err)
	}

	if res := h.wait(t); res.Complete || len(res.Items) != 1 {
		t.Fatalf("결과 = %+v, want 불완전 1개", res)
	}
}

func TestCollector_NewRoundInvalidatesOldTimerAndData(t *testing.T) {
	h := newCollectorHarness(40*time.Millisecond, 5*time.Second)
	h.start(t, "A")
	h.c.add("A", "old", "x", true)

	// 1회차 타이머가 곧 만료되는 시점에 2회차를 시작합니다.
	time.Sleep(30 * time.Millisecond)
	h.start(t, "B")

	if info := h.c.add("A", "old2", "x", true); info.Accepted {
		t.Fatal("이전 회차의 이벤트가 수용되었습니다")
	}

	h.c.add("B", "new", "y", true)

	res := h.wait(t)
	if _, ok := res.Items["old"]; ok || len(res.Items) != 1 || h.count() != 1 {
		t.Fatalf("결과 = %+v (종료 %d회), 새 회차 데이터만 1회 종료되어야 합니다", res.Items, h.count())
	}
}

func TestCollector_SendFailureDiscardsRound(t *testing.T) {
	h := newCollectorHarness(30*time.Millisecond, time.Second)
	sendErr := errors.New("전송 실패")

	err := h.c.begin(func(onID func(string)) error {
		onID("A")
		return sendErr
	})
	if !errors.Is(err, sendErr) {
		t.Fatalf("err = %v, want %v", err, sendErr)
	}

	if info := h.c.add("A", "1001", "x", true); info.Accepted {
		t.Fatal("실패한 회차의 이벤트가 수용되었습니다")
	}

	h.expectNone(t, 120*time.Millisecond)
}

func TestCollector_EventsBeforeSendReturnsAreAccepted(t *testing.T) {
	// 응답(send 반환)보다 이벤트가 먼저 처리되는 경우: ActionID가 전송 직전에 확정되므로 수집됩니다.
	h := newCollectorHarness(time.Second, 10*time.Second)

	err := h.c.begin(func(onID func(string)) error {
		onID("A")
		h.c.add("A", "1001", "x", true)

		if _, _, err := h.c.complete("A", "1"); err != nil {
			t.Errorf("complete 오류: %v", err)
		}

		return nil
	})
	if err != nil {
		t.Fatal(err)
	}

	if res := h.wait(t); !res.Complete || len(res.Items) != 1 {
		t.Fatalf("결과 = %+v, want 완전 1개", res)
	}
}

func TestCollector_StopDisablesTimerAndEvents(t *testing.T) {
	h := newCollectorHarness(30*time.Millisecond, time.Second)
	h.start(t, "A")
	h.c.add("A", "1001", "x", true)

	h.c.stop()

	if info := h.c.add("A", "1002", "y", true); info.Accepted {
		t.Fatal("정지 후 이벤트가 수용되었습니다")
	}

	h.expectNone(t, 120*time.Millisecond)
}

func TestCollector_ConcurrentEventsRace(t *testing.T) {
	h := newCollectorHarness(time.Second, 10*time.Second)
	h.start(t, "A")

	const n = 200

	var wg sync.WaitGroup
	for i := range n {
		wg.Go(func() {
			h.c.add("A", string(rune(0x100+i)), "x", true)
		})
	}

	wg.Wait()

	if _, _, err := h.c.complete("A", "200"); err != nil {
		t.Fatal(err)
	}

	if res := h.wait(t); !res.Complete || len(res.Items) != n || h.count() != 1 {
		t.Fatalf("결과 %d개, 종료 %d회", len(res.Items), h.count())
	}
}

func TestCollector_IdleDoesNotCountResponseWait(t *testing.T) {
	// 응답이 idle에 가깝게 늦어도(첫 이벤트는 시작 후 idle 초과) 빈 회차로 종료되면 안 됩니다.
	// 실제 sleep에 의존하므로 CI 지연에도 견디도록 여유(idle/2 = 200ms)를 둡니다.
	idle := 400 * time.Millisecond
	h := newCollectorHarness(idle, 5*time.Second)

	err := h.c.begin(func(onID func(string)) error {
		onID("A")
		time.Sleep(idle * 9 / 10) // 응답 대기

		return nil
	})
	if err != nil {
		t.Fatal(err)
	}

	time.Sleep(idle / 2) // 시작 후 idle을 넘긴 시점에 첫 이벤트 도착
	h.c.add("A", "1001", "x", true)

	if _, _, err := h.c.complete("A", "1"); err != nil {
		t.Fatal(err)
	}

	if res := h.wait(t); !res.Complete || len(res.Items) != 1 {
		t.Fatalf("결과 = %+v, want 완전 1개", res)
	}
}

func TestCollector_NoEventsAfterResponseTimesOutIncomplete(t *testing.T) {
	h := newCollectorHarness(40*time.Millisecond, 5*time.Second)
	h.start(t, "A")

	if res := h.wait(t); res.Complete || len(res.Items) != 0 {
		t.Fatalf("결과 = %+v, want 빈 불완전", res)
	}
}

func TestCollector_SendErrorAfterRoundCompletedIsNotFailure(t *testing.T) {
	h := newCollectorHarness(time.Second, 5*time.Second)

	err := h.c.begin(func(onID func(string)) error {
		onID("A")
		h.c.add("A", "1001", "x", true)

		if _, _, err := h.c.complete("A", "1"); err != nil {
			t.Fatal(err)
		}

		return errors.New("late response error") // 이벤트가 응답보다 먼저 처리되어 회차가 이미 종료됨
	})
	if err != nil {
		t.Fatalf("이미 정상 종료된 회차의 늦은 응답 오류는 실패로 반환되면 안 됩니다: %v", err)
	}

	if res := h.wait(t); !res.Complete || len(res.Items) != 1 {
		t.Fatalf("결과 = %+v, want 완전 1개", res)
	}
}

func TestCollector_SendErrorOfDiscardedRoundIsReturned(t *testing.T) {
	h := newCollectorHarness(time.Second, 5*time.Second)
	sendErr := errors.New("send failed")

	err := h.c.begin(func(onID func(string)) error {
		onID("A")
		// 새 회차가 시작되어 이 회차는 폐기됩니다.
		if e := h.c.begin(func(onID func(string)) error { onID("B"); return nil }); e != nil {
			t.Fatal(e)
		}

		return sendErr
	})
	if !errors.Is(err, sendErr) {
		t.Fatalf("폐기된 회차의 전송 오류가 삼켜졌습니다: %v", err)
	}
}

func TestCollector_SendWithoutActionIDIsError(t *testing.T) {
	h := newCollectorHarness(time.Second, 5*time.Second)

	err := h.c.begin(func(func(string)) error { return nil })
	if !errors.Is(err, errNoActionID) {
		t.Fatalf("err = %v, want errNoActionID", err)
	}

	// 폐기되었으므로 다음 회차를 정상적으로 시작할 수 있어야 합니다.
	h.start(t, "B")
	h.c.add("B", "1001", "x", true)

	if _, _, err := h.c.complete("B", "1"); err != nil {
		t.Fatal(err)
	}

	if res := h.wait(t); !res.Complete {
		t.Fatalf("결과 = %+v, want 완전", res)
	}
}

func TestCollector_StartedAtUsesInjectedClock(t *testing.T) {
	h := newCollectorHarness(time.Second, 5*time.Second)
	fixed := time.Date(2026, 12, 10, 10, 0, 0, 0, time.Local)
	h.c.now = func() time.Time { return fixed }

	h.start(t, "A")

	if _, _, err := h.c.complete("A", "0"); err != nil {
		t.Fatal(err)
	}

	if res := h.wait(t); !res.StartedAt.Equal(fixed) {
		t.Fatalf("StartedAt = %v, want %v", res.StartedAt, fixed)
	}
}

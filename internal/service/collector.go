package service

import (
	"errors"
	"strconv"
	"sync"
	"time"

	"go.uber.org/zap"
)

// errNoActionID 는 send가 onActionID를 호출하지 않고 성공을 반환했을 때의 오류입니다.
var errNoActionID = errors.New("요청이 ActionID 없이 전송되었습니다")

// collectResult 는 한 회차의 수집 결과입니다.
type collectResult[T any] struct {
	// Items 는 저장 대상으로 수집된 항목(키별 마지막 수신값)입니다.
	Items map[string]T
	// Keys 는 저장 여부와 무관하게 이벤트에서 식별된 모든 키입니다. 일부 필드가 누락되어 Items에서 빠진 항목도 포함하므로,
	// 삭제 단말 정리 시 "아직 존재하는 단말"을 보호하는 용도로 사용합니다.
	Keys map[string]struct{}
	// Complete 는 Complete 이벤트의 ListItems 만큼 이벤트를 모두 수신했는지 여부입니다.
	// 타임아웃이나 ListItems 해석 실패로 끝난 회차는 false이며, 이때는 삭제 정리를 해서는 안 됩니다.
	Complete bool
	// StartedAt 는 이 회차의 요청이 전송된 시각입니다. listCollector.now(서비스와 같은 시계)로 기록됩니다. 늦게 도착한 결과가 더 새로운 시도보다 오래된 것인지 판별하는 데 사용합니다.
	StartedAt time.Time
}

// collectRound 는 목록형 AMI 액션 1회분의 수집 상태입니다. 포인터 자체가 회차의 식별자입니다.
type collectRound[T any] struct {
	id        string // 요청의 ActionID. 전송 직전에 확정됩니다.
	items     map[string]T
	keys      map[string]struct{}
	received  int // 수신한 목록 이벤트 수. items 크기와 다를 수 있습니다. (키 중복, 필드 누락 항목)
	expected  int
	hasExpect bool // Complete 이벤트로 expected가 확정되었는지 여부. expected가 0인 빈 목록과 구분하기 위함입니다.

	startedAt   time.Time
	requestedAt time.Time // 결과의 StartedAt. 서비스 시계(c.now)로 기록해 tracker의 시각과 비교할 수 있게 합니다.
	lastEvent   time.Time
	timer       *time.Timer
	done        bool // 종료 또는 폐기되어 더 이상 이벤트를 받지 않는 상태입니다.
	finished    bool // finishLocked로 정상 종료되어 결과가 전달된 회차입니다. 폐기(discardLocked)와 구분합니다.
}

// listCollector 는 PJSIPShowEndpoints/PJSIPShowContacts 같은 목록형 액션의 이벤트를 회차 단위로 수집합니다.
//
//   - 회차는 begin으로 시작하며 요청의 ActionID와 일치하는 이벤트만 수집합니다. 이전 회차의 늦은 이벤트나
//     진행 중인 회차가 없을 때 도착한 이벤트는 폐기됩니다.
//   - ActionID는 요청 전송 직전에 확정되므로(AmiClient.ActionContextWithID) 응답보다 먼저 처리되는 이벤트도 놓치지 않습니다.
//   - 완료 판정은 "Complete 이벤트의 ListItems만큼 이벤트를 수신"했을 때입니다. 항목 수(map 크기)가 아니라 수신 이벤트 수 기준입니다.
//   - 타임아웃은 idle 방식입니다. 이벤트가 계속 도착하는 동안은 기다리고, idle 동안 무수신이거나 회차 전체 상한(maxDuration)을 넘기면
//     불완전(Complete=false) 결과로 종료합니다.
//   - 회차는 정확히 한 번 종료되며, onDone은 락 밖에서 호출됩니다.
type listCollector[T any] struct {
	idle        time.Duration
	maxDuration time.Duration
	onDone      func(collectResult[T])
	now         func() time.Time // collectResult.StartedAt 기록용 시계. 기본값은 time.Now이며, 내부 idle/상한 판정은 실제 시계를 씁니다.

	mu  sync.Mutex
	cur *collectRound[T]
}

func newListCollector[T any](idle, maxDuration time.Duration, onDone func(collectResult[T])) *listCollector[T] {
	return &listCollector[T]{idle: idle, maxDuration: maxDuration, onDone: onDone, now: time.Now}
}

// begin 새 회차를 시작하고 send로 요청을 전송합니다. 이전 회차는 결과 없이 폐기됩니다.
// send는 요청을 소켓에 쓰기 직전에 onActionID를 호출해야 하며, 이 시점부터 해당 ActionID의 이벤트를 수집합니다.
// send가 오류를 반환하면 이 회차를 폐기하고 오류를 그대로 반환합니다.
func (c *listCollector[T]) begin(send func(onActionID func(actionID string)) error) error {
	now := time.Now()
	r := &collectRound[T]{
		items:     make(map[string]T),
		keys:      make(map[string]struct{}),
		startedAt: now,
		lastEvent: now,
	}

	c.mu.Lock()
	c.discardLocked()
	c.cur = r
	c.mu.Unlock()

	err := send(func(actionID string) {
		c.mu.Lock()
		defer c.mu.Unlock()

		if c.cur != r || r.done {
			return
		}

		// idle 타이머는 여기서 시작하지 않습니다. 응답 대기 시간(최대 amiActionTimeout)이 idle에 포함되면
		// 응답이 늦을 때 첫 이벤트가 오기 전에 빈 회차로 종료되기 때문입니다.
		r.id = actionID
		r.startedAt = time.Now()
		r.requestedAt = c.now()
		r.lastEvent = r.startedAt
	})
	if err != nil {
		c.mu.Lock()
		completed := r.finished

		if c.cur == r {
			c.discardLocked()
		}
		c.mu.Unlock()

		// 응답 오류가 이벤트 처리보다 늦게 도착했더라도 회차가 이미 정상 종료(폐기가 아닌 finished)되어 반영되었다면 실패로 보지 않습니다.
		if completed {
			zap.S().Debugf("[Collector] 회차가 이미 정상 종료된 뒤 도착한 요청 오류를 무시합니다: %v", err)
			return nil
		}

		return err
	}

	// 응답을 받은 뒤부터 idle을 측정합니다. 응답 대기 자체는 send의 타임아웃이 제한하며, 실패하면 위에서 회차가 폐기됩니다.
	// 응답보다 이벤트가 먼저 처리되어 이미 종료되었거나 폐기된 회차는 타이머를 만들지 않습니다.
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.cur != r || r.done {
		return nil
	}

	// send가 ActionID를 알리지 않고 성공하면 어떤 이벤트도 이 회차와 매칭되지 않고 타이머도 없어 영원히 끝나지 않습니다.
	if r.id == "" {
		c.discardLocked()
		return errNoActionID
	}

	r.timer = time.AfterFunc(c.idle, func() { c.onTimer(r) })

	return nil
}

// addInfo 는 add 결과입니다.
type addInfo struct {
	Accepted bool // false면 현재 회차의 이벤트가 아니어서 폐기된 것입니다.
	Received int
	Expected int // Complete 이벤트 수신 전에는 0
}

// add 목록 이벤트 1건을 현재 회차에 반영합니다. key가 비어 있지 않으면 Keys에 기록하고, store가 true일 때만 Items에 저장합니다.
// 이벤트 1건은 저장 여부와 무관하게 수신 수로 계산됩니다.
func (c *listCollector[T]) add(actionID, key string, item T, store bool) addInfo {
	c.mu.Lock()

	r := c.cur
	if !c.matchesLocked(r, actionID) {
		c.mu.Unlock()
		return addInfo{}
	}

	r.received++
	r.lastEvent = time.Now()

	if key != "" {
		r.keys[key] = struct{}{}

		if store {
			r.items[key] = item
		}
	}

	info := addInfo{Accepted: true, Received: r.received, Expected: r.expected}

	var (
		res      collectResult[T]
		finished bool
	)

	if r.hasExpect && r.received >= r.expected {
		res, finished = c.finishLocked(r, true), true
	}

	c.mu.Unlock()

	if finished {
		c.onDone(res)
	}

	return info
}

// errNoRound 는 현재 회차의 이벤트가 아니어서 Complete 이벤트를 폐기했음을 나타냅니다.
var errNoRound = errors.New("현재 수집 회차의 이벤트가 아닙니다")

// complete Complete 이벤트(ListItems)를 현재 회차에 반영합니다.
// ListItems를 해석할 수 없으면 개수를 알 수 없으므로 수집분만으로 즉시 불완전 종료합니다. (반환 오류는 파싱 오류)
// 현재 회차의 이벤트가 아니면 errNoRound를 반환합니다.
func (c *listCollector[T]) complete(actionID, listItems string) (received int, expected int, err error) {
	n, parseErr := strconv.Atoi(listItems)

	c.mu.Lock()

	r := c.cur
	if !c.matchesLocked(r, actionID) {
		c.mu.Unlock()
		return 0, 0, errNoRound
	}

	r.lastEvent = time.Now()
	received = r.received

	var (
		res      collectResult[T]
		finished bool
	)

	switch {
	case parseErr != nil || n < 0:
		res, finished, err = c.finishLocked(r, false), true, parseErr
		if err == nil {
			err = errors.New("ListItems가 음수입니다")
		}
	default:
		r.expected = n
		r.hasExpect = true
		expected = n

		if r.received >= n {
			res, finished = c.finishLocked(r, true), true
		}
	}

	c.mu.Unlock()

	if finished {
		c.onDone(res)
	}

	return received, expected, err
}

// stop 진행 중인 회차를 결과 없이 폐기하고 타이머를 정리합니다. 이미 실행 중인 타이머 콜백도 무효화됩니다.
func (c *listCollector[T]) stop() {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.discardLocked()
}

// matchesLocked r이 진행 중이며 actionID가 r의 ActionID와 일치하는지 확인합니다. mu를 잡은 상태에서 호출해야 합니다.
func (c *listCollector[T]) matchesLocked(r *collectRound[T], actionID string) bool {
	return r != nil && !r.done && r.id != "" && r.id == actionID
}

// onTimer idle 타이머 콜백입니다. 이벤트가 계속 도착해 아직 idle이 아니면 남은 시간만큼 다시 기다립니다.
func (c *listCollector[T]) onTimer(r *collectRound[T]) {
	c.mu.Lock()

	if c.cur != r || r.done {
		c.mu.Unlock()
		return
	}

	now := time.Now()
	untilMax := c.maxDuration - now.Sub(r.startedAt)
	untilIdle := c.idle - now.Sub(r.lastEvent)

	if untilMax > 0 && untilIdle > 0 {
		r.timer.Reset(min(untilIdle, untilMax))
		c.mu.Unlock()

		return
	}

	res := c.finishLocked(r, false)
	c.mu.Unlock()

	c.onDone(res)
}

// finishLocked r을 종료 상태로 전환하고 결과를 반환합니다. mu를 잡은 상태에서 호출해야 하며, onDone은 락을 푼 뒤 호출해야 합니다.
func (c *listCollector[T]) finishLocked(r *collectRound[T], complete bool) collectResult[T] {
	r.done = true
	r.finished = true

	if r.timer != nil {
		r.timer.Stop()
	}

	if c.cur == r {
		c.cur = nil
	}

	return collectResult[T]{Items: r.items, Keys: r.keys, Complete: complete, StartedAt: r.requestedAt}
}

// discardLocked 현재 회차를 결과 없이 폐기합니다. mu를 잡은 상태에서 호출해야 합니다.
func (c *listCollector[T]) discardLocked() {
	r := c.cur
	if r == nil {
		return
	}

	r.done = true

	if r.timer != nil {
		r.timer.Stop()
	}

	c.cur = nil
}

// inProgress 진행 중인 회차가 있는지 반환합니다.
func (c *listCollector[T]) inProgress() bool {
	c.mu.Lock()
	defer c.mu.Unlock()

	return c.cur != nil
}

package service

import (
	"strings"
	"sync"
	"time"
)

// chanMeta 는 내선별 활성 채널의 상대방/보류 메타정보를 보관합니다.
type chanMeta struct {
	exten     string
	uniqueid  string
	cidNum    string
	cidName   string
	chanState int
	onHold    bool
	updated   time.Time
}

// extenView 는 내선 단말의 최신 Asterisk 집계 상태와 활성 채널 메타 집합을 관리합니다.
type extenView struct {
	devState      DeviceState
	lastDSCAt     time.Time
	lastContactAt time.Time
	// lastEventAt 이 단말에 대한 실시간 이벤트(ContactStatus, DeviceStateChange, 채널 이벤트)를 마지막으로 반영한 시각입니다.
	// 전체 동기화 회차 요청 이후 이벤트가 있었던 단말은 그 회차 스냅샷에 없을 수 있어 삭제 정리에서 제외합니다. (eventsSince)
	lastEventAt time.Time
	chans       map[string]*chanMeta
}

// deviceStateSnapshot 은 Redis 저장 및 Pub/Sub 발행에 사용되는 단말 상태 스냅샷입니다.
type deviceStateSnapshot struct {
	state             DeviceState
	callClass         string
	connectedLineNum  string
	connectedLineName string
	preserveMeta      bool
}

// renameOutcome 은 채널 Rename 처리 결과(이전/신규 내선 스냅샷)를 담습니다.
type renameOutcome struct {
	oldExten string
	oldSnap  deviceStateSnapshot
	pubOld   bool
	newExten string
	newSnap  deviceStateSnapshot
	pubNew   bool
}

// stateTracker 는 내선별 단말 상태 뷰, 채널 인덱스, 알려진 엔드포인트 집합을 스레드 안전하게 관리합니다.
type stateTracker struct {
	mu            sync.Mutex
	views         map[string]*extenView
	chanIndex     map[string]string
	syncStartedAt time.Time

	// knownEndpoints 알려진 단말 집합입니다. 전체 동기화 목록(완전하면 교체, 불완전하면 합침)과 등록 이벤트로 채워집니다.
	// 등록(ContactStatus 가용) 이외의 이벤트는 이 집합에 없는 단말을 새로 만들지 않고 무시합니다.
	// (삭제된 단말·트렁크 등의 늦은 이벤트가 키를 되살리지 않도록)
	knownEndpoints map[string]struct{}
}

func newStateTracker() *stateTracker {
	return &stateTracker{
		views:          make(map[string]*extenView),
		chanIndex:      make(map[string]string),
		knownEndpoints: make(map[string]struct{}),
	}
}

func (t *stateTracker) markSyncStarted(now time.Time) {
	t.mu.Lock()
	t.syncStartedAt = now
	t.mu.Unlock()
}

// eventsSince 회차 요청 시각(at) 이후 실시간 이벤트로 추가·갱신된 단말 집합을 반환합니다.
// 이 단말들은 그 회차의 스냅샷보다 새로운 정보가 있으므로(신규 추가 포함) 삭제된 단말로 취급하면 안 됩니다.
// 이벤트 이후 실제로 삭제된 단말이라면 다음 전체 동기화에서 정리됩니다. at이 zero이면 빈 집합입니다.
func (t *stateTracker) eventsSince(at time.Time) map[string]struct{} {
	out := make(map[string]struct{})
	if at.IsZero() {
		return out
	}

	t.mu.Lock()
	defer t.mu.Unlock()

	for exten, view := range t.views {
		if !view.lastEventAt.IsZero() && !view.lastEventAt.Before(at) {
			out[exten] = struct{}{}
		}
	}

	return out
}

// updateKnownEndpoints 조회된 단말 키 집합으로 알려진 단말 목록을 갱신합니다.
// complete가 true이면 목록 전체를 교체하고, 아니면 기존 목록에 합칩니다.
func (t *stateTracker) updateKnownEndpoints(keys map[string]struct{}, complete bool) {
	t.mu.Lock()
	defer t.mu.Unlock()

	if complete {
		next := make(map[string]struct{}, len(keys))
		for dev := range keys {
			next[dev] = struct{}{}
		}

		t.knownEndpoints = next

		return
	}

	for dev := range keys {
		t.knownEndpoints[dev] = struct{}{}
	}
}

// eventViewLocked 실시간 이벤트가 가리키는 알려진 단말의 뷰를 반환하고 이벤트 시각을 기록합니다.
// 알려지지 않은 단말이면 만들지 않고 nil을 반환합니다. 이벤트는 갱신만 하며 삭제하지 않습니다. (삭제는 전체 동기화의 완전한 목록에서만)
func (t *stateTracker) eventViewLocked(exten string, now time.Time) *extenView {
	if _, ok := t.knownEndpoints[exten]; !ok {
		return nil
	}

	view := t.getOrCreateViewLocked(exten)
	view.lastEventAt = now

	return view
}

// pruneDeletedViews 전체 동기화 완료 시 현재 목록에 없는 단말의 메모리 뷰와 채널 인덱스를 정리합니다.
func (t *stateTracker) pruneDeletedViews(currentEndpoints map[string]struct{}) {
	t.mu.Lock()
	defer t.mu.Unlock()

	for exten, view := range t.views {
		if _, exists := currentEndpoints[exten]; exists {
			continue
		}

		for uid := range view.chans {
			delete(t.chanIndex, uid)
		}

		delete(t.views, exten)
	}
}

// recordContactUpdate ContactStatus 이벤트를 기록하고 처리 대상이면 true를 반환합니다.
// 가용 상태(등록)이면 신규 단말도 알려진 단말로 추가하며, 그 외 상태는 이미 알려진 단말에 대해서만 처리합니다.
func (t *stateTracker) recordContactUpdate(exten string, available bool, now time.Time) bool {
	if exten == "" {
		return false
	}

	t.mu.Lock()
	defer t.mu.Unlock()

	if available {
		t.knownEndpoints[exten] = struct{}{}
	}

	view := t.eventViewLocked(exten, now)
	if view == nil {
		return false
	}

	view.lastContactAt = now

	return true
}

func (t *stateTracker) shouldSyncFullSyncReachability(exten string) bool {
	t.mu.Lock()
	defer t.mu.Unlock()

	view, ok := t.views[exten]
	if !ok {
		return true
	}

	if !t.syncStartedAt.IsZero() && !view.lastContactAt.IsZero() && !view.lastContactAt.Before(t.syncStartedAt) {
		return false
	}

	return true
}

func (t *stateTracker) applyFullSyncDeviceState(exten string, state DeviceState, now time.Time) (deviceStateSnapshot, bool) {
	t.mu.Lock()
	defer t.mu.Unlock()

	view := t.getOrCreateViewLocked(exten)

	// 전체 동기화 시작 이후 실시간 DeviceStateChange가 먼저 도착했다면 오래된 EndpointList 값으로 덮어쓰지 않습니다.
	if !t.syncStartedAt.IsZero() && !view.lastDSCAt.IsZero() && !view.lastDSCAt.Before(t.syncStartedAt) {
		return deviceStateSnapshot{}, false
	}

	view.devState = state
	if state == DeviceStateIdle || state == DeviceStateUnavailable {
		t.gcStaleChannelsLocked(view, now)
	}

	preserveMeta := isActiveCallState(state) && len(view.chans) == 0

	return view.snapshot(preserveMeta), true
}

func (t *stateTracker) applyDeviceStateChange(exten string, newState DeviceState, now time.Time) (deviceStateSnapshot, bool) {
	t.mu.Lock()
	defer t.mu.Unlock()

	view := t.eventViewLocked(exten, now)
	if view == nil {
		return deviceStateSnapshot{}, false
	}

	view.devState = newState
	view.lastDSCAt = now

	if newState == DeviceStateIdle || newState == DeviceStateUnavailable {
		t.gcStaleChannelsLocked(view, now)
	}

	return view.snapshot(false), true
}

func (t *stateTracker) upsertChannelMeta(exten string, uid string, now time.Time, update func(ch *chanMeta)) (deviceStateSnapshot, bool, bool) {
	t.mu.Lock()
	defer t.mu.Unlock()

	view := t.eventViewLocked(exten, now)
	if view == nil {
		return deviceStateSnapshot{}, false, false
	}

	ch := t.upsertChannelLocked(view, exten, uid, now)
	update(ch)

	if !isActiveCallState(view.devState) || len(view.chans) == 0 {
		return deviceStateSnapshot{}, true, false
	}

	return view.snapshot(false), true, true
}

func (t *stateTracker) applyHoldChange(channel string, uid string, onHold bool, now time.Time) (string, deviceStateSnapshot, bool) {
	t.mu.Lock()
	defer t.mu.Unlock()

	exten := extractExtenFromChannel(channel)
	if exten == "" {
		exten = t.chanIndex[uid]
	}

	if exten == "" {
		return "", deviceStateSnapshot{}, false
	}

	view := t.eventViewLocked(exten, now)
	if view == nil {
		return "", deviceStateSnapshot{}, false
	}

	ch, exists := view.chans[uid]
	if !exists {
		return "", deviceStateSnapshot{}, false
	}

	ch.onHold = onHold
	ch.updated = now

	if !isActiveCallState(view.devState) || len(view.chans) == 0 {
		return exten, deviceStateSnapshot{}, false
	}

	return exten, view.snapshot(false), true
}

func (t *stateTracker) applyRename(channel string, newName string, uid string, now time.Time) renameOutcome {
	newExten := extractExtenFromChannel(newName)
	var (
		outcome    renameOutcome
		movedEntry *chanMeta
	)

	t.mu.Lock()
	defer t.mu.Unlock()

	oldExten := t.chanIndex[uid]
	if oldExten == "" {
		oldExten = extractExtenFromChannel(channel)
	}

	outcome.oldExten = oldExten
	outcome.newExten = newExten

	if oldExten != "" {
		if oldView, ok := t.views[oldExten]; ok {
			if ch, exists := oldView.chans[uid]; exists {
				movedEntry = ch
				delete(oldView.chans, uid)
			}

			if len(oldView.chans) > 0 && isActiveCallState(oldView.devState) {
				outcome.oldSnap = oldView.snapshot(false)
				outcome.pubOld = true
			}
		}

		delete(t.chanIndex, uid)
	}

	// 채널이 실제로 옮겨진 경우에만 새 내선의 이벤트 시각을 기록합니다. (옮겨진 것이 없으면 삭제 정리 보호 대상이 되면 안 됩니다)
	if movedEntry != nil {
		if newView := t.eventViewLocked(newExten, now); newView != nil {
			movedEntry.exten = newExten
			movedEntry.updated = now
			newView.chans[uid] = movedEntry
			t.chanIndex[uid] = newExten

			if isActiveCallState(newView.devState) {
				outcome.newSnap = newView.snapshot(false)
				outcome.pubNew = true
			}
		}
	}

	return outcome
}

func (t *stateTracker) applyHangup(channel string, uid string) (string, deviceStateSnapshot, bool) {
	t.mu.Lock()
	defer t.mu.Unlock()

	exten := t.chanIndex[uid]
	if exten == "" {
		exten = extractExtenFromChannel(channel)
	}

	if exten == "" {
		return "", deviceStateSnapshot{}, false
	}

	delete(t.chanIndex, uid)

	view, ok := t.views[exten]
	if !ok {
		return exten, deviceStateSnapshot{}, false
	}

	delete(view.chans, uid)
	if len(view.chans) > 0 && isActiveCallState(view.devState) {
		return exten, view.snapshot(false), true
	}

	return exten, deviceStateSnapshot{}, false
}

func (t *stateTracker) getOrCreateViewLocked(exten string) *extenView {
	view, ok := t.views[exten]
	if !ok {
		view = &extenView{
			chans: make(map[string]*chanMeta),
		}
		t.views[exten] = view
	}

	return view
}

func (t *stateTracker) upsertChannelLocked(view *extenView, exten string, uid string, now time.Time) *chanMeta {
	if prevExten, ok := t.chanIndex[uid]; ok && prevExten != exten {
		if prevView, exists := t.views[prevExten]; exists {
			delete(prevView.chans, uid)
		}
	}

	ch, ok := view.chans[uid]
	if !ok {
		ch = &chanMeta{
			exten:    exten,
			uniqueid: uid,
		}
		view.chans[uid] = ch
	}

	ch.exten = exten
	ch.updated = now
	t.chanIndex[uid] = exten

	return ch
}

func (t *stateTracker) gcStaleChannelsLocked(view *extenView, now time.Time) {
	for uid, ch := range view.chans {
		if now.Sub(ch.updated) >= staleChannelGracePeriod {
			delete(view.chans, uid)
			delete(t.chanIndex, uid)
		}
	}
}

func (v *extenView) snapshot(preserveMeta bool) deviceStateSnapshot {
	snap := deviceStateSnapshot{
		state:        v.devState,
		callClass:    "Normal",
		preserveMeta: preserveMeta,
	}

	if !isActiveCallState(v.devState) {
		return snap
	}

	rep := selectRepresentativeChannel(v.chans)
	if rep == nil {
		return snap
	}

	snap.connectedLineNum = rep.cidNum
	snap.connectedLineName = rep.cidName
	if strings.Contains(rep.cidName, "Broadcasting") {
		snap.callClass = "Broadcast"
	}

	return snap
}

func selectRepresentativeChannel(chans map[string]*chanMeta) *chanMeta {
	var best *chanMeta
	bestRank := -1

	for _, ch := range chans {
		rank := channelMetaPriority(ch)
		if best == nil || isBetterRepresentative(ch, rank, best, bestRank) {
			best = ch
			bestRank = rank
		}
	}

	return best
}

func channelMetaPriority(ch *chanMeta) int {
	switch {
	case ch.chanState == chanStateUp && !ch.onHold:
		return 5
	case ch.chanState == chanStateUp && ch.onHold:
		return 4
	case ch.chanState == chanStateBusy:
		return 3
	case ch.chanState == chanStateRing:
		return 2
	case ch.chanState == chanStateRinging:
		return 1
	default:
		return 0
	}
}

func isBetterRepresentative(cand *chanMeta, candRank int, cur *chanMeta, curRank int) bool {
	if candRank != curRank {
		return candRank > curRank
	}

	candHasInfo := cand.cidNum != "" || cand.cidName != ""
	curHasInfo := cur.cidNum != "" || cur.cidName != ""
	if candHasInfo != curHasInfo {
		return candHasInfo
	}

	if !cand.updated.Equal(cur.updated) {
		return cand.updated.After(cur.updated)
	}

	return cand.uniqueid < cur.uniqueid
}

func isActiveCallState(state DeviceState) bool {
	switch state {
	case DeviceStateUse, DeviceStateBusy, DeviceStateRinging, DeviceStateRingUse, DeviceStateHold:
		return true
	default:
		return false
	}
}

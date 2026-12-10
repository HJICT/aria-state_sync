package service

import (
	"context"
	"testing"
	"time"

	ami "common_lib/asterisk"
)

// beginTestEndpointRound AMI 없이 EndpointList 수집 회차를 시작합니다. (triggerFullSync의 AMI 전송을 대신)
func beginTestEndpointRound(t *testing.T, svc *SyncService, actionID string) {
	t.Helper()

	if err := svc.endpoints.begin(func(onActionID func(string)) error {
		onActionID(actionID)
		return nil
	}); err != nil {
		t.Fatalf("Endpoint 회차 시작 실패: %v", err)
	}
}

func endpointListMsg(actionID, name, state string) ami.Message {
	return ami.Message{"ActionID": actionID, "ObjectName": name, "DeviceState": state}
}

func seedEndpointKeys(svcMR interface{ HSet(string, ...string) }, exten string) {
	svcMR.HSet("asterisk:exten:"+exten+":device_state", "state", string(DeviceStateIdle))
	svcMR.HSet("asterisk:exten:"+exten+":reachability", "state", string(ReachableStateAvailable))
}

func TestEndpointSync_CompleteListCleansUpDeletedEndpoints(t *testing.T) {
	svc, mr := newTestSyncServiceWithMiniRedis(t)
	ctx := context.Background()

	seedEndpointKeys(mr, "1002") // Asterisk에서 삭제된 단말
	beginTestEndpointRound(t, svc, "E1")

	svc.handlerEndpointList(ctx, endpointListMsg("E1", "1001", "Not in use"))
	svc.handlerEndpointListComplete(ctx, ami.Message{"ActionID": "E1", "ListItems": "1"})

	if !mr.Exists("asterisk:exten:1001:device_state") {
		t.Error("수신한 단말 1001의 키가 생성되어야 합니다")
	}

	if mr.Exists("asterisk:exten:1002:device_state") || mr.Exists("asterisk:exten:1002:reachability") {
		t.Error("완전한 목록에 없는 단말 1002의 키가 정리되어야 합니다")
	}
}

func TestEndpointSync_EmptyCompleteListCleansUpAllEndpoints(t *testing.T) {
	// #29: ListItems: 0 은 모든 단말이 삭제된 완전한 빈 목록입니다.
	svc, mr := newTestSyncServiceWithMiniRedis(t)
	ctx := context.Background()

	seedEndpointKeys(mr, "1001")
	seedEndpointKeys(mr, "1002")
	beginTestEndpointRound(t, svc, "E1")

	svc.handlerEndpointListComplete(ctx, ami.Message{"ActionID": "E1", "ListItems": "0"})

	if mr.Exists("asterisk:exten:1001:device_state") || mr.Exists("asterisk:exten:1002:reachability") {
		t.Error("빈 완전 목록이면 기존 단말 키가 모두 정리되어야 합니다")
	}
}

func TestEndpointSync_UnusableItemStillCountsAndProtectsKey(t *testing.T) {
	// #5: DeviceState가 없어 저장하지 못한 항목도 수신 수에 포함되어 완전한 목록으로 판정되고,
	// 해당 단말의 기존 키는 삭제 정리에서 보호됩니다.
	svc, mr := newTestSyncServiceWithMiniRedis(t)
	ctx := context.Background()

	seedEndpointKeys(mr, "1002") // 항목은 왔지만 DeviceState가 비어 있는 단말
	seedEndpointKeys(mr, "1003") // 실제로 삭제된 단말
	beginTestEndpointRound(t, svc, "E1")

	svc.handlerEndpointList(ctx, endpointListMsg("E1", "1001", "Not in use"))
	svc.handlerEndpointList(ctx, ami.Message{"ActionID": "E1", "ObjectName": "1002"})
	svc.handlerEndpointListComplete(ctx, ami.Message{"ActionID": "E1", "ListItems": "2"})

	if !mr.Exists("asterisk:exten:1002:device_state") {
		t.Error("필드 누락 항목(1002)의 키가 삭제되었습니다")
	}

	if mr.Exists("asterisk:exten:1003:device_state") {
		t.Error("완전한 목록에 없는 단말 1003의 키가 정리되어야 합니다 (완전 판정이 되지 않았습니다)")
	}
}

func TestEndpointSync_IgnoresOtherActionIDs(t *testing.T) {
	svc, mr := newTestSyncServiceWithMiniRedis(t)
	ctx := context.Background()

	beginTestEndpointRound(t, svc, "E2")

	svc.handlerEndpointList(ctx, endpointListMsg("E1", "1001", "Not in use")) // 이전 회차의 늦은 이벤트
	svc.handlerEndpointListComplete(ctx, ami.Message{"ActionID": "E1", "ListItems": "1"})

	if mr.Exists("asterisk:exten:1001:device_state") {
		t.Fatal("다른 회차의 이벤트가 Redis에 반영되었습니다")
	}

	svc.handlerEndpointList(ctx, endpointListMsg("E2", "1002", "Not in use"))
	svc.handlerEndpointListComplete(ctx, ami.Message{"ActionID": "E2", "ListItems": "1"})

	if !mr.Exists("asterisk:exten:1002:device_state") {
		t.Error("현재 회차의 이벤트는 반영되어야 합니다")
	}
}

func TestEndpointSync_IncompleteListSkipsCleanup(t *testing.T) {
	svc, mr := newTestSyncServiceWithMiniRedis(t)
	ctx := context.Background()

	svc.endpoints = newListCollector(40*time.Millisecond, time.Second, svc.onEndpointRoundDone)

	seedEndpointKeys(mr, "1002")
	beginTestEndpointRound(t, svc, "E1")

	// Complete 이벤트가 오지 않아 idle 타임아웃으로 부분 반영됩니다.
	svc.handlerEndpointList(ctx, endpointListMsg("E1", "1001", "Not in use"))

	waitUntil(t, "부분 flush", func() bool { return mr.Exists("asterisk:exten:1001:device_state") })

	if !mr.Exists("asterisk:exten:1002:device_state") {
		t.Error("불완전한 목록으로 정상 단말(1002)의 키를 삭제하면 안 됩니다")
	}
}

func TestEndpointSync_StopPreventsTimerFlush(t *testing.T) {
	// #6: Stop 이후에는 타이머 콜백이 Redis를 갱신하지 않으며 Wait가 즉시 반환됩니다.
	svc, mr := newTestSyncServiceWithMiniRedis(t)
	ctx := context.Background()

	svc.endpoints = newListCollector(40*time.Millisecond, time.Second, svc.onEndpointRoundDone)
	beginTestEndpointRound(t, svc, "E1")
	svc.handlerEndpointList(ctx, endpointListMsg("E1", "1001", "Not in use"))

	svc.Stop()

	done := make(chan struct{})

	go func() {
		svc.Wait()
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Wait가 반환되지 않았습니다")
	}

	time.Sleep(120 * time.Millisecond)

	if mr.Exists("asterisk:exten:1001:device_state") {
		t.Error("Stop 이후 타이머가 Redis를 갱신했습니다")
	}
}

func TestSyncReachableScript_EmptyUserAgentPreservesExisting(t *testing.T) {
	// #8: UserAgent를 알 수 없어(조회 실패 등) 빈 값이 전달되어도 Redis의 기존 값을 지우지 않습니다.
	svc, mr := newTestSyncServiceWithMiniRedis(t)
	ctx := context.Background()
	key := "asterisk:exten:1001:reachability"

	mr.HSet(key, "state", string(ReachableStateAvailable), "ip_address", "192.168.1.10", "user_agent", "KeepMe/1.0")

	changed, err := syncReachableStateIfChangedScript.Run(ctx, svc.store.client, []string{key},
		string(ReachableStateAvailable), "192.168.1.10", "").Int()
	if err != nil {
		t.Fatal(err)
	}

	if changed != 0 {
		t.Errorf("changed = %d, want 0 (변경 없음)", changed)
	}

	if got := mr.HGet(key, "user_agent"); got != "KeepMe/1.0" {
		t.Errorf("user_agent = %q, want %q", got, "KeepMe/1.0")
	}

	// 다른 필드가 변경되어도 UserAgent는 보존됩니다.
	changed, err = syncReachableStateIfChangedScript.Run(ctx, svc.store.client, []string{key},
		string(ReachableStateUnavailable), "192.168.1.10", "").Int()
	if err != nil || changed != 1 {
		t.Fatalf("changed = %d, err = %v, want 1", changed, err)
	}

	if got := mr.HGet(key, "user_agent"); got != "KeepMe/1.0" {
		t.Errorf("상태 변경 후 user_agent = %q, want %q", got, "KeepMe/1.0")
	}
}

func waitUntil(t *testing.T, what string, cond func() bool) {
	t.Helper()

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}

		time.Sleep(10 * time.Millisecond)
	}

	t.Fatalf("timeout waiting for %s", what)
}

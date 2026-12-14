package service

import (
	"context"
	"encoding/json"
	"sync"
	"testing"
	"time"

	ami "common_lib/asterisk"
	"common_lib/redis"

	"github.com/alicebob/miniredis/v2"
	goredis "github.com/redis/go-redis/v9"
)

func TestExtractExtenFromChannel(t *testing.T) {
	tests := []struct {
		name     string
		channel  string
		expected string
	}{
		{
			name:     "PJSIP 채널 기본 형식",
			channel:  "PJSIP/3000-000000e6",
			expected: "3000",
		},
		{
			name:     "하이픈 포함 PJSIP 엔드포인트",
			channel:  "PJSIP/my-trunk-0000001a",
			expected: "my-trunk",
		},
		{
			name:     "하이픈 포함 PJSIP 내선",
			channel:  "PJSIP/ext-1001-a1b2c3d4",
			expected: "ext-1001",
		},
		{
			name:     "Local 채널 무시",
			channel:  "Local/3000@from-queue-00000001;1",
			expected: "",
		},
		{
			name:     "ZOMBIE 채널 무시",
			channel:  "PJSIP/3000-000000e6<ZOMBIE>",
			expected: "",
		},
		{
			name:     "SIP 채널 무시",
			channel:  "SIP/1001-00000001",
			expected: "",
		},
		{
			name:     "IAX2 채널 무시",
			channel:  "IAX2/1001-00000001",
			expected: "",
		},
		{
			name:     "unknown 엔드포인트 무시",
			channel:  "PJSIP/unknown-00000001",
			expected: "",
		},
		{
			name:     "ID 접미사가 없는 채널 무시",
			channel:  "PJSIP/4000",
			expected: "",
		},
		{
			name:     "빈 문자열",
			channel:  "",
			expected: "",
		},
		{
			name:     "잘못된 형식",
			channel:  "unknown",
			expected: "",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := extractExtenFromChannel(tt.channel)
			if got != tt.expected {
				t.Errorf("extractExtenFromChannel(%q) = %q, want %q", tt.channel, got, tt.expected)
			}
		})
	}
}

func TestExtractExtenFromDevice(t *testing.T) {
	tests := []struct {
		name     string
		device   string
		expected string
	}{
		{name: "PJSIP 내선", device: "PJSIP/3000", expected: "3000"},
		{name: "하이픈 포함 PJSIP 엔드포인트", device: "PJSIP/ext-1001", expected: "ext-1001"},
		{name: "Local 무시", device: "Local/3000@from-queue", expected: ""},
		{name: "Custom 힌트 무시", device: "Custom:dnd1001", expected: ""},
		{name: "unknown 무시", device: "PJSIP/unknown", expected: ""},
		{name: "빈 문자열", device: "", expected: ""},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := extractExtenFromDevice(tt.device)
			if got != tt.expected {
				t.Errorf("extractExtenFromDevice(%q) = %q, want %q", tt.device, got, tt.expected)
			}
		})
	}
}

func TestParseDeviceState(t *testing.T) {
	tests := []struct {
		input    string
		expected DeviceState
	}{
		{input: "Not in use", expected: DeviceStateIdle},
		{input: "NOT_INUSE", expected: DeviceStateIdle},
		{input: "In use", expected: DeviceStateUse},
		{input: "INUSE", expected: DeviceStateUse},
		{input: "Busy", expected: DeviceStateBusy},
		{input: "BUSY", expected: DeviceStateBusy},
		{input: "Ringing", expected: DeviceStateRinging},
		{input: "RINGING", expected: DeviceStateRinging},
		{input: "Ring+Inuse", expected: DeviceStateRingUse},
		{input: "RINGINUSE", expected: DeviceStateRingUse},
		{input: "On Hold", expected: DeviceStateHold},
		{input: "ONHOLD", expected: DeviceStateHold},
		{input: "Unavailable", expected: DeviceStateUnavailable},
		{input: "UNAVAILABLE", expected: DeviceStateUnavailable},
		{input: "Unknown", expected: DeviceStateUnknown},
		{input: "UNKNOWN", expected: DeviceStateUnknown},
		{input: "Invalid", expected: DeviceStateUnknown},
		{input: "INVALID", expected: DeviceStateUnknown},
	}

	for _, tt := range tests {
		t.Run(tt.input, func(t *testing.T) {
			if got := parseDeviceState(tt.input); got != tt.expected {
				t.Errorf("parseDeviceState(%q) = %q, want %q", tt.input, got, tt.expected)
			}
		})
	}
}

func TestCheckActionResponse(t *testing.T) {
	if err := checkActionResponse(ami.Message{"Response": "Success"}); err != nil {
		t.Errorf("Success 응답은 에러가 아니어야 합니다: %v", err)
	}

	if err := checkActionResponse(ami.Message{"Response": "Error", "Message": "Permission denied"}); err == nil {
		t.Error("Error 응답은 에러여야 합니다")
	}

	if err := checkActionResponse(ami.Message{}); err == nil {
		t.Error("Response 헤더가 없으면 에러여야 합니다")
	}
}

func TestParseContactState(t *testing.T) {
	tests := []struct {
		name     string
		input    string
		expected ReachableState
	}{
		{name: "Reachable", input: "Reachable", expected: ReachableStateAvailable},
		{name: "Updated", input: "Updated", expected: ReachableStateAvailable},
		{name: "Created", input: "Created", expected: ReachableStateAvailable},
		{name: "NonQualified", input: "NonQualified", expected: ReachableStateAvailable},
		{name: "Unreachable", input: "Unreachable", expected: ReachableStateUnavailable},
		{name: "Removed", input: "Removed", expected: ReachableStateUnavailable},
		{name: "Unknown", input: "Unknown", expected: ReachableStateUnknown},
		{name: "Unqualified", input: "Unqualified", expected: ReachableStateUnknown},
		{name: "정의되지 않은 값", input: "SomethingElse", expected: ReachableStateUnknown},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := parseContactState(tt.input)
			if got != tt.expected {
				t.Errorf("parseContactState(%q) = %q, want %q", tt.input, got, tt.expected)
			}
		})
	}
}

func newTestSyncServiceWithMiniRedis(t *testing.T) (*SyncService, *miniredis.Miniredis) {
	t.Helper()

	mr := miniredis.RunT(t)
	rdb := goredis.NewClient(&goredis.Options{Addr: mr.Addr()})
	t.Cleanup(func() {
		_ = rdb.Close()
	})

	svc := NewSyncService(nil, &redis.RedisClient{Client: rdb}, time.Hour)
	t.Cleanup(func() {
		svc.stopTimers()
	})

	return svc, mr
}

// testEndpointRound 는 items를 한 회차의 수집 결과로 포장합니다.
func testEndpointRound(items map[string]EndpointData, complete bool) collectResult[EndpointData] {
	keys := make(map[string]struct{}, len(items))
	for k := range items {
		keys[k] = struct{}{}
	}

	return collectResult[EndpointData]{Items: items, Keys: keys, Complete: complete}
}

func subscribeTestChannel(t *testing.T, svc *SyncService, channel string) *goredis.PubSub {
	t.Helper()

	ctx := context.Background()
	sub := svc.store.client.Subscribe(ctx, channel)
	if _, err := sub.Receive(ctx); err != nil {
		t.Fatalf("Pub/Sub 구독 실패 (%s): %v", channel, err)
	}

	t.Cleanup(func() {
		_ = sub.Close()
	})

	return sub
}

func receiveMessageWithTimeout(sub *goredis.PubSub, timeout time.Duration) (*goredis.Message, bool) {
	select {
	case msg := <-sub.Channel():
		return msg, true
	case <-time.After(timeout):
		return nil, false
	}
}

func receiveDeviceEvent(t *testing.T, sub *goredis.PubSub, timeout time.Duration) DeviceStateChangeEvent {
	t.Helper()

	msg, ok := receiveMessageWithTimeout(sub, timeout)
	if !ok {
		t.Fatal("DeviceState 이벤트가 발행되지 않았습니다")
	}

	var ev DeviceStateChangeEvent
	if err := json.Unmarshal([]byte(msg.Payload), &ev); err != nil {
		t.Fatalf("DeviceState 이벤트 역직렬화 실패: %v", err)
	}

	return ev
}

func TestHandlerContactStateChange(t *testing.T) {
	t.Run("통화 중 Unreachable 후 Reachable 수신 시 DeviceState가 Idle로 덮이지 않음", func(t *testing.T) {
		svc, mr := newTestSyncServiceWithMiniRedis(t)
		svc.tracker.updateKnownEndpoints(map[string]struct{}{"1001": {}}, true)
		devSub := subscribeTestChannel(t, svc, "asterisk:device_state")
		reachSub := subscribeTestChannel(t, svc, "asterisk:reachable_state")
		ctx := context.Background()

		devKey := "asterisk:exten:1001:device_state"
		reachKey := "asterisk:exten:1001:reachability"
		mr.HSet(devKey,
			"state", string(DeviceStateUse),
			"call_class", "Broadcast",
			"connected_line_num", "3000",
			"connected_line_name", "Broadcasting")
		mr.HSet(reachKey, "user_agent", "Yealink SIP-T46S")

		svc.handlerContactStateChange(ctx, ami.Message{
			"EndpointName":  "1001",
			"ContactStatus": "Unreachable",
			"URI":           "sip:1001@192.168.1.50:5060",
		})
		if _, ok := receiveMessageWithTimeout(reachSub, 500*time.Millisecond); !ok {
			t.Fatal("Unreachable ReachableState 이벤트가 발행되지 않았습니다")
		}

		svc.handlerContactStateChange(ctx, ami.Message{
			"EndpointName":  "1001",
			"ContactStatus": "Reachable",
			"URI":           "sip:1001@192.168.1.50:5060",
		})
		if _, ok := receiveMessageWithTimeout(reachSub, 500*time.Millisecond); !ok {
			t.Fatal("Reachable ReachableState 이벤트가 발행되지 않았습니다")
		}

		if got := mr.HGet(reachKey, "state"); got != string(ReachableStateAvailable) {
			t.Errorf("reachability state = %q, want %q", got, ReachableStateAvailable)
		}

		if got := mr.HGet(devKey, "state"); got != string(DeviceStateUse) {
			t.Errorf("device state = %q, want %q", got, DeviceStateUse)
		}

		if got := mr.HGet(devKey, "call_class"); got != "Broadcast" {
			t.Errorf("call_class = %q, want %q", got, "Broadcast")
		}

		if got := mr.HGet(devKey, "connected_line_num"); got != "3000" {
			t.Errorf("connected_line_num = %q, want %q", got, "3000")
		}

		if msg, ok := receiveMessageWithTimeout(devSub, 50*time.Millisecond); ok {
			t.Errorf("ContactStatus는 DeviceState 이벤트를 발행하지 않아야 합니다: %s", msg.Payload)
		}
	})

	for _, status := range []string{"Created", "NonQualified"} {
		t.Run("신규 단말_"+status+"_수신 시 Reachable 갱신 및 ContactSync 트리거", func(t *testing.T) {
			svc, mr := newTestSyncServiceWithMiniRedis(t)
			svc.tracker.updateKnownEndpoints(map[string]struct{}{"1001": {}}, true)
			devSub := subscribeTestChannel(t, svc, "asterisk:device_state")
			reachSub := subscribeTestChannel(t, svc, "asterisk:reachable_state")
			ctx := context.Background()

			reachKey := "asterisk:exten:1003:reachability"
			svc.handlerContactStateChange(ctx, ami.Message{
				"EndpointName":  "1003",
				"ContactStatus": status,
				"URI":           "sip:1003@192.168.1.60:5060",
			})

			if got := mr.HGet(reachKey, "state"); got != string(ReachableStateAvailable) {
				t.Errorf("reachability state = %q, want %q", got, ReachableStateAvailable)
			}

			if _, ok := receiveMessageWithTimeout(reachSub, 500*time.Millisecond); !ok {
				t.Error("ReachableState 이벤트가 발행되지 않았습니다")
			}

			if msg, ok := receiveMessageWithTimeout(devSub, 50*time.Millisecond); ok {
				t.Errorf("ContactStatus는 DeviceState 이벤트를 발행하지 않아야 합니다: %s", msg.Payload)
			}

			svc.contacts.reqMu.Lock()
			timerSet := svc.contacts.syncTimer != nil
			svc.contacts.reqMu.Unlock()

			if !timerSet {
				t.Error("prevUA가 비어 있는 신규 Reachable 단말은 contacts.syncTimer가 설정되어야 합니다")
			}
		})
	}
}

func TestCallWaiting_MultiChannel(t *testing.T) {
	svc, mr := newTestSyncServiceWithMiniRedis(t)
	svc.tracker.updateKnownEndpoints(map[string]struct{}{"1001": {}}, true)
	devSub := subscribeTestChannel(t, svc, "asterisk:device_state")
	ctx := context.Background()
	devKey := "asterisk:exten:1001:device_state"

	// 1. 첫 번째 통화 연결 (uid1 Up -> DSC INUSE)
	svc.handlerNewStateChange(ctx, ami.Message{
		"Channel":           "PJSIP/1001-00000001",
		"Uniqueid":          "uid-1",
		"ChannelState":      "6",
		"ConnectedLineNum":  "2001",
		"ConnectedLineName": "Caller1",
	})
	svc.handlerDeviceStateChange(ctx, ami.Message{
		"Device": "PJSIP/1001",
		"State":  "INUSE",
	})

	ev := receiveDeviceEvent(t, devSub, 500*time.Millisecond)
	if ev.State != string(DeviceStateUse) || ev.ConnectedLineNum != "2001" || ev.ConnectedLineName != "Caller1" {
		t.Fatalf("1단계 이벤트 불일치: %+v", ev)
	}

	// 2. 두 번째 채널 착신 (uid2 Ringing -> DSC RINGINUSE)
	// RingUse 상태에서 대표 상대방 정보는 기존 통화(Use) 상대인 2001을 유지해야 합니다.
	svc.handlerNewStateChange(ctx, ami.Message{
		"Channel":           "PJSIP/1001-00000002",
		"Uniqueid":          "uid-2",
		"ChannelState":      "5",
		"ConnectedLineNum":  "2002",
		"ConnectedLineName": "Caller2",
	})
	if msg, ok := receiveMessageWithTimeout(devSub, 50*time.Millisecond); ok {
		t.Fatalf("DSC 전 Newstate(Ringing)만으로 중복 이벤트가 발행되면 안 됩니다: %s", msg.Payload)
	}

	svc.handlerDeviceStateChange(ctx, ami.Message{
		"Device": "PJSIP/1001",
		"State":  "RINGINUSE",
	})

	ev = receiveDeviceEvent(t, devSub, 500*time.Millisecond)
	if ev.State != string(DeviceStateRingUse) || ev.ConnectedLineNum != "2001" || ev.ConnectedLineName != "Caller1" {
		t.Fatalf("2단계(RingUse) 이벤트 불일치: %+v", ev)
	}

	// 3. 두 번째 채널 종료 (uid2 Hangup -> DSC INUSE) — 첫 통화가 유지되므로 Idle이 되면 안 됩니다.
	svc.handlerHangup(ctx, ami.Message{
		"Channel":  "PJSIP/1001-00000002",
		"Uniqueid": "uid-2",
	})
	svc.handlerDeviceStateChange(ctx, ami.Message{
		"Device": "PJSIP/1001",
		"State":  "INUSE",
	})

	ev = receiveDeviceEvent(t, devSub, 500*time.Millisecond)
	if ev.State != string(DeviceStateUse) || ev.ConnectedLineNum != "2001" || ev.ConnectedLineName != "Caller1" {
		t.Fatalf("3단계(2번 종료 후 Use 유지) 이벤트 불일치: %+v", ev)
	}

	if got := mr.HGet(devKey, "state"); got != string(DeviceStateUse) {
		t.Fatalf("Redis state = %q, want %q", got, DeviceStateUse)
	}

	// 4. 첫 번째 채널 종료 (uid1 Hangup -> DSC NOT_INUSE)
	svc.handlerHangup(ctx, ami.Message{
		"Channel":  "PJSIP/1001-00000001",
		"Uniqueid": "uid-1",
	})
	if msg, ok := receiveMessageWithTimeout(devSub, 50*time.Millisecond); ok {
		t.Fatalf("마지막 채널 Hangup 직후 DSC 전에 중간 이벤트가 발행되면 안 됩니다: %s", msg.Payload)
	}

	svc.handlerDeviceStateChange(ctx, ami.Message{
		"Device": "PJSIP/1001",
		"State":  "NOT_INUSE",
	})

	ev = receiveDeviceEvent(t, devSub, 500*time.Millisecond)
	if ev.State != string(DeviceStateIdle) || ev.ConnectedLineNum != "" || ev.ConnectedLineName != "" {
		t.Fatalf("4단계(Idle) 이벤트 불일치: %+v", ev)
	}
}

func TestMultiContactFork(t *testing.T) {
	svc, mr := newTestSyncServiceWithMiniRedis(t)
	svc.tracker.updateKnownEndpoints(map[string]struct{}{"1001": {}}, true)
	devSub := subscribeTestChannel(t, svc, "asterisk:device_state")
	ctx := context.Background()
	devKey := "asterisk:exten:1001:device_state"

	// 두 Contact 동시 착신
	svc.handlerNewStateChange(ctx, ami.Message{
		"Channel":          "PJSIP/1001-00000010",
		"Uniqueid":         "fork-1",
		"ChannelState":     "5",
		"ConnectedLineNum": "3001",
	})
	svc.handlerNewStateChange(ctx, ami.Message{
		"Channel":          "PJSIP/1001-00000011",
		"Uniqueid":         "fork-2",
		"ChannelState":     "5",
		"ConnectedLineNum": "3001",
	})
	svc.handlerDeviceStateChange(ctx, ami.Message{
		"Device": "PJSIP/1001",
		"State":  "RINGING",
	})
	_ = receiveDeviceEvent(t, devSub, 500*time.Millisecond)

	// fork-1 응답, fork-2 취소
	svc.handlerNewStateChange(ctx, ami.Message{
		"Channel":          "PJSIP/1001-00000010",
		"Uniqueid":         "fork-1",
		"ChannelState":     "6",
		"ConnectedLineNum": "3001",
	})
	svc.handlerHangup(ctx, ami.Message{
		"Channel":  "PJSIP/1001-00000011",
		"Uniqueid": "fork-2",
	})
	svc.handlerDeviceStateChange(ctx, ami.Message{
		"Device": "PJSIP/1001",
		"State":  "INUSE",
	})

	ev := receiveDeviceEvent(t, devSub, 500*time.Millisecond)
	if ev.State != string(DeviceStateUse) || ev.ConnectedLineNum != "3001" {
		t.Fatalf("다중 Contact 응답 후 이벤트 불일치: %+v", ev)
	}

	if got := mr.HGet(devKey, "state"); got != string(DeviceStateUse) {
		t.Fatalf("Redis state = %q, want %q", got, DeviceStateUse)
	}
}

func TestHoldUnholdAndHoldWithRinging(t *testing.T) {
	svc, _ := newTestSyncServiceWithMiniRedis(t)
	svc.tracker.updateKnownEndpoints(map[string]struct{}{"1001": {}}, true)
	devSub := subscribeTestChannel(t, svc, "asterisk:device_state")
	ctx := context.Background()

	svc.handlerNewStateChange(ctx, ami.Message{
		"Channel":          "PJSIP/1001-00000020",
		"Uniqueid":         "hold-1",
		"ChannelState":     "6",
		"ConnectedLineNum": "4001",
	})
	svc.handlerDeviceStateChange(ctx, ami.Message{
		"Device": "PJSIP/1001",
		"State":  "INUSE",
	})
	_ = receiveDeviceEvent(t, devSub, 500*time.Millisecond)

	// 보류 진입
	svc.handlerHoldChange(ctx, ami.Message{
		"Channel":  "PJSIP/1001-00000020",
		"Uniqueid": "hold-1",
	}, true)
	svc.handlerDeviceStateChange(ctx, ami.Message{
		"Device": "PJSIP/1001",
		"State":  "ONHOLD",
	})
	ev := receiveDeviceEvent(t, devSub, 500*time.Millisecond)
	if ev.State != string(DeviceStateHold) || ev.ConnectedLineNum != "4001" {
		t.Fatalf("Hold 이벤트 불일치: %+v", ev)
	}

	// 보류 중 신규 착신 -> RingUse (보류된 Up 채널의 상대방 정보 유지)
	svc.handlerNewStateChange(ctx, ami.Message{
		"Channel":          "PJSIP/1001-00000021",
		"Uniqueid":         "hold-2",
		"ChannelState":     "5",
		"ConnectedLineNum": "4002",
	})
	svc.handlerDeviceStateChange(ctx, ami.Message{
		"Device": "PJSIP/1001",
		"State":  "RINGINUSE",
	})
	ev = receiveDeviceEvent(t, devSub, 500*time.Millisecond)
	if ev.State != string(DeviceStateRingUse) || ev.ConnectedLineNum != "4001" {
		t.Fatalf("Hold+Ringing 이벤트 불일치: %+v", ev)
	}

	// 신규 착신 종료 + 보류 해제 -> Use
	svc.handlerHangup(ctx, ami.Message{
		"Channel":  "PJSIP/1001-00000021",
		"Uniqueid": "hold-2",
	})
	svc.handlerHoldChange(ctx, ami.Message{
		"Channel":  "PJSIP/1001-00000020",
		"Uniqueid": "hold-1",
	}, false)
	svc.handlerDeviceStateChange(ctx, ami.Message{
		"Device": "PJSIP/1001",
		"State":  "INUSE",
	})
	ev = receiveDeviceEvent(t, devSub, 500*time.Millisecond)
	if ev.State != string(DeviceStateUse) || ev.ConnectedLineNum != "4001" {
		t.Fatalf("Unhold 이벤트 불일치: %+v", ev)
	}
}

func TestEventOrderPermutations(t *testing.T) {
	t.Run("DSC가 Newstate보다 먼저 도착해도 최종 상태 일치", func(t *testing.T) {
		svc, mr := newTestSyncServiceWithMiniRedis(t)
		svc.tracker.updateKnownEndpoints(map[string]struct{}{"1001": {}}, true)
		ctx := context.Background()
		devKey := "asterisk:exten:1001:device_state"

		svc.handlerDeviceStateChange(ctx, ami.Message{
			"Device": "PJSIP/1001",
			"State":  "INUSE",
		})
		svc.handlerNewStateChange(ctx, ami.Message{
			"Channel":           "PJSIP/1001-00000030",
			"Uniqueid":          "perm-1",
			"ChannelState":      "6",
			"ConnectedLineNum":  "5001",
			"ConnectedLineName": "Broadcasting-Zone1",
		})

		if got := mr.HGet(devKey, "state"); got != string(DeviceStateUse) {
			t.Errorf("state = %q, want %q", got, DeviceStateUse)
		}

		if got := mr.HGet(devKey, "call_class"); got != "Broadcast" {
			t.Errorf("call_class = %q, want %q", got, "Broadcast")
		}

		if got := mr.HGet(devKey, "connected_line_num"); got != "5001" {
			t.Errorf("connected_line_num = %q, want %q", got, "5001")
		}
	})

	t.Run("DSC NOT_INUSE가 Hangup보다 먼저 도착해도 최종 상태 일치", func(t *testing.T) {
		svc, mr := newTestSyncServiceWithMiniRedis(t)
		svc.tracker.updateKnownEndpoints(map[string]struct{}{"1001": {}}, true)
		devSub := subscribeTestChannel(t, svc, "asterisk:device_state")
		ctx := context.Background()
		devKey := "asterisk:exten:1001:device_state"

		svc.handlerNewStateChange(ctx, ami.Message{
			"Channel":          "PJSIP/1001-00000031",
			"Uniqueid":         "perm-2",
			"ChannelState":     "6",
			"ConnectedLineNum": "5002",
		})
		svc.handlerDeviceStateChange(ctx, ami.Message{
			"Device": "PJSIP/1001",
			"State":  "INUSE",
		})
		_ = receiveDeviceEvent(t, devSub, 500*time.Millisecond)

		svc.handlerDeviceStateChange(ctx, ami.Message{
			"Device": "PJSIP/1001",
			"State":  "NOT_INUSE",
		})
		ev := receiveDeviceEvent(t, devSub, 500*time.Millisecond)
		if ev.State != string(DeviceStateIdle) || ev.ConnectedLineNum != "" {
			t.Fatalf("Idle 이벤트 불일치: %+v", ev)
		}

		svc.handlerHangup(ctx, ami.Message{
			"Channel":  "PJSIP/1001-00000031",
			"Uniqueid": "perm-2",
		})
		if msg, ok := receiveMessageWithTimeout(devSub, 50*time.Millisecond); ok {
			t.Fatalf("Idle 이후 Hangup은 추가 이벤트를 발행하지 않아야 합니다: %s", msg.Payload)
		}

		if got := mr.HGet(devKey, "state"); got != string(DeviceStateIdle) {
			t.Errorf("state = %q, want %q", got, DeviceStateIdle)
		}
	})
}

func TestUnknownHangupAndFilteredChannels(t *testing.T) {
	svc, mr := newTestSyncServiceWithMiniRedis(t)
	svc.tracker.updateKnownEndpoints(map[string]struct{}{"1001": {}}, true)
	devSub := subscribeTestChannel(t, svc, "asterisk:device_state")
	ctx := context.Background()

	// 1001 통화 중
	svc.handlerNewStateChange(ctx, ami.Message{
		"Channel":          "PJSIP/1001-00000040",
		"Uniqueid":         "known-1",
		"ChannelState":     "6",
		"ConnectedLineNum": "6001",
	})
	svc.handlerDeviceStateChange(ctx, ami.Message{
		"Device": "PJSIP/1001",
		"State":  "INUSE",
	})
	_ = receiveDeviceEvent(t, devSub, 500*time.Millisecond)

	// 모르는 uid Hangup, Local 채널, ZOMBIE 채널은 무시
	svc.handlerHangup(ctx, ami.Message{
		"Channel":  "PJSIP/1001-00000099",
		"Uniqueid": "unknown-uid",
	})
	svc.handlerHangup(ctx, ami.Message{
		"Channel":  "Local/1001@from-queue-00000001;1",
		"Uniqueid": "local-uid",
	})
	svc.handlerNewStateChange(ctx, ami.Message{
		"Channel":          "PJSIP/1001-00000040<ZOMBIE>",
		"Uniqueid":         "zombie-uid",
		"ChannelState":     "6",
		"ConnectedLineNum": "9999",
	})

	if msg, ok := receiveMessageWithTimeout(devSub, 50*time.Millisecond); ok {
		t.Fatalf("무시 대상 이벤트가 발행되었습니다: %s", msg.Payload)
	}

	if got := mr.HGet("asterisk:exten:1001:device_state", "state"); got != string(DeviceStateUse) {
		t.Errorf("state = %q, want %q", got, DeviceStateUse)
	}
}

func TestNewConnectedLineAndRename(t *testing.T) {
	svc, mr := newTestSyncServiceWithMiniRedis(t)
	svc.tracker.updateKnownEndpoints(map[string]struct{}{"1001": {}}, true)
	devSub := subscribeTestChannel(t, svc, "asterisk:device_state")
	ctx := context.Background()
	devKey := "asterisk:exten:1001:device_state"

	svc.handlerNewStateChange(ctx, ami.Message{
		"Channel":           "PJSIP/1001-00000050",
		"Uniqueid":          "colp-1",
		"ChannelState":      "6",
		"ConnectedLineNum":  "7001",
		"ConnectedLineName": "UserA",
	})
	svc.handlerDeviceStateChange(ctx, ami.Message{
		"Device": "PJSIP/1001",
		"State":  "INUSE",
	})
	_ = receiveDeviceEvent(t, devSub, 500*time.Millisecond)

	// 통화 전환으로 상대방 변경 (NewConnectedLine)
	svc.handlerNewConnectedLine(ctx, ami.Message{
		"Channel":           "PJSIP/1001-00000050",
		"Uniqueid":          "colp-1",
		"ConnectedLineNum":  "7002",
		"ConnectedLineName": "Broadcasting-Hall",
	})

	ev := receiveDeviceEvent(t, devSub, 500*time.Millisecond)
	if ev.ConnectedLineNum != "7002" || ev.CallClass != "Broadcast" {
		t.Fatalf("NewConnectedLine 반영 실패: %+v", ev)
	}

	// 동일 값 재수신 시 중복 미발행
	svc.handlerNewConnectedLine(ctx, ami.Message{
		"Channel":           "PJSIP/1001-00000050",
		"Uniqueid":          "colp-1",
		"ConnectedLineNum":  "7002",
		"ConnectedLineName": "Broadcasting-Hall",
	})
	if msg, ok := receiveMessageWithTimeout(devSub, 50*time.Millisecond); ok {
		t.Fatalf("동일 값 재수신 시 중복 발행되면 안 됩니다: %s", msg.Payload)
	}

	// ZOMBIE로 Rename 시 채널 맵과 인덱스에서 정리되지만 상태는 DSC 전까지 유지
	svc.handlerRename(ctx, ami.Message{
		"Channel":  "PJSIP/1001-00000050",
		"Newname":  "PJSIP/1001-00000050<ZOMBIE>",
		"Uniqueid": "colp-1",
	})

	if got := mr.HGet(devKey, "state"); got != string(DeviceStateUse) {
		t.Errorf("Rename<ZOMBIE> 직후 state = %q, want %q", got, DeviceStateUse)
	}

	svc.tracker.mu.Lock()
	_, inView := svc.tracker.views["1001"].chans["colp-1"]
	_, inIdx := svc.tracker.chanIndex["colp-1"]
	svc.tracker.mu.Unlock()

	if inView || inIdx {
		t.Errorf("Rename<ZOMBIE> 후 채널이 정리되어야 합니다 (inView=%v, inIdx=%v)", inView, inIdx)
	}
}

func TestNewChannelAndRenameTransfer(t *testing.T) {
	svc, mr := newTestSyncServiceWithMiniRedis(t)
	svc.tracker.updateKnownEndpoints(map[string]struct{}{"1001": {}, "1002": {}, "8888": {}}, true)
	devSub := subscribeTestChannel(t, svc, "asterisk:device_state")
	ctx := context.Background()

	// 발신 채널 생성(Newchannel, Ring=4) + DSC(INUSE) -> Use + 상대번호 반영
	svc.handlerNewChannel(ctx, ami.Message{
		"Channel":           "PJSIP/1001-00000055",
		"Uniqueid":          "newch-1",
		"ChannelState":      "4",
		"ConnectedLineNum":  "8888",
		"ConnectedLineName": "Target8888",
	})
	svc.handlerDeviceStateChange(ctx, ami.Message{
		"Device": "PJSIP/1001",
		"State":  "INUSE",
	})

	ev := receiveDeviceEvent(t, devSub, 500*time.Millisecond)
	if ev.Exten != "1001" || ev.State != string(DeviceStateUse) || ev.ConnectedLineNum != "8888" {
		t.Fatalf("Newchannel + DSC 이벤트 불일치: %+v", ev)
	}

	// Pickup/Masquerade로 1001 -> 1002로 Rename 이동
	svc.handlerDeviceStateChange(ctx, ami.Message{
		"Device": "PJSIP/1002",
		"State":  "INUSE",
	})
	_ = receiveDeviceEvent(t, devSub, 500*time.Millisecond)

	svc.handlerRename(ctx, ami.Message{
		"Channel":  "PJSIP/1001-00000055",
		"Newname":  "PJSIP/1002-00000055",
		"Uniqueid": "newch-1",
	})

	ev = receiveDeviceEvent(t, devSub, 500*time.Millisecond)
	if ev.Exten != "1002" || ev.State != string(DeviceStateUse) || ev.ConnectedLineNum != "8888" {
		t.Fatalf("Rename 이동 후 1002 이벤트 불일치: %+v", ev)
	}

	if got := mr.HGet("asterisk:exten:1002:device_state", "connected_line_num"); got != "8888" {
		t.Errorf("1002 connected_line_num = %q, want %q", got, "8888")
	}

	svc.tracker.mu.Lock()
	owner := svc.tracker.chanIndex["newch-1"]
	_, oldExists := svc.tracker.views["1001"].chans["newch-1"]
	_, newExists := svc.tracker.views["1002"].chans["newch-1"]
	svc.tracker.mu.Unlock()

	if owner != "1002" || oldExists || !newExists {
		t.Errorf("Rename 후 채널 소유권 불일치 (owner=%q, oldExists=%v, newExists=%v)", owner, oldExists, newExists)
	}
}

func TestRingUse_PrimaryHangupSwitchesToRingingAndHoldPriority(t *testing.T) {
	t.Run("RingUse에서 기존 통화(uid-1)가 먼저 종료되면 남은 착신(uid-2) 상대로 전환", func(t *testing.T) {
		svc, mr := newTestSyncServiceWithMiniRedis(t)
		svc.tracker.updateKnownEndpoints(map[string]struct{}{"1001": {}, "2002": {}, "3002": {}}, true)
		devSub := subscribeTestChannel(t, svc, "asterisk:device_state")
		ctx := context.Background()

		svc.handlerNewStateChange(ctx, ami.Message{
			"Channel":          "PJSIP/1001-00000090",
			"Uniqueid":         "ru-1",
			"ChannelState":     "6",
			"ConnectedLineNum": "2001",
		})
		svc.handlerDeviceStateChange(ctx, ami.Message{
			"Device": "PJSIP/1001",
			"State":  "INUSE",
		})
		_ = receiveDeviceEvent(t, devSub, 500*time.Millisecond)

		svc.handlerNewStateChange(ctx, ami.Message{
			"Channel":          "PJSIP/1001-00000091",
			"Uniqueid":         "ru-2",
			"ChannelState":     "5",
			"ConnectedLineNum": "2002",
		})
		svc.handlerDeviceStateChange(ctx, ami.Message{
			"Device": "PJSIP/1001",
			"State":  "RINGINUSE",
		})
		ev := receiveDeviceEvent(t, devSub, 500*time.Millisecond)
		if ev.ConnectedLineNum != "2001" {
			t.Fatalf("RingUse 대표 상대 = %q, want %q", ev.ConnectedLineNum, "2001")
		}

		// 기존 통화(ru-1)가 먼저 종료되고 착신(ru-2)이 남음
		svc.handlerHangup(ctx, ami.Message{
			"Channel":  "PJSIP/1001-00000090",
			"Uniqueid": "ru-1",
		})
		svc.handlerDeviceStateChange(ctx, ami.Message{
			"Device": "PJSIP/1001",
			"State":  "RINGING",
		})

		if got := mr.HGet("asterisk:exten:1001:device_state", "state"); got != string(DeviceStateRinging) {
			t.Errorf("state = %q, want %q", got, DeviceStateRinging)
		}

		if got := mr.HGet("asterisk:exten:1001:device_state", "connected_line_num"); got != "2002" {
			t.Errorf("connected_line_num = %q, want %q", got, "2002")
		}
	})

	t.Run("Up(비보류) 채널이 Up(보류) 채널보다 대표 우선순위가 높음", func(t *testing.T) {
		svc, mr := newTestSyncServiceWithMiniRedis(t)
		svc.tracker.updateKnownEndpoints(map[string]struct{}{"1001": {}, "2002": {}, "3002": {}}, true)
		ctx := context.Background()

		svc.handlerNewStateChange(ctx, ami.Message{
			"Channel":          "PJSIP/1001-00000092",
			"Uniqueid":         "hp-1",
			"ChannelState":     "6",
			"ConnectedLineNum": "3001",
		})
		svc.handlerHoldChange(ctx, ami.Message{
			"Channel":  "PJSIP/1001-00000092",
			"Uniqueid": "hp-1",
		}, true)
		svc.handlerNewStateChange(ctx, ami.Message{
			"Channel":          "PJSIP/1001-00000093",
			"Uniqueid":         "hp-2",
			"ChannelState":     "6",
			"ConnectedLineNum": "3002",
		})
		svc.handlerDeviceStateChange(ctx, ami.Message{
			"Device": "PJSIP/1001",
			"State":  "INUSE",
		})

		if got := mr.HGet("asterisk:exten:1001:device_state", "connected_line_num"); got != "3002" {
			t.Errorf("connected_line_num = %q, want %q (비보류 Up 채널 우선)", got, "3002")
		}
	})

	t.Run("재기동 직후 미추적 Uniqueid의 Hold 이벤트가 Redis 통화 메타를 덮지 않음", func(t *testing.T) {
		svc, mr := newTestSyncServiceWithMiniRedis(t)
		svc.tracker.updateKnownEndpoints(map[string]struct{}{"1001": {}, "2002": {}, "3002": {}}, true)
		devSub := subscribeTestChannel(t, svc, "asterisk:device_state")
		ctx := context.Background()

		devKey := "asterisk:exten:1001:device_state"
		mr.HSet(devKey,
			"state", string(DeviceStateUse),
			"call_class", "Broadcast",
			"connected_line_num", "9999",
			"connected_line_name", "Broadcasting-Zone1")

		svc.tracker.mu.Lock()
		svc.tracker.getOrCreateViewLocked("1001").devState = DeviceStateUse
		svc.tracker.mu.Unlock()

		svc.handlerHoldChange(ctx, ami.Message{
			"Channel":  "PJSIP/1001-00000094",
			"Uniqueid": "untracked-hold-uid",
		}, true)

		if got := mr.HGet(devKey, "connected_line_num"); got != "9999" {
			t.Errorf("connected_line_num = %q, want %q", got, "9999")
		}

		if got := mr.HGet(devKey, "call_class"); got != "Broadcast" {
			t.Errorf("call_class = %q, want %q", got, "Broadcast")
		}

		if msg, ok := receiveMessageWithTimeout(devSub, 50*time.Millisecond); ok {
			t.Errorf("미추적 Hold 이벤트는 발행되지 않아야 합니다: %s", msg.Payload)
		}
	})
}

func TestFullSync_PreservesCallMetaAndSkipsStaleDSC(t *testing.T) {
	t.Run("통화 중 주기 동기화 시 상대방 정보 보존 및 무변경 시 이벤트 미발행", func(t *testing.T) {
		svc, mr := newTestSyncServiceWithMiniRedis(t)
		svc.tracker.updateKnownEndpoints(map[string]struct{}{"1001": {}, "1002": {}, "1003": {}}, true)
		devSub := subscribeTestChannel(t, svc, "asterisk:device_state")
		reachSub := subscribeTestChannel(t, svc, "asterisk:reachable_state")
		ctx := context.Background()

		// 초기 상태: 1001 통화 중 (Broadcast)
		mr.HSet("asterisk:exten:1001:reachability",
			"state", string(ReachableStateAvailable),
			"ip_address", "192.168.1.10",
			"user_agent", "Yealink")

		svc.handlerNewStateChange(ctx, ami.Message{
			"Channel":           "PJSIP/1001-00000060",
			"Uniqueid":          "sync-1",
			"ChannelState":      "6",
			"ConnectedLineNum":  "9999",
			"ConnectedLineName": "Broadcasting-Zone1",
		})
		svc.handlerDeviceStateChange(ctx, ami.Message{
			"Device": "PJSIP/1001",
			"State":  "INUSE",
		})
		_ = receiveDeviceEvent(t, devSub, 500*time.Millisecond)

		// 주기 동기화 버퍼에 동일한 In use 도착
		svc.tracker.markSyncStarted(time.Now().Add(time.Second))

		buf := map[string]EndpointData{}
		buf["1001"] = EndpointData{
			DeviceState:    DeviceStateUse,
			ReachableState: ReachableStateAvailable,
			IPAddress:      "192.168.1.10",
		}

		svc.flushEndpointItems(ctx, testEndpointRound(buf, true))

		devKey := "asterisk:exten:1001:device_state"
		if got := mr.HGet(devKey, "connected_line_num"); got != "9999" {
			t.Errorf("connected_line_num = %q, want %q", got, "9999")
		}

		if got := mr.HGet(devKey, "call_class"); got != "Broadcast" {
			t.Errorf("call_class = %q, want %q", got, "Broadcast")
		}

		if msg, ok := receiveMessageWithTimeout(devSub, 50*time.Millisecond); ok {
			t.Errorf("변화 없는 주기 동기화에서 DeviceState 이벤트가 발행되었습니다: %s", msg.Payload)
		}

		if msg, ok := receiveMessageWithTimeout(reachSub, 50*time.Millisecond); ok {
			t.Errorf("변화 없는 주기 동기화에서 ReachableState 이벤트가 발행되었습니다: %s", msg.Payload)
		}
	})

	t.Run("동기화 시작 이후 도착한 실시간 DSC는 오래된 EndpointList 값에 덮이지 않음", func(t *testing.T) {
		svc, mr := newTestSyncServiceWithMiniRedis(t)
		svc.tracker.updateKnownEndpoints(map[string]struct{}{"1001": {}, "1002": {}, "1003": {}}, true)
		ctx := context.Background()

		baseTime := time.Date(2026, 12, 3, 18, 0, 0, 0, time.Local)
		now := baseTime
		svc.nowFunc = func() time.Time { return now }

		// T0: full sync 시작
		svc.tracker.markSyncStarted(baseTime)

		// T0+1s: 실시간 DSC(INUSE) 도착
		now = baseTime.Add(time.Second)
		svc.handlerNewStateChange(ctx, ami.Message{
			"Channel":          "PJSIP/1001-00000061",
			"Uniqueid":         "race-1",
			"ChannelState":     "6",
			"ConnectedLineNum": "8001",
		})
		svc.handlerDeviceStateChange(ctx, ami.Message{
			"Device": "PJSIP/1001",
			"State":  "INUSE",
		})

		// T0+2s: 오래된 EndpointList(Not in use) flush 실행
		now = baseTime.Add(2 * time.Second)
		buf := map[string]EndpointData{}
		buf["1001"] = EndpointData{
			DeviceState:    DeviceStateIdle,
			ReachableState: ReachableStateAvailable,
			IPAddress:      "192.168.1.10",
		}

		svc.flushEndpointItems(ctx, testEndpointRound(buf, true))

		if got := mr.HGet("asterisk:exten:1001:device_state", "state"); got != string(DeviceStateUse) {
			t.Errorf("state = %q, want %q (실시간 DSC가 보존되어야 합니다)", got, DeviceStateUse)
		}
	})

	t.Run("재기동 직후 로컬 채널 메타가 비어 있어도 Redis의 활성 통화 메타를 보존하고 Idle 전이 시 초기화", func(t *testing.T) {
		svc, mr := newTestSyncServiceWithMiniRedis(t)
		svc.tracker.updateKnownEndpoints(map[string]struct{}{"1001": {}, "1002": {}, "1003": {}}, true)
		ctx := context.Background()

		devKey := "asterisk:exten:1001:device_state"
		mr.HSet(devKey,
			"state", string(DeviceStateUse),
			"call_class", "Broadcast",
			"connected_line_num", "9999",
			"connected_line_name", "Broadcasting-Zone1")

		// Use -> Hold 전이 시 메타 보존
		buf := map[string]EndpointData{}
		buf["1001"] = EndpointData{
			DeviceState:    DeviceStateHold,
			ReachableState: ReachableStateAvailable,
			IPAddress:      "192.168.1.10",
		}

		svc.flushEndpointItems(ctx, testEndpointRound(buf, true))

		if got := mr.HGet(devKey, "state"); got != string(DeviceStateHold) {
			t.Errorf("state = %q, want %q", got, DeviceStateHold)
		}

		if got := mr.HGet(devKey, "connected_line_num"); got != "9999" {
			t.Errorf("connected_line_num = %q, want %q", got, "9999")
		}

		if got := mr.HGet(devKey, "call_class"); got != "Broadcast" {
			t.Errorf("call_class = %q, want %q", got, "Broadcast")
		}

		// Hold -> Idle 전이 시 메타 초기화
		buf = map[string]EndpointData{}
		buf["1001"] = EndpointData{
			DeviceState:    DeviceStateIdle,
			ReachableState: ReachableStateAvailable,
			IPAddress:      "192.168.1.10",
		}

		svc.flushEndpointItems(ctx, testEndpointRound(buf, true))

		if got := mr.HGet(devKey, "state"); got != string(DeviceStateIdle) {
			t.Errorf("state = %q, want %q", got, DeviceStateIdle)
		}

		if got := mr.HGet(devKey, "connected_line_num"); got != "" {
			t.Errorf("connected_line_num = %q, want empty", got)
		}

		if got := mr.HGet(devKey, "call_class"); got != "Normal" {
			t.Errorf("call_class = %q, want %q", got, "Normal")
		}
	})

	t.Run("동기화 시작 이후 도착한 실시간 ContactStatus는 오래된 EndpointList Reachability에 덮이지 않음", func(t *testing.T) {
		svc, mr := newTestSyncServiceWithMiniRedis(t)
		svc.tracker.updateKnownEndpoints(map[string]struct{}{"1001": {}, "1002": {}, "1003": {}}, true)
		ctx := context.Background()

		baseTime := time.Date(2026, 12, 3, 18, 0, 0, 0, time.Local)
		now := baseTime
		svc.nowFunc = func() time.Time { return now }

		svc.tracker.markSyncStarted(baseTime)

		// T0+1s: 실시간 ContactStatus(Unreachable) 도착
		now = baseTime.Add(time.Second)
		svc.handlerContactStateChange(ctx, ami.Message{
			"EndpointName":  "1001",
			"ContactStatus": "Unreachable",
			"URI":           "sip:1001@192.168.1.10:5060",
		})

		// T0+2s: 오래된 EndpointList(Reachable) flush 실행
		now = baseTime.Add(2 * time.Second)
		buf := map[string]EndpointData{}
		buf["1001"] = EndpointData{
			DeviceState:    DeviceStateIdle,
			ReachableState: ReachableStateAvailable,
			IPAddress:      "192.168.1.10",
		}

		svc.flushEndpointItems(ctx, testEndpointRound(buf, true))

		if got := mr.HGet("asterisk:exten:1001:reachability", "state"); got != string(ReachableStateUnavailable) {
			t.Errorf("reachability state = %q, want %q", got, ReachableStateUnavailable)
		}
	})

	t.Run("삭제된 단말은 Redis 키와 메모리 뷰/인덱스에서 모두 정리됨", func(t *testing.T) {
		svc, mr := newTestSyncServiceWithMiniRedis(t)
		svc.tracker.updateKnownEndpoints(map[string]struct{}{"1001": {}, "1002": {}, "1003": {}}, true)
		ctx := context.Background()

		// 1001(유지), 1002(삭제 예정, Redis+메모리), 1003(삭제 예정, 메모리에만 존재)
		mr.HSet("asterisk:exten:1002:device_state", "state", string(DeviceStateIdle))
		mr.HSet("asterisk:exten:1002:reachability", "state", string(ReachableStateAvailable))

		svc.handlerNewStateChange(ctx, ami.Message{
			"Channel":          "PJSIP/1002-00000095",
			"Uniqueid":         "del-1002",
			"ChannelState":     "6",
			"ConnectedLineNum": "2001",
		})
		svc.handlerNewStateChange(ctx, ami.Message{
			"Channel":          "PJSIP/1003-00000096",
			"Uniqueid":         "del-1003",
			"ChannelState":     "6",
			"ConnectedLineNum": "2002",
		})

		buf := map[string]EndpointData{}
		buf["1001"] = EndpointData{
			DeviceState:    DeviceStateIdle,
			ReachableState: ReachableStateAvailable,
			IPAddress:      "192.168.1.10",
		}

		svc.flushEndpointItems(ctx, testEndpointRound(buf, true))

		if mr.Exists("asterisk:exten:1002:device_state") || mr.Exists("asterisk:exten:1002:reachability") {
			t.Error("삭제된 단말 1002의 Redis 키가 남아 있습니다")
		}

		svc.tracker.mu.Lock()
		_, v1002 := svc.tracker.views["1002"]
		_, v1003 := svc.tracker.views["1003"]
		_, c1002 := svc.tracker.chanIndex["del-1002"]
		_, c1003 := svc.tracker.chanIndex["del-1003"]
		svc.tracker.mu.Unlock()

		if v1002 || v1003 || c1002 || c1003 {
			t.Errorf("삭제된 단말의 메모리가 정리되지 않았습니다 (v1002=%v, v1003=%v, c1002=%v, c1003=%v)",
				v1002, v1003, c1002, c1003)
		}
	})
}

func TestStaleChannelGC(t *testing.T) {
	svc, _ := newTestSyncServiceWithMiniRedis(t)
	svc.tracker.updateKnownEndpoints(map[string]struct{}{"1001": {}}, true)
	ctx := context.Background()

	baseTime := time.Date(2026, 12, 3, 18, 0, 0, 0, time.Local)
	now := baseTime
	svc.nowFunc = func() time.Time { return now }

	// T0: ghost 채널 생성 (Hangup 유실 가정)
	svc.handlerNewStateChange(ctx, ami.Message{
		"Channel":          "PJSIP/1001-00000070",
		"Uniqueid":         "ghost-1",
		"ChannelState":     "6",
		"ConnectedLineNum": "1111",
	})

	// T0+3s: 새 채널 생성 + 이전 통화의 지연된 NOT_INUSE 도착
	now = baseTime.Add(3 * time.Second)
	svc.handlerNewStateChange(ctx, ami.Message{
		"Channel":          "PJSIP/1001-00000071",
		"Uniqueid":         "fresh-1",
		"ChannelState":     "5",
		"ConnectedLineNum": "2222",
	})
	svc.handlerDeviceStateChange(ctx, ami.Message{
		"Device": "PJSIP/1001",
		"State":  "NOT_INUSE",
	})

	svc.tracker.mu.Lock()
	view := svc.tracker.views["1001"]
	_, ghostExists := view.chans["ghost-1"]
	_, freshExists := view.chans["fresh-1"]
	svc.tracker.mu.Unlock()

	if ghostExists {
		t.Error("2초 이상 오래된 ghost 채널은 정리되어야 합니다")
	}

	if !freshExists {
		t.Error("방금 생성된 fresh 채널은 보존되어야 합니다")
	}
}

func TestConcurrentFlushAndEventHandlers(t *testing.T) {
	svc, _ := newTestSyncServiceWithMiniRedis(t)
	ctx := context.Background()

	var wg sync.WaitGroup
	wg.Add(2)

	go func() {
		defer wg.Done()
		for i := 0; i < 30; i++ {
			svc.handlerNewStateChange(ctx, ami.Message{
				"Channel":          "PJSIP/1001-00000080",
				"Uniqueid":         "race-uid",
				"ChannelState":     "6",
				"ConnectedLineNum": "2001",
			})
			svc.handlerDeviceStateChange(ctx, ami.Message{
				"Device": "PJSIP/1001",
				"State":  "INUSE",
			})
			svc.handlerHangup(ctx, ami.Message{
				"Channel":  "PJSIP/1001-00000080",
				"Uniqueid": "race-uid",
			})
			svc.handlerDeviceStateChange(ctx, ami.Message{
				"Device": "PJSIP/1001",
				"State":  "NOT_INUSE",
			})
		}
	}()

	go func() {
		defer wg.Done()
		for i := 0; i < 30; i++ {
			buf := map[string]EndpointData{}
			buf["1001"] = EndpointData{
				DeviceState:    DeviceStateIdle,
				ReachableState: ReachableStateAvailable,
				IPAddress:      "192.168.1.10",
			}
			svc.flushEndpointItems(ctx, testEndpointRound(buf, true))
		}
	}()

	wg.Wait()
}

func TestExtractIPFromHostPort(t *testing.T) {
	tests := []struct {
		name  string
		input string
		want  string
	}{
		{name: "IP와 포트", input: "192.168.1.10:5060", want: "192.168.1.10"},
		{name: "IP만 존재", input: "192.168.1.10", want: "192.168.1.10"},
		{name: "앞뒤 공백 포함", input: "  10.0.0.1:5161 ", want: "10.0.0.1"},
		{name: "알 수 없는 문자열 무시", input: "<unknown>", want: ""},
		{name: "유효하지 않은 호스트 무시", input: "not-an-ip:5060", want: ""},
		{name: "빈 문자열", input: "", want: ""},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := extractIPFromHostPort(tt.input); got != tt.want {
				t.Errorf("extractIPFromHostPort(%q) = %q, want %q", tt.input, got, tt.want)
			}
		})
	}
}

func TestHandlerContactStateChange_TriggersSyncEvenWithPrevUA(t *testing.T) {
	for _, status := range []string{"Reachable", "Updated", "Created", "NonQualified"} {
		t.Run("기존_UA_존재_"+status+"_수신_시_ContactSync_예약", func(t *testing.T) {
			svc, mr := newTestSyncServiceWithMiniRedis(t)
			ctx := context.Background()

			reachKey := "asterisk:exten:1001:reachability"
			mr.HSet(reachKey, "state", string(ReachableStateAvailable), "ip_address", "192.168.1.50", "user_agent", "Yealink SIP-T46S")

			svc.handlerContactStateChange(ctx, ami.Message{
				"EndpointName":  "1001",
				"ContactStatus": status,
				"URI":           "sip:1001@192.168.1.50:5060",
			})

			svc.contacts.reqMu.Lock()
			timerSet := svc.contacts.syncTimer != nil
			_, queued := svc.contacts.pendingEndpoints["1001"]
			svc.contacts.reqMu.Unlock()

			if !timerSet {
				t.Errorf("status=%s: contacts.syncTimer가 설정되어야 합니다", status)
			}

			if !queued {
				t.Errorf("status=%s: contacts.pendingEndpoints에 1001이 등록되어야 합니다", status)
			}
		})
	}

	for _, status := range []string{"Unreachable", "Removed"} {
		t.Run("비가용_"+status+"_수신_시_ContactSync_미예약", func(t *testing.T) {
			svc, mr := newTestSyncServiceWithMiniRedis(t)
			ctx := context.Background()

			reachKey := "asterisk:exten:1001:reachability"
			mr.HSet(reachKey, "state", string(ReachableStateAvailable), "ip_address", "192.168.1.50", "user_agent", "Yealink SIP-T46S")

			svc.handlerContactStateChange(ctx, ami.Message{
				"EndpointName":  "1001",
				"ContactStatus": status,
				"URI":           "sip:1001@192.168.1.50:5060",
			})

			svc.contacts.reqMu.Lock()
			timerSet := svc.contacts.syncTimer != nil
			pendingLen := len(svc.contacts.pendingEndpoints)
			svc.contacts.reqMu.Unlock()

			if timerSet || pendingLen != 0 {
				t.Errorf("status=%s: 비가용 상태에서는 ContactSync가 예약되지 않아야 합니다 (timer=%v, pending=%d)", status, timerSet, pendingLen)
			}
		})
	}
}

func TestHandlerContactStatusDetail(t *testing.T) {
	t.Run("단말 교체 시 UserAgent 변경되면 Redis 갱신 및 ReachableState 발행", func(t *testing.T) {
		svc, mr := newTestSyncServiceWithMiniRedis(t)
		reachSub := subscribeTestChannel(t, svc, "asterisk:reachable_state")
		ctx := context.Background()

		reachKey := "asterisk:exten:1001:reachability"
		mr.HSet(reachKey,
			"state", string(ReachableStateAvailable),
			"ip_address", "192.168.1.50",
			"user_agent", "Yealink SIP-T46S")

		svc.handlerContactStatusDetail(ctx, ami.Message{
			"EndpointName": "1001",
			"UserAgent":    "MicroSIP/3.21.3",
			"URI":          "sip:1001@192.168.1.60:5060",
			"Status":       "Reachable",
		})

		if got := mr.HGet(reachKey, "user_agent"); got != "MicroSIP/3.21.3" {
			t.Errorf("user_agent = %q, want %q", got, "MicroSIP/3.21.3")
		}

		if got := mr.HGet(reachKey, "ip_address"); got != "192.168.1.60" {
			t.Errorf("ip_address = %q, want %q", got, "192.168.1.60")
		}

		msg, ok := receiveMessageWithTimeout(reachSub, 500*time.Millisecond)
		if !ok {
			t.Fatal("UserAgent 변경 시 ReachableState 이벤트가 발행되어야 합니다")
		}

		var ev ReachableStateChangeEvent
		if err := json.Unmarshal([]byte(msg.Payload), &ev); err != nil {
			t.Fatalf("ReachableState 이벤트 역직렬화 실패: %v", err)
		}

		if ev.Exten != "1001" || ev.State != string(ReachableStateAvailable) || ev.IPAddress != "192.168.1.60" || ev.UserAgent != "MicroSIP/3.21.3" {
			t.Errorf("발행된 이벤트 불일치: %+v", ev)
		}
	})

	t.Run("UserAgent와 IP가 동일하면 중복 발행하지 않음", func(t *testing.T) {
		svc, mr := newTestSyncServiceWithMiniRedis(t)
		reachSub := subscribeTestChannel(t, svc, "asterisk:reachable_state")
		ctx := context.Background()

		reachKey := "asterisk:exten:1001:reachability"
		mr.HSet(reachKey,
			"state", string(ReachableStateAvailable),
			"ip_address", "192.168.1.50",
			"user_agent", "Yealink SIP-T46S")

		svc.handlerContactStatusDetail(ctx, ami.Message{
			"EndpointName": "1001",
			"UserAgent":    "Yealink SIP-T46S",
			"URI":          "sip:1001@192.168.1.50:5060",
			"Status":       "Reachable",
		})

		if msg, ok := receiveMessageWithTimeout(reachSub, 100*time.Millisecond); ok {
			t.Errorf("변경 사항이 없는데 이벤트가 발행되었습니다: %s", msg.Payload)
		}
	})

	t.Run("URI 없이 ViaAddress(IP:Port)만 있는 경우 포트 분리 후 IP 반영", func(t *testing.T) {
		svc, mr := newTestSyncServiceWithMiniRedis(t)
		reachSub := subscribeTestChannel(t, svc, "asterisk:reachable_state")
		ctx := context.Background()

		reachKey := "asterisk:exten:1002:reachability"
		mr.HSet(reachKey,
			"state", string(ReachableStateAvailable),
			"ip_address", "192.168.1.50",
			"user_agent", "OldPhone/1.0")

		svc.handlerContactStatusDetail(ctx, ami.Message{
			"EndpointName": "1002",
			"UserAgent":    "NewPhone/2.0",
			"ViaAddress":   "192.168.1.77:5161",
			"Status":       "Reachable",
		})

		if got := mr.HGet(reachKey, "ip_address"); got != "192.168.1.77" {
			t.Errorf("ip_address = %q, want %q", got, "192.168.1.77")
		}

		if got := mr.HGet(reachKey, "user_agent"); got != "NewPhone/2.0" {
			t.Errorf("user_agent = %q, want %q", got, "NewPhone/2.0")
		}

		if _, ok := receiveMessageWithTimeout(reachSub, 500*time.Millisecond); !ok {
			t.Fatal("ReachableState 이벤트가 발행되어야 합니다")
		}
	})

	t.Run("Status가 Unreachable인 ContactStatusDetail은 무시", func(t *testing.T) {
		svc, mr := newTestSyncServiceWithMiniRedis(t)
		reachSub := subscribeTestChannel(t, svc, "asterisk:reachable_state")
		ctx := context.Background()

		reachKey := "asterisk:exten:1003:reachability"
		mr.HSet(reachKey,
			"state", string(ReachableStateAvailable),
			"ip_address", "192.168.1.50",
			"user_agent", "ActivePhone/1.0")

		svc.handlerContactStatusDetail(ctx, ami.Message{
			"EndpointName": "1003",
			"UserAgent":    "StalePhone/0.9",
			"URI":          "sip:1003@192.168.1.99:5060",
			"Status":       "Unreachable",
		})

		if got := mr.HGet(reachKey, "user_agent"); got != "ActivePhone/1.0" {
			t.Errorf("user_agent가 변경되면 안 됩니다: got %q", got)
		}

		if msg, ok := receiveMessageWithTimeout(reachSub, 100*time.Millisecond); ok {
			t.Errorf("Unreachable ContactStatusDetail로 이벤트가 발행되면 안 됩니다: %s", msg.Payload)
		}
	})

	t.Run("Redis 키가 미존재하면 생성하지 않고 미발행", func(t *testing.T) {
		svc, mr := newTestSyncServiceWithMiniRedis(t)
		reachSub := subscribeTestChannel(t, svc, "asterisk:reachable_state")
		ctx := context.Background()

		svc.handlerContactStatusDetail(ctx, ami.Message{
			"EndpointName": "1099",
			"UserAgent":    "NewPhone/1.0",
			"URI":          "sip:1099@192.168.1.99:5060",
			"Status":       "Reachable",
		})

		if mr.Exists("asterisk:exten:1099:reachability") {
			t.Error("기존 reachability 키가 없을 때 새 키를 생성하면 안 됩니다")
		}

		if msg, ok := receiveMessageWithTimeout(reachSub, 100*time.Millisecond); ok {
			t.Errorf("키 미존재 시 이벤트가 발행되면 안 됩니다: %s", msg.Payload)
		}
	})

	t.Run("IP 정보가 비어 있으면 기존 IP 보존 후 새 UA만 갱신 및 발행", func(t *testing.T) {
		svc, mr := newTestSyncServiceWithMiniRedis(t)
		reachSub := subscribeTestChannel(t, svc, "asterisk:reachable_state")
		ctx := context.Background()

		reachKey := "asterisk:exten:1004:reachability"
		mr.HSet(reachKey,
			"state", string(ReachableStateAvailable),
			"ip_address", "192.168.1.44",
			"user_agent", "OldUA/1.0")

		svc.handlerContactStatusDetail(ctx, ami.Message{
			"EndpointName": "1004",
			"UserAgent":    "NewUA/2.0",
			"Status":       "Reachable",
		})

		if got := mr.HGet(reachKey, "ip_address"); got != "192.168.1.44" {
			t.Errorf("기존 ip_address가 보존되어야 합니다: got %q", got)
		}

		if got := mr.HGet(reachKey, "user_agent"); got != "NewUA/2.0" {
			t.Errorf("user_agent = %q, want %q", got, "NewUA/2.0")
		}

		msg, ok := receiveMessageWithTimeout(reachSub, 500*time.Millisecond)
		if !ok {
			t.Fatal("ReachableState 이벤트가 발행되어야 합니다")
		}

		var ev ReachableStateChangeEvent
		if err := json.Unmarshal([]byte(msg.Payload), &ev); err != nil {
			t.Fatalf("역직렬화 실패: %v", err)
		}

		if ev.IPAddress != "192.168.1.44" || ev.UserAgent != "NewUA/2.0" {
			t.Errorf("발행된 이벤트 불일치: %+v", ev)
		}
	})

	t.Run("UA 동일하고 IP만 변경된 경우 갱신 및 발행", func(t *testing.T) {
		svc, mr := newTestSyncServiceWithMiniRedis(t)
		reachSub := subscribeTestChannel(t, svc, "asterisk:reachable_state")
		ctx := context.Background()

		reachKey := "asterisk:exten:1005:reachability"
		mr.HSet(reachKey,
			"state", string(ReachableStateAvailable),
			"ip_address", "192.168.1.50",
			"user_agent", "SameUA/1.0")

		svc.handlerContactStatusDetail(ctx, ami.Message{
			"EndpointName": "1005",
			"UserAgent":    "SameUA/1.0",
			"URI":          "sip:1005@192.168.1.55:5060",
			"Status":       "Reachable",
		})

		if got := mr.HGet(reachKey, "ip_address"); got != "192.168.1.55" {
			t.Errorf("ip_address = %q, want %q", got, "192.168.1.55")
		}

		if _, ok := receiveMessageWithTimeout(reachSub, 500*time.Millisecond); !ok {
			t.Fatal("IP 변경 시 ReachableState 이벤트가 발행되어야 합니다")
		}
	})
}

func TestFlushContactBuffer_PublishesOnlyChangedAndCountsEmptyUA(t *testing.T) {
	svc, mr := newTestSyncServiceWithMiniRedis(t)
	reachSub := subscribeTestChannel(t, svc, "asterisk:reachable_state")
	ctx := context.Background()
	beginTestContactRound(t, svc, "C1")

	mr.HSet("asterisk:exten:1001:reachability",
		"state", string(ReachableStateAvailable),
		"ip_address", "192.168.1.10",
		"user_agent", "SameUA/1.0")
	mr.HSet("asterisk:exten:1002:reachability",
		"state", string(ReachableStateAvailable),
		"ip_address", "192.168.1.20",
		"user_agent", "OldUA/1.0")

	svc.handlerContactList(ctx, ami.Message{
		"ActionID":  "C1",
		"Endpoint":  "1001",
		"UserAgent": "SameUA/1.0",
		"ViaAddr":   "192.168.1.10",
	})
	svc.handlerContactList(ctx, ami.Message{
		"ActionID":  "C1",
		"Endpoint":  "1002",
		"UserAgent": "NewUA/2.0",
		"ViaAddr":   "192.168.1.21",
	})
	// UA가 비어 있는 Contact도 수신 카운트에 포함되어 ContactListComplete 시 즉시 flush되어야 합니다.
	svc.handlerContactList(ctx, ami.Message{
		"ActionID":  "C1",
		"Endpoint":  "1003",
		"UserAgent": "",
		"ViaAddr":   "192.168.1.30",
	})
	svc.handlerContactListComplete(ctx, ami.Message{
		"ActionID":  "C1",
		"ListItems": "3",
	})

	if got := mr.HGet("asterisk:exten:1002:reachability", "user_agent"); got != "NewUA/2.0" {
		t.Errorf("1002 user_agent = %q, want %q", got, "NewUA/2.0")
	}

	if got := mr.HGet("asterisk:exten:1002:reachability", "ip_address"); got != "192.168.1.21" {
		t.Errorf("1002 ip_address = %q, want %q", got, "192.168.1.21")
	}

	msg, ok := receiveMessageWithTimeout(reachSub, 500*time.Millisecond)
	if !ok {
		t.Fatal("변경된 단말(1002)에 대한 ReachableState 이벤트가 발행되어야 합니다")
	}

	var ev ReachableStateChangeEvent
	if err := json.Unmarshal([]byte(msg.Payload), &ev); err != nil {
		t.Fatalf("ReachableState 이벤트 역직렬화 실패: %v", err)
	}

	if ev.Exten != "1002" || ev.UserAgent != "NewUA/2.0" || ev.IPAddress != "192.168.1.21" {
		t.Errorf("발행된 이벤트 불일치: %+v", ev)
	}

	if extra, ok := receiveMessageWithTimeout(reachSub, 100*time.Millisecond); ok {
		t.Errorf("변경되지 않은 단말(1001)에 대해 중복 이벤트가 발행되었습니다: %s", extra.Payload)
	}
}

func TestHandlerContactList_StatusFilterAndIPPriorityAndOrder(t *testing.T) {
	t.Run("Unreachable Contact는 정상 Contact를 덮어쓰지 않고 Uri IP를 우선 사용", func(t *testing.T) {
		svc, mr := newTestSyncServiceWithMiniRedis(t)
		ctx := context.Background()
		beginTestContactRound(t, svc, "C1")

		mr.HSet("asterisk:exten:1001:reachability",
			"state", string(ReachableStateAvailable),
			"ip_address", "10.0.0.1",
			"user_agent", "OldUA/1.0")

		// 1. 가용 Contact 수신 (Uri IP와 ViaAddr IP가 다른 NAT 환경)
		svc.handlerContactList(ctx, ami.Message{
			"ActionID":  "C1",
			"Endpoint":  "1001",
			"UserAgent": "ActivePhone/2.0",
			"Uri":       "sip:1001@192.168.10.20:5060",
			"ViaAddr":   "172.16.0.99",
			"Status":    "Reachable",
		})
		// 2. 뒤이어 도착한 Unreachable 구 Contact는 무시되어야 함
		svc.handlerContactList(ctx, ami.Message{
			"ActionID":  "C1",
			"Endpoint":  "1001",
			"UserAgent": "StalePhone/1.0",
			"Uri":       "sip:1001@192.168.10.99:5060",
			"Status":    "Unreachable",
		})
		svc.handlerContactListComplete(ctx, ami.Message{
			"ActionID":  "C1",
			"ListItems": "2",
		})

		if got := mr.HGet("asterisk:exten:1001:reachability", "user_agent"); got != "ActivePhone/2.0" {
			t.Errorf("user_agent = %q, want %q", got, "ActivePhone/2.0")
		}

		if got := mr.HGet("asterisk:exten:1001:reachability", "ip_address"); got != "192.168.10.20" {
			t.Errorf("Uri IP 우선 적용 필요: got %q, want %q", got, "192.168.10.20")
		}
	})

	t.Run("ContactListComplete가 마지막 ContactList보다 먼저 도착해도 정상 flush", func(t *testing.T) {
		svc, mr := newTestSyncServiceWithMiniRedis(t)
		ctx := context.Background()
		beginTestContactRound(t, svc, "C1")

		mr.HSet("asterisk:exten:1002:reachability",
			"state", string(ReachableStateAvailable),
			"ip_address", "192.168.1.10",
			"user_agent", "OldUA/1.0")

		svc.handlerContactListComplete(ctx, ami.Message{
			"ActionID":  "C1",
			"ListItems": "1",
		})
		svc.handlerContactList(ctx, ami.Message{
			"ActionID":  "C1",
			"Endpoint":  "1002",
			"UserAgent": "LateUA/2.0",
			"Uri":       "sip:1002@192.168.1.10:5060",
			"Status":    "Reachable",
		})

		if got := mr.HGet("asterisk:exten:1002:reachability", "user_agent"); got != "LateUA/2.0" {
			t.Errorf("user_agent = %q, want %q", got, "LateUA/2.0")
		}
	})

	t.Run("ListItems가 0이면 즉시 완료 처리되어 회차가 종료됨", func(t *testing.T) {
		svc, _ := newTestSyncServiceWithMiniRedis(t)
		ctx := context.Background()
		beginTestContactRound(t, svc, "C1")

		svc.handlerContactListComplete(ctx, ami.Message{
			"ActionID":  "C1",
			"ListItems": "0",
		})

		if svc.contactsRequested() {
			t.Error("ListItems=0 처리 후 Contact 회차가 종료되어야 합니다")
		}
	})
}

func TestFlushPendingContactSync_CoalesceAndCancel(t *testing.T) {
	svc, _ := newTestSyncServiceWithMiniRedis(t)
	ctx, cancel := context.WithCancel(context.Background())

	svc.triggerDebouncedContactSync(ctx, "1001")
	svc.triggerDebouncedContactSync(ctx, "1001")
	svc.triggerDebouncedContactSync(ctx, "1002")

	svc.contacts.reqMu.Lock()
	pendingCount := len(svc.contacts.pendingEndpoints)
	svc.contacts.reqMu.Unlock()

	if pendingCount != 2 {
		t.Fatalf("중복 제거된 contacts.pendingEndpoints 수 = %d, want 2", pendingCount)
	}

	cancel()
	svc.contacts.drainPending() // 동기화 루프가 대기 내선을 꺼낼 때와 같이 비웁니다.

	svc.contacts.reqMu.Lock()
	afterPending := len(svc.contacts.pendingEndpoints)
	afterTimer := svc.contacts.syncTimer
	svc.contacts.reqMu.Unlock()

	if afterPending != 0 || afterTimer != nil {
		t.Errorf("drainPending 후 대기 큐와 타이머가 초기화되어야 합니다 (pending=%d, timer=%v)", afterPending, afterTimer)
	}
}

func TestContactSyncer_LateEventsOfFinishedRoundAreDiscarded(t *testing.T) {
	// #28: 끝난 회차의 늦은 이벤트가 새 회차를 조기 종료하거나 오래된 UserAgent를 기록하면 안 됩니다.
	svc, mr := newTestSyncServiceWithMiniRedis(t)
	ctx := context.Background()

	mr.HSet("asterisk:exten:1001:reachability",
		"state", string(ReachableStateAvailable),
		"ip_address", "192.168.1.10",
		"user_agent", "CurrentUA/1.0")

	// 1회차를 빈 목록으로 정상 종료합니다.
	beginTestContactRound(t, svc, "C1")
	svc.handlerContactListComplete(ctx, ami.Message{"ActionID": "C1", "ListItems": "0"})

	if svc.contactsRequested() {
		t.Fatal("1회차 종료 후 requested가 해제되어야 합니다")
	}

	// 2회차 진행 중
	beginTestContactRound(t, svc, "C2")

	// 1회차의 늦은 이벤트
	svc.handlerContactList(ctx, ami.Message{
		"ActionID":  "C1",
		"Endpoint":  "1001",
		"UserAgent": "StaleUA/0.1",
		"ViaAddr":   "192.168.1.10",
	})
	svc.handlerContactListComplete(ctx, ami.Message{"ActionID": "C1", "ListItems": "1"})

	if !svc.contactsRequested() {
		t.Fatal("끝난 회차의 늦은 Complete가 진행 중인 2회차를 종료했습니다")
	}

	// 2회차 정상 종료
	svc.handlerContactListComplete(ctx, ami.Message{"ActionID": "C2", "ListItems": "0"})

	if svc.contactsRequested() {
		t.Error("2회차 종료 후 requested가 해제되어야 합니다")
	}

	if got := mr.HGet("asterisk:exten:1001:reachability", "user_agent"); got != "CurrentUA/1.0" {
		t.Errorf("user_agent = %q, want %q (늦은 이벤트의 값으로 덮어쓰면 안 됩니다)", got, "CurrentUA/1.0")
	}
}

func TestContactSyncer_EventsWithoutRoundAreDiscarded(t *testing.T) {
	svc, mr := newTestSyncServiceWithMiniRedis(t)
	ctx := context.Background()

	mr.HSet("asterisk:exten:1001:reachability",
		"state", string(ReachableStateAvailable),
		"ip_address", "192.168.1.10",
		"user_agent", "CurrentUA/1.0")

	svc.handlerContactList(ctx, ami.Message{
		"ActionID":  "X",
		"Endpoint":  "1001",
		"UserAgent": "StaleUA/0.1",
	})
	svc.handlerContactListComplete(ctx, ami.Message{"ActionID": "X", "ListItems": "1"})

	if got := mr.HGet("asterisk:exten:1001:reachability", "user_agent"); got != "CurrentUA/1.0" {
		t.Errorf("user_agent = %q, want %q", got, "CurrentUA/1.0")
	}
}

func TestContactSyncer_MultipleContactsPerEndpointCountEvents(t *testing.T) {
	// #5: 같은 endpoint의 Contact가 여러 개여도 수신 이벤트 수 기준으로 즉시 완료되고, 마지막 수신 항목이 저장됩니다.
	svc, mr := newTestSyncServiceWithMiniRedis(t)
	ctx := context.Background()
	beginTestContactRound(t, svc, "C1")

	mr.HSet("asterisk:exten:1001:reachability",
		"state", string(ReachableStateAvailable),
		"ip_address", "192.168.1.10",
		"user_agent", "OldUA/1.0")

	svc.handlerContactList(ctx, ami.Message{"ActionID": "C1", "Endpoint": "1001", "UserAgent": "First/1.0", "ViaAddr": "192.168.1.10"})
	svc.handlerContactList(ctx, ami.Message{"ActionID": "C1", "Endpoint": "1001", "UserAgent": "Second/2.0", "ViaAddr": "192.168.1.11"})
	svc.handlerContactListComplete(ctx, ami.Message{"ActionID": "C1", "ListItems": "2"})

	if svc.contactsRequested() {
		t.Error("ListItems(2)만큼 이벤트를 수신했으므로 타임아웃을 기다리지 않고 완료되어야 합니다")
	}

	if got := mr.HGet("asterisk:exten:1001:reachability", "user_agent"); got != "Second/2.0" {
		t.Errorf("user_agent = %q, want %q", got, "Second/2.0")
	}
}

// beginTestContactRound AMI 없이 Contact 조회 회차를 시작합니다. (동기화 루프의 AMI 전송을 대신)
func beginTestContactRound(t *testing.T, svc *SyncService, actionID string) {
	t.Helper()

	if err := svc.contacts.list.begin(func(onActionID func(string)) error {
		onActionID(actionID)
		return nil
	}); err != nil {
		t.Fatalf("Contact 회차 시작 실패: %v", err)
	}
}

func (s *SyncService) contactsRequested() bool {
	return s.contacts.list.inProgress()
}

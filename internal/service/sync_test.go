package service

import (
	"context"
	"encoding/json"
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
			name:     "SIP 채널 형식",
			channel:  "SIP/1001-00000001",
			expected: "1001",
		},
		{
			name:     "도메인이 포함된 PJSIP 채널",
			channel:  "PJSIP/2000@default-000000a1",
			expected: "2000",
		},
		{
			name:     "ID 접미사가 없는 채널",
			channel:  "PJSIP/4000",
			expected: "4000",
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

func TestContactTargetDeviceState(t *testing.T) {
	tests := []struct {
		name       string
		reachState ReachableState
		wantState  DeviceState
		wantOK     bool
	}{
		{
			name:       "Reachable은 Idle 복구 대상",
			reachState: ReachableStateAvailable,
			wantState:  DeviceStateIdle,
			wantOK:     true,
		},
		{
			name:       "Unreachable은 Unavailable 전환 대상",
			reachState: ReachableStateUnavailable,
			wantState:  DeviceStateUnavailable,
			wantOK:     true,
		},
		{
			name:       "Unknown은 DeviceState 미변경",
			reachState: ReachableStateUnknown,
			wantState:  "",
			wantOK:     false,
		},
		{
			name:       "알 수 없는 상태는 DeviceState 미변경",
			reachState: ReachableState("Other"),
			wantState:  "",
			wantOK:     false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			gotState, gotOK := contactTargetDeviceState(tt.reachState)
			if gotState != tt.wantState || gotOK != tt.wantOK {
				t.Errorf("contactTargetDeviceState(%q) = (%q, %v), want (%q, %v)",
					tt.reachState, gotState, gotOK, tt.wantState, tt.wantOK)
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
		svc.bufferMu.Lock()
		if svc.contactSyncTimer != nil {
			svc.contactSyncTimer.Stop()
			svc.contactSyncTimer = nil
		}
		svc.bufferMu.Unlock()
	})

	return svc, mr
}

func subscribeTestChannel(t *testing.T, svc *SyncService, channel string) *goredis.PubSub {
	t.Helper()

	ctx := context.Background()
	sub := svc.redis.Subscribe(ctx, channel)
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

func TestSyncDeviceStateOnContact_RecoverIdle(t *testing.T) {
	recoverCases := []struct {
		name      string
		initKey   bool
		initState string
	}{
		{name: "키 미존재(신규 단말)", initKey: false},
		{name: "빈 state 필드", initKey: true, initState: ""},
		{name: "Unavailable 상태 복구", initKey: true, initState: string(DeviceStateUnavailable)},
		{name: "Unknown 상태 복구", initKey: true, initState: string(DeviceStateUnknown)},
	}

	for _, tt := range recoverCases {
		t.Run(tt.name, func(t *testing.T) {
			svc, mr := newTestSyncServiceWithMiniRedis(t)
			sub := subscribeTestChannel(t, svc, "asterisk:device_state")
			devKey := "asterisk:exten:1001:device_state"

			if tt.initKey {
				mr.HSet(devKey,
					"state", tt.initState,
					"call_class", "Broadcast",
					"connected_line_num", "2001",
					"connected_line_name", "Broadcasting")
			}

			svc.syncDeviceStateOnContact(context.Background(), "1001", DeviceStateIdle)

			if got := mr.HGet(devKey, "state"); got != string(DeviceStateIdle) {
				t.Errorf("state = %q, want %q", got, DeviceStateIdle)
			}

			if got := mr.HGet(devKey, "call_class"); got != "Normal" {
				t.Errorf("call_class = %q, want %q", got, "Normal")
			}

			if got := mr.HGet(devKey, "connected_line_num"); got != "" {
				t.Errorf("connected_line_num = %q, want empty", got)
			}

			if got := mr.HGet(devKey, "connected_line_name"); got != "" {
				t.Errorf("connected_line_name = %q, want empty", got)
			}

			msg, ok := receiveMessageWithTimeout(sub, 500*time.Millisecond)
			if !ok {
				t.Fatal("DeviceState 이벤트가 발행되지 않았습니다")
			}

			var ev DeviceStateChangeEvent
			if err := json.Unmarshal([]byte(msg.Payload), &ev); err != nil {
				t.Fatalf("이벤트 역직렬화 실패: %v", err)
			}

			if ev.Exten != "1001" || ev.State != string(DeviceStateIdle) || ev.CallClass != "Normal" {
				t.Errorf("발행된 이벤트가 예상과 다릅니다: %+v", ev)
			}
		})
	}

	preserveStates := []DeviceState{
		DeviceStateUse,
		DeviceStateRinging,
		DeviceStateBusy,
		DeviceStateHold,
		DeviceStateRingUse,
		DeviceStateIdle,
	}

	for _, st := range preserveStates {
		t.Run("상태 보존_"+string(st), func(t *testing.T) {
			svc, mr := newTestSyncServiceWithMiniRedis(t)
			sub := subscribeTestChannel(t, svc, "asterisk:device_state")
			devKey := "asterisk:exten:1001:device_state"

			mr.HSet(devKey,
				"state", string(st),
				"call_class", "Broadcast",
				"connected_line_num", "2001",
				"connected_line_name", "Broadcasting")

			svc.syncDeviceStateOnContact(context.Background(), "1001", DeviceStateIdle)

			if got := mr.HGet(devKey, "state"); got != string(st) {
				t.Errorf("state = %q, want %q", got, st)
			}

			if got := mr.HGet(devKey, "call_class"); got != "Broadcast" {
				t.Errorf("call_class = %q, want %q", got, "Broadcast")
			}

			if got := mr.HGet(devKey, "connected_line_num"); got != "2001" {
				t.Errorf("connected_line_num = %q, want %q", got, "2001")
			}

			if got := mr.HGet(devKey, "connected_line_name"); got != "Broadcasting" {
				t.Errorf("connected_line_name = %q, want %q", got, "Broadcasting")
			}

			if msg, ok := receiveMessageWithTimeout(sub, 50*time.Millisecond); ok {
				t.Errorf("DeviceState 이벤트가 발행되지 않아야 합니다: %s", msg.Payload)
			}
		})
	}
}

func TestSyncDeviceStateOnContact_EnterUnavailable(t *testing.T) {
	transitionCases := []struct {
		name      string
		initKey   bool
		initState string
	}{
		{name: "키 미존재", initKey: false},
		{name: "Idle에서 전환", initKey: true, initState: string(DeviceStateIdle)},
		{name: "Use에서 전환", initKey: true, initState: string(DeviceStateUse)},
		{name: "Ringing에서 전환", initKey: true, initState: string(DeviceStateRinging)},
	}

	for _, tt := range transitionCases {
		t.Run(tt.name, func(t *testing.T) {
			svc, mr := newTestSyncServiceWithMiniRedis(t)
			sub := subscribeTestChannel(t, svc, "asterisk:device_state")
			devKey := "asterisk:exten:1002:device_state"

			if tt.initKey {
				mr.HSet(devKey,
					"state", tt.initState,
					"call_class", "Broadcast",
					"connected_line_num", "2002",
					"connected_line_name", "Broadcasting")
			}

			svc.syncDeviceStateOnContact(context.Background(), "1002", DeviceStateUnavailable)

			if got := mr.HGet(devKey, "state"); got != string(DeviceStateUnavailable) {
				t.Errorf("state = %q, want %q", got, DeviceStateUnavailable)
			}

			if got := mr.HGet(devKey, "call_class"); got != "Normal" {
				t.Errorf("call_class = %q, want %q", got, "Normal")
			}

			if got := mr.HGet(devKey, "connected_line_num"); got != "" {
				t.Errorf("connected_line_num = %q, want empty", got)
			}

			if got := mr.HGet(devKey, "connected_line_name"); got != "" {
				t.Errorf("connected_line_name = %q, want empty", got)
			}

			msg, ok := receiveMessageWithTimeout(sub, 500*time.Millisecond)
			if !ok {
				t.Fatal("DeviceState 이벤트가 발행되지 않았습니다")
			}

			var ev DeviceStateChangeEvent
			if err := json.Unmarshal([]byte(msg.Payload), &ev); err != nil {
				t.Fatalf("이벤트 역직렬화 실패: %v", err)
			}

			if ev.Exten != "1002" || ev.State != string(DeviceStateUnavailable) {
				t.Errorf("발행된 이벤트가 예상과 다릅니다: %+v", ev)
			}
		})
	}

	t.Run("이미 Unavailable이면 중복 이벤트 미발행", func(t *testing.T) {
		svc, mr := newTestSyncServiceWithMiniRedis(t)
		sub := subscribeTestChannel(t, svc, "asterisk:device_state")
		devKey := "asterisk:exten:1002:device_state"

		mr.HSet(devKey, "state", string(DeviceStateUnavailable))

		svc.syncDeviceStateOnContact(context.Background(), "1002", DeviceStateUnavailable)

		if got := mr.HGet(devKey, "state"); got != string(DeviceStateUnavailable) {
			t.Errorf("state = %q, want %q", got, DeviceStateUnavailable)
		}

		if msg, ok := receiveMessageWithTimeout(sub, 50*time.Millisecond); ok {
			t.Errorf("중복 DeviceState 이벤트가 발행되지 않아야 합니다: %s", msg.Payload)
		}
	})
}

func TestHandlerContactStateChange(t *testing.T) {
	t.Run("통화 중 Updated 수신 시 DeviceState 보존 및 Reachability만 갱신", func(t *testing.T) {
		svc, mr := newTestSyncServiceWithMiniRedis(t)
		devSub := subscribeTestChannel(t, svc, "asterisk:device_state")
		reachSub := subscribeTestChannel(t, svc, "asterisk:reachable_state")

		devKey := "asterisk:exten:1001:device_state"
		reachKey := "asterisk:exten:1001:reachability"
		mr.HSet(devKey,
			"state", string(DeviceStateUse),
			"call_class", "Broadcast",
			"connected_line_num", "3000",
			"connected_line_name", "Broadcasting")
		mr.HSet(reachKey, "user_agent", "Yealink SIP-T46S")

		svc.handlerContactStateChange(context.Background(), ami.Message{
			"EndpointName":  "1001",
			"ContactStatus": "Updated",
			"URI":           "sip:1001@192.168.1.50:5060",
		})

		if got := mr.HGet(reachKey, "state"); got != string(ReachableStateAvailable) {
			t.Errorf("reachability state = %q, want %q", got, ReachableStateAvailable)
		}

		if got := mr.HGet(reachKey, "ip_address"); got != "192.168.1.50" {
			t.Errorf("ip_address = %q, want %q", got, "192.168.1.50")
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

		if _, ok := receiveMessageWithTimeout(reachSub, 500*time.Millisecond); !ok {
			t.Error("ReachableState 이벤트가 발행되지 않았습니다")
		}

		if msg, ok := receiveMessageWithTimeout(devSub, 50*time.Millisecond); ok {
			t.Errorf("통화 중에는 DeviceState 이벤트가 발행되지 않아야 합니다: %s", msg.Payload)
		}
	})

	t.Run("Unknown 수신 시 Reachability만 갱신하고 DeviceState 미변경", func(t *testing.T) {
		svc, mr := newTestSyncServiceWithMiniRedis(t)
		devSub := subscribeTestChannel(t, svc, "asterisk:device_state")
		reachSub := subscribeTestChannel(t, svc, "asterisk:reachable_state")

		devKey := "asterisk:exten:1001:device_state"
		reachKey := "asterisk:exten:1001:reachability"
		mr.HSet(devKey, "state", string(DeviceStateUse))
		mr.HSet(reachKey, "user_agent", "MicroSIP")

		svc.handlerContactStateChange(context.Background(), ami.Message{
			"EndpointName":  "1001",
			"ContactStatus": "Unknown",
			"URI":           "sip:1001@192.168.1.51:5060",
		})

		if got := mr.HGet(reachKey, "state"); got != string(ReachableStateUnknown) {
			t.Errorf("reachability state = %q, want %q", got, ReachableStateUnknown)
		}

		if got := mr.HGet(devKey, "state"); got != string(DeviceStateUse) {
			t.Errorf("device state = %q, want %q", got, DeviceStateUse)
		}

		if _, ok := receiveMessageWithTimeout(reachSub, 500*time.Millisecond); !ok {
			t.Error("ReachableState 이벤트가 발행되지 않았습니다")
		}

		if msg, ok := receiveMessageWithTimeout(devSub, 50*time.Millisecond); ok {
			t.Errorf("Unknown 수신 시 DeviceState 이벤트가 발행되지 않아야 합니다: %s", msg.Payload)
		}
	})

	for _, status := range []string{"Created", "NonQualified"} {
		t.Run("신규 단말_"+status+"_수신 시 Idle 복구 및 ContactSync 트리거", func(t *testing.T) {
			svc, mr := newTestSyncServiceWithMiniRedis(t)
			devSub := subscribeTestChannel(t, svc, "asterisk:device_state")
			reachSub := subscribeTestChannel(t, svc, "asterisk:reachable_state")

			devKey := "asterisk:exten:1003:device_state"
			reachKey := "asterisk:exten:1003:reachability"
			mr.HSet(devKey, "state", string(DeviceStateUnavailable))

			svc.handlerContactStateChange(context.Background(), ami.Message{
				"EndpointName":  "1003",
				"ContactStatus": status,
				"URI":           "sip:1003@192.168.1.60:5060",
			})

			if got := mr.HGet(reachKey, "state"); got != string(ReachableStateAvailable) {
				t.Errorf("reachability state = %q, want %q", got, ReachableStateAvailable)
			}

			if got := mr.HGet(devKey, "state"); got != string(DeviceStateIdle) {
				t.Errorf("device state = %q, want %q", got, DeviceStateIdle)
			}

			if _, ok := receiveMessageWithTimeout(reachSub, 500*time.Millisecond); !ok {
				t.Error("ReachableState 이벤트가 발행되지 않았습니다")
			}

			if _, ok := receiveMessageWithTimeout(devSub, 500*time.Millisecond); !ok {
				t.Error("DeviceState 이벤트가 발행되지 않았습니다")
			}

			svc.bufferMu.Lock()
			timerSet := svc.contactSyncTimer != nil
			svc.bufferMu.Unlock()

			if !timerSet {
				t.Error("prevUA가 비어 있는 신규 Reachable 단말은 contactSyncTimer가 설정되어야 합니다")
			}
		})
	}
}

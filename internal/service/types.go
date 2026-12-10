package service

import (
	"fmt"
	"time"
)

// DeviceState 는 시스템 내부에서 관리하는 장치 상태 표준 타입입니다.
type DeviceState string

const (
	DeviceStateIdle        DeviceState = "Idle"
	DeviceStateUse         DeviceState = "Use"
	DeviceStateBusy        DeviceState = "Busy"
	DeviceStateRinging     DeviceState = "Ringing"
	DeviceStateRingUse     DeviceState = "RingUse"
	DeviceStateHold        DeviceState = "Hold"
	DeviceStateUnavailable DeviceState = "Unavailable"
	DeviceStateUnknown     DeviceState = "Unknown"
)

// ReachableState 는 시스템 내부에서 관리하는 네트워크(장치) 상태 표준 타입입니다.
type ReachableState string

const (
	ReachableStateAvailable   ReachableState = "Reachable"
	ReachableStateUnavailable ReachableState = "Unreachable"
	ReachableStateUnknown     ReachableState = "Unknown"
)

// Asterisk AMI ChannelState 정수값 (https://docs.asterisk.org/Asterisk_20_Documentation/API_Documentation/AMI_Events/Newstate/)
const (
	chanStateRing    = 4 // Ring
	chanStateRinging = 5 // Ringing
	chanStateUp      = 6 // Up
	chanStateBusy    = 7 // Busy
)

const (
	staleChannelGracePeriod   = 2 * time.Second
	contactSyncCoalesceDelay  = 1 * time.Second
	contactSyncBatchThreshold = 20
	endpointListTimeout       = 5 * time.Second  // 이벤트 간 최대 무수신(idle) 시간
	endpointListMaxDuration   = 30 * time.Second // 한 회차의 EndpointList 수집 상한
	syncRetryDelay            = 10 * time.Second // 전체 동기화·Contact 목록 조회 실패 시 재시도 간격 (성공할 때까지 반복)
	contactListTimeout        = 5 * time.Second  // 이벤트 간 최대 무수신(idle) 시간
	contactListMaxDuration    = 30 * time.Second // 한 회차의 ContactList 수집 상한
	amiActionTimeout          = 5 * time.Second
	redisBatchSize            = 500
)

const (
	redisKeyDeviceStateFmt     = "asterisk:exten:%s:device_state"
	redisKeyReachabilityFmt    = "asterisk:exten:%s:reachability"
	redisKeyExtenPattern       = "asterisk:exten:*"
	redisChannelDeviceState    = "asterisk:device_state"
	redisChannelReachableState = "asterisk:reachable_state"
)

// DeviceStateChangeEvent 는 Redis Pub/Sub을 통해 전송되는 단말 상태 변경 이벤트 데이터 구조입니다.
type DeviceStateChangeEvent struct {
	EventType         string `json:"event_type"`
	CallClass         string `json:"class"`
	Exten             string `json:"exten"`
	State             string `json:"state"`
	ConnectedLineNum  string `json:"connected_line_num"`
	ConnectedLineName string `json:"connected_line_name"`
	Timestamp         string `json:"timestamp"`
}

// ReachableStateChangeEvent 는 Redis Pub/Sub을 통해 전송되는 네트워크 도달성 변경 이벤트 데이터 구조입니다.
type ReachableStateChangeEvent struct {
	EventType string `json:"event_type"`
	Exten     string `json:"exten"`
	State     string `json:"state"`
	IPAddress string `json:"ip_address"`
	UserAgent string `json:"user_agent"`
	Timestamp string `json:"timestamp"`
}

// ContactItem 은 ContactList 이벤트 버퍼링을 위한 데이터 구조입니다.
type ContactItem struct {
	Endpoint  string
	UserAgent string
	IPAddress string
}

// EndpointData 는 Redis 업데이트 전 버퍼링을 위한 데이터 구조입니다.
type EndpointData struct {
	DeviceState    DeviceState
	ReachableState ReachableState
	IPAddress      string
	UserAgent      string
}

func deviceStateKey(exten string) string {
	return fmt.Sprintf(redisKeyDeviceStateFmt, exten)
}

func reachabilityKey(exten string) string {
	return fmt.Sprintf(redisKeyReachabilityFmt, exten)
}

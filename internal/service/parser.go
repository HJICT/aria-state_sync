package service

import (
	"errors"
	"fmt"
	"net"
	"regexp"
	"strings"

	ami "common_lib/asterisk"
)

var (
	sipIPv4Regex      = regexp.MustCompile(`sip:(?:[^@]+@)?((?:(?:25[0-5]|2[0-4][0-9]|[01]?[0-9][0-9]?)\.){3}(?:25[0-5]|2[0-4][0-9]|[01]?[0-9][0-9]?))`)
	pjsipChannelRegex = regexp.MustCompile(`^PJSIP/(.+)-[0-9a-fA-F]{8}$`)
)

// errAMIResponse AMI가 요청을 받았지만 실패 응답을 돌려준 경우입니다. (전송 오류·타임아웃과 구분)
var errAMIResponse = errors.New("AMI 응답 실패")

// checkActionResponse AMI 액션 응답이 Success가 아니면(예: 권한 부족, 잘못된 액션) 에러로 변환합니다.
// Action은 AMI가 Response: Error로 응답해도 err 없이 반환하므로 호출자가 직접 확인해야 합니다.
func checkActionResponse(resp ami.Message) error {
	if resp["Response"] == "Success" {
		return nil
	}

	return fmt.Errorf("%w: Response=%q, Message=%q", errAMIResponse, resp["Response"], resp["Message"])
}

func normalizeConnectedLine(val string) string {
	if val == "<unknown>" {
		return ""
	}

	return val
}

// parseDeviceState EndpointList 및 DeviceStateChange 문자열을 표준 DeviceState로 변환합니다.
func parseDeviceState(state string) DeviceState {
	switch state {
	case "Not in use", "NOT_INUSE":
		return DeviceStateIdle
	case "In use", "INUSE":
		return DeviceStateUse
	case "Busy", "BUSY":
		return DeviceStateBusy
	case "Ringing", "RINGING":
		return DeviceStateRinging
	case "Ring+Inuse", "RINGINUSE":
		return DeviceStateRingUse
	case "On Hold", "ONHOLD":
		return DeviceStateHold
	case "Unavailable", "UNAVAILABLE":
		return DeviceStateUnavailable
	case "Unknown", "UNKNOWN", "Invalid", "INVALID":
		return DeviceStateUnknown
	default:
		return DeviceStateUnknown
	}
}

// isInvalidDeviceState DeviceStateChange의 State가 INVALID(Asterisk가 모르는 장치)인지 반환합니다.
func isInvalidDeviceState(state string) bool {
	return state == "INVALID" || state == "Invalid"
}

// parseContactState ContactStatus 문자열을 표준 ReachableState 변환합니다.
func parseContactState(state string) ReachableState {
	switch state {
	case "Reachable", "Updated", "Created", "NonQualified":
		return ReachableStateAvailable
	case "Unreachable", "Removed":
		return ReachableStateUnavailable
	case "Unknown", "Unqualified":
		return ReachableStateUnknown
	default:
		return ReachableStateUnknown
	}
}

// extractSipIPv4는 `sip:` 뒤에 오는 IPv4 주소를 반환합니다.
func extractSipIPv4(s string) string {
	matches := sipIPv4Regex.FindStringSubmatch(s)
	if len(matches) <= 1 {
		return ""
	}

	return matches[1]
}

// extractIPFromHostPort는 "IP:Port" 또는 "IP" 문자열에서 유효한 IP 주소만 추출합니다.
func extractIPFromHostPort(addr string) string {
	addr = strings.TrimSpace(addr)
	if addr == "" {
		return ""
	}

	host := addr
	if h, _, err := net.SplitHostPort(addr); err == nil {
		host = h
	}

	if net.ParseIP(host) == nil {
		return ""
	}

	return host
}

// extractExtenFromChannel PJSIP 채널 문자열(예: PJSIP/3000-000000e6)에서 엔드포인트(내선) 이름을 추출합니다.
// Local/, SIP/, IAX2/ 및 <ZOMBIE> 채널은 빈 문자열을 반환하여 무시합니다.
func extractExtenFromChannel(channel string) string {
	matches := pjsipChannelRegex.FindStringSubmatch(channel)
	if len(matches) <= 1 {
		return ""
	}

	exten := matches[1]
	if strings.Contains(exten, "unknown") {
		return ""
	}

	return exten
}

// extractExtenFromDevice DeviceStateChange의 Device 문자열(예: PJSIP/3000)에서 엔드포인트 이름을 추출합니다.
func extractExtenFromDevice(device string) string {
	if !strings.HasPrefix(device, "PJSIP/") {
		return ""
	}

	exten := strings.TrimPrefix(device, "PJSIP/")
	if exten == "" || strings.Contains(exten, "unknown") {
		return ""
	}

	return exten
}

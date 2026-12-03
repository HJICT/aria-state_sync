# `state_sync` 프로세스
Asterisk의 내선의 상태를 조회/수신(이벤트)를 하여 Redis에 저장을 하고 Pub/Sub를 통해 Notification을 하는 프로세스.

## 코딩 스타일
[Go 코딩 스타일](./rules/go-coding-style.md 를 참조.
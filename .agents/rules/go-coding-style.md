## `Go 언어` 코딩 스타일
기본 코딩 스타일은 `Go 언어`의 공식 포멧터(`gofmt`) 규칙을 따른다.
단, 함수 본문은 "논리적인 단위"별로 빈 한줄로 구분을 한다.

### 빈줄을 넣는 위치
1. 닫는 중괄호 `}`로 끝나는 블록 (if / for / switch) 다음에 문장이 이어질 때.
2. 마지막 `return`문 앞.(본문에 다른 문장이 하나라도 있을 떄)
3. 역활이 바뀌는 지점. (검즘 -> 처리 -> 결과 반환 등)

### 빈줄을 넣지 않는 위치
1. 서로 밀접하게 연결된 문장은 붙여 쓴다. (예: 값을 `Move`로 꺼내는 문장과 `PopFront()`)
2. 연속되는 빈 줄 (최대 2 줄)

### 기타
- 빈 줄에는 공백 / 탭을 남기지 않는다.

```go
// 올바른 예
func NewService(cfg config.RawSocketConfig, sc client.SocketClient, logger *slog.Logger) *SocketService {
	if logger == nil {
		logger = slog.Default()
	}

	if sc == nil {
		sc = client.NewTCPSocketClient(logger)
	}

	return &SocketService{
		baseCfg: cfg,
		client:  sc,
		logger:  logger,
	}
}

// 잘못된 예(블록 구분 없이 붙여 씀)
func NewService(cfg config.RawSocketConfig, sc client.SocketClient, logger *slog.Logger) *SocketService {
	if logger == nil {
		logger = slog.Default()
	}
	if sc == nil {
		sc = client.NewTCPSocketClient(logger)
	}
	return &SocketService{
		baseCfg: cfg,
		client:  sc,
		logger:  logger,
	}
}
```
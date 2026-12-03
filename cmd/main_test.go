package main

import (
	"context"
	"errors"
	"math"
	"reflect"
	"testing"
	"time"
)

func TestConnectAMIWithRetry_ImmediateSuccess(t *testing.T) {
	attempts := 0
	err := connectAMIWithRetry(context.Background(), func() error {
		attempts++

		return nil
	}, 10, time.Millisecond, 10*time.Millisecond)
	if err != nil {
		t.Fatalf("예상치 못한 에러: %v", err)
	}

	if attempts != 1 {
		t.Fatalf("호출 횟수 불일치: got %d, want 1", attempts)
	}
}

func TestConnectAMIWithRetry_SucceedsAfterRetries(t *testing.T) {
	attempts := 0
	errTemp := errors.New("connection refused")

	err := connectAMIWithRetry(context.Background(), func() error {
		attempts++
		if attempts < 4 {
			return errTemp
		}

		return nil
	}, 10, time.Millisecond, 4*time.Millisecond)
	if err != nil {
		t.Fatalf("예상치 못한 에러: %v", err)
	}

	if attempts != 4 {
		t.Fatalf("호출 횟수 불일치: got %d, want 4", attempts)
	}
}

func TestConnectAMIWithRetry_ExhaustsMaxAttempts(t *testing.T) {
	attempts := 0
	errDial := errors.New("connection refused")

	err := connectAMIWithRetry(context.Background(), func() error {
		attempts++

		return errDial
	}, amiConnectMaxAttempts, time.Millisecond, 4*time.Millisecond)
	if err == nil {
		t.Fatal("에러가 반환되어야 합니다")
	}

	if !errors.Is(err, errDial) {
		t.Fatalf("원인 에러가 감싸져야 합니다: got %v, want %v", err, errDial)
	}

	if attempts != amiConnectMaxAttempts {
		t.Fatalf("호출 횟수 불일치: got %d, want %d", attempts, amiConnectMaxAttempts)
	}
}

func TestConnectAMIWithRetry_BackoffSequence(t *testing.T) {
	var waits []time.Duration
	errDial := errors.New("connection refused")

	err := connectAMIWithRetryWait(
		context.Background(),
		func() error {
			return errDial
		},
		func(_ context.Context, d time.Duration) error {
			waits = append(waits, d)

			return nil
		},
		amiConnectMaxAttempts,
		amiConnectInitialBackoff,
		amiConnectMaxBackoff,
	)
	if !errors.Is(err, errDial) {
		t.Fatalf("원인 에러가 감싸져야 합니다: got %v, want %v", err, errDial)
	}

	want := []time.Duration{
		1 * time.Second,
		2 * time.Second,
		4 * time.Second,
		8 * time.Second,
		16 * time.Second,
		30 * time.Second,
		30 * time.Second,
		30 * time.Second,
		30 * time.Second,
	}
	if !reflect.DeepEqual(waits, want) {
		t.Fatalf("백오프 시퀀스 불일치:\n got: %v\nwant: %v", waits, want)
	}
}

func TestConnectAMIWithRetry_NormalizesInvalidParams(t *testing.T) {
	t.Run("maxAttempts<=0은 1회 시도로 정규화", func(t *testing.T) {
		for _, maxAttempts := range []int{0, -3} {
			attempts := 0
			waitCalls := 0

			err := connectAMIWithRetryWait(
				context.Background(),
				func() error {
					attempts++

					return errors.New("fail")
				},
				func(_ context.Context, _ time.Duration) error {
					waitCalls++

					return nil
				},
				maxAttempts,
				time.Second,
				30*time.Second,
			)
			if err == nil {
				t.Fatalf("maxAttempts=%d: 에러가 반환되어야 합니다", maxAttempts)
			}

			if attempts != 1 {
				t.Fatalf("maxAttempts=%d: 호출 횟수 got %d, want 1", maxAttempts, attempts)
			}

			if waitCalls != 0 {
				t.Fatalf("maxAttempts=%d: 대기 호출이 없어야 합니다: got %d", maxAttempts, waitCalls)
			}
		}
	})

	t.Run("음수 initialBackoff와 역전된 maxBackoff 정규화", func(t *testing.T) {
		var waits []time.Duration

		_ = connectAMIWithRetryWait(
			context.Background(),
			func() error {
				return errors.New("fail")
			},
			func(_ context.Context, d time.Duration) error {
				waits = append(waits, d)

				return nil
			},
			3,
			-5*time.Second,
			10*time.Second,
		)
		wantZero := []time.Duration{0, 0}
		if !reflect.DeepEqual(waits, wantZero) {
			t.Fatalf("음수 initialBackoff 정규화 실패: got %v, want %v", waits, wantZero)
		}

		waits = nil
		_ = connectAMIWithRetryWait(
			context.Background(),
			func() error {
				return errors.New("fail")
			},
			func(_ context.Context, d time.Duration) error {
				waits = append(waits, d)

				return nil
			},
			3,
			10*time.Second,
			2*time.Second,
		)
		wantClamped := []time.Duration{10 * time.Second, 10 * time.Second}
		if !reflect.DeepEqual(waits, wantClamped) {
			t.Fatalf("역전된 maxBackoff 정규화 실패: got %v, want %v", waits, wantClamped)
		}
	})
}

func TestConnectAMIWithRetry_CancelsDuringBackoff(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	start := time.Now()
	attempts := 0
	err := connectAMIWithRetry(ctx, func() error {
		attempts++
		if attempts == 1 {
			go func() {
				time.Sleep(10 * time.Millisecond)
				cancel()
			}()
		}

		return errors.New("connection refused")
	}, 10, time.Second, 30*time.Second)
	elapsed := time.Since(start)

	if !errors.Is(err, context.Canceled) {
		t.Fatalf("context.Canceled가 반환되어야 합니다: got %v", err)
	}

	if attempts != 1 {
		t.Fatalf("취소 후 추가 시도가 없어야 합니다: got %d, want 1", attempts)
	}

	if elapsed >= 500*time.Millisecond {
		t.Fatalf("취소 후 백오프를 기다리지 않고 즉시 종료되어야 합니다: elapsed=%v", elapsed)
	}
}

func TestConnectAMIWithRetry_CancelsDuringConnect(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	attempts := 0
	waitCalls := 0
	err := connectAMIWithRetryWait(
		ctx,
		func() error {
			attempts++
			cancel()

			return errors.New("AMI 클라이언트가 종료되었습니다")
		},
		func(_ context.Context, _ time.Duration) error {
			waitCalls++

			return nil
		},
		10,
		time.Second,
		30*time.Second,
	)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("context.Canceled가 반환되어야 합니다: got %v", err)
	}

	if attempts != 1 {
		t.Fatalf("취소 후 추가 시도가 없어야 합니다: got %d, want 1", attempts)
	}

	if waitCalls != 0 {
		t.Fatalf("취소 후 대기가 발생하지 않아야 합니다: got %d", waitCalls)
	}
}

func TestConnectAMIWithRetry_AlreadyCanceled(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	attempts := 0
	err := connectAMIWithRetry(ctx, func() error {
		attempts++

		return nil
	}, 10, time.Millisecond, 10*time.Millisecond)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("context.Canceled가 반환되어야 합니다: got %v", err)
	}

	if attempts != 0 {
		t.Fatalf("이미 취소된 컨텍스트에서는 호출되지 않아야 합니다: got %d, want 0", attempts)
	}
}

func TestNextBackoff(t *testing.T) {
	maxDur := time.Duration(math.MaxInt64)
	tests := []struct {
		name    string
		current time.Duration
		max     time.Duration
		want    time.Duration
	}{
		{name: "2배 증가", current: 2 * time.Second, max: 30 * time.Second, want: 4 * time.Second},
		{name: "상한 캡핑", current: 16 * time.Second, max: 30 * time.Second, want: 30 * time.Second},
		{name: "상한 도달 유지", current: 30 * time.Second, max: 30 * time.Second, want: 30 * time.Second},
		{name: "오버플로우 방어", current: maxDur/2 + 1, max: maxDur, want: maxDur},
		{name: "음수 입력 정규화", current: -time.Second, max: 10 * time.Second, want: 0},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := nextBackoff(tc.current, tc.max)
			if got != tc.want {
				t.Fatalf("nextBackoff(%v, %v) = %v, want %v", tc.current, tc.max, got, tc.want)
			}
		})
	}
}

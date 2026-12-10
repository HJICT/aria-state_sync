package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/signal"
	"syscall"
	"time"

	ami "common_lib/asterisk"
	"common_lib/logger"
	"common_lib/redis"
	"statesync/internal/config"
	"statesync/internal/pidfile"
	"statesync/internal/service"
	"statesync/internal/version"

	"github.com/spf13/pflag"
	"go.uber.org/zap"
)

func main() {
	// os.Exit은 defer를 실행하지 않으므로, 모든 정리 작업은 run() 안의 defer에서 끝낸 뒤 종료 코드만 전달합니다.
	os.Exit(run())
}

// run 서비스를 초기화하고 종료 신호까지 실행합니다. 반환값은 프로세스 종료 코드입니다.
// 실패 시 Fatal 대신 에러를 로그로 남기고 1을 반환하여, PID 파일 삭제와 로거 flush 등 defer가 항상 실행되게 합니다.
func run() (exitCode int) {
	startedAt := time.Now()

	// Command line parsing
	showVersion := pflag.BoolP("version", "v", false, "Show version information and exit")
	appEnv := pflag.StringP("env", "e", "dev", "run environment (dev / prod)")
	configPath := pflag.StringP("config", "c", "config/", "Configuration file path (e.g., .env or configs/.env)")
	pflag.Parse()

	if *showVersion {
		fmt.Println(version.Info())
		return 0
	}

	// [설정 로드] YAML 설정 파일 읽기
	cfg, err := config.LoadConfig(*appEnv, *configPath)
	if err != nil {
		// 로거 초기화 전이므로 표준 에러 출력 사용
		fmt.Fprintf(os.Stderr, "설정 로드 실패: %v\n", err)
		return 1
	}

	// [로거 초기화]
	// 설정 로드 직후 최우선으로 로거를 초기화합니다.
	// 경로만 지정된 경우 기본 파일명(state_sync.log), 파일명까지 지정된 경우 지정된 파일명을 적용합니다.
	// 지정되지 않았거나 권한이 없는 경우 Working directory 하위 log에 저장합니다.
	logDir, logFile := config.ResolveLogPathAndFile(cfg.Log.Path)
	logCfg := &logger.LogConfig{
		Level:      cfg.Log.Level,
		Console:    cfg.Log.Console,
		Path:       logDir,
		Filename:   logFile,
		Rotation:   cfg.Log.Rotation,
		MaxSize:    cfg.Log.MaxSize,
		MaxBackups: cfg.Log.MaxBackups,
		MaxAge:     cfg.Log.MaxAge,
		Compress:   cfg.Log.Compress,
	}
	if err := logger.Init(*appEnv, logCfg); err != nil {
		fmt.Fprintf(os.Stderr, "로거 초기화 실패: %v\n", err)
		return 1
	}
	defer logger.Sync()

	// 시작 로그: 로고, 프로그램명, 버전 등 시작을 구분할 수 있는 정보를 남깁니다.
	v := version.Get()
	for _, line := range startupBanner {
		zap.S().Info(line)
	}

	zap.S().Infof("프로그램: state-sync, 버전: %s, 커밋: %s, 빌드: %s", v.Version, v.GitCommit, v.BuildDate)
	zap.S().Infof("실행 환경: env=%s, go=%s, platform=%s, PID=%d", *appEnv, v.GoVersion, v.Platform, os.Getpid())
	zap.S().Infof("설정 경로: %s, 로그 파일: %s/%s", *configPath, logDir, logFile)
	zap.S().Infof("=============================================================================")

	// 종료 로그. defer는 역순으로 실행되므로 다른 모든 정리 작업이 끝난 뒤(로거 flush 직전)에 실행됩니다.
	defer func() {
		zap.S().Infof("==================== state-sync 종료 (버전: %s, 종료 코드: %d, 가동 시간: %s) ====================",
			v.Version, exitCode, time.Since(startedAt).Round(time.Second))
	}()

	// [PID 파일 저장]
	// 설정 파일의 pid_file 위치를 참조하며, 미지정 또는 권한 부족 시 Working directory 하위 run 디렉토리에 저장합니다.
	pidPath, err := pidfile.WritePID(cfg.PidFile)
	if err != nil {
		zap.S().Errorf("PID 파일 생성 실패: %v", err)
		return 1
	}
	zap.S().Infof("PID 파일 생성: %s (PID: %d)", pidPath, os.Getpid())
	defer func() {
		if err := pidfile.RemovePID(pidPath); err != nil {
			zap.S().Warnf("PID 파일 삭제 실패: %v", err)
		} else {
			zap.S().Infof("PID 파일 삭제: %s", pidPath)
		}
	}()

	// [Redis 초기화]
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	redisClient, err := redis.NewClient(ctx, zap.S(), cfg.Redis.Host, cfg.Redis.Port, cfg.Redis.Pass)
	if err != nil {
		zap.S().Errorf("Redis 초기화 실패: %v", err)
		return 1
	}
	defer redisClient.Close()

	// [검증 및 로그 출력] 로드된 설정 확인
	zap.S().Infof("설정 로드 완료: Asterisk=%s:%d (user=%s), Redis=%s:%d, 동기화 주기=%s",
		cfg.Asterisk.Host, cfg.Asterisk.Port, cfg.Asterisk.User, cfg.Redis.Host, cfg.Redis.Port, cfg.Sync.GetInterval())

	// [Asterisk AMI 연결 설정]
	amiClient := ami.New(ctx, zap.S(), cfg.Asterisk.Host, cfg.Asterisk.Port, cfg.Asterisk.User, cfg.Asterisk.Pass)

	// [서비스 초기화 및 시작]
	// Asterisk와 Redis를 연결하여 상태를 동기화하는 비즈니스 로직 서비스를 초기화합니다.
	syncService := service.NewSyncService(amiClient, redisClient, cfg.Sync.GetInterval())
	syncService.Start(ctx)

	// 프로그램 종료 시 연결을 안전하게 닫습니다.
	defer amiClient.Close()

	// defer는 역순으로 실행되므로 AMI 연결을 닫기 전에 서비스(타이머, 진행 중인 작업)를 먼저 정지합니다.
	defer func() {
		syncService.Stop()
		syncService.Wait()
	}()

	zap.S().Info("Asterisk AMI에 연결합니다.")
	if err := connectAMIWithRetry(ctx, amiClient.Connect, amiConnectMaxAttempts, amiConnectInitialBackoff, amiConnectMaxBackoff); err != nil {
		if errors.Is(err, context.Canceled) {
			zap.S().Info("종료 신호를 수신하여 Asterisk AMI 연결 시도를 중단합니다.")
			return 0
		}

		zap.S().Errorf("Asterisk AMI 연결 오류: %v", err)
		return 1
	}

	zap.S().Info("초기화 완료. 서버가 실행 중입니다.")

	// SIGINT/SIGTERM 수신 시까지 대기 후 정상 종료(defer된 리소스 정리 수행)
	<-ctx.Done()
	zap.S().Info("종료 신호를 수신했습니다. 정상 종료를 시작합니다.")
	return 0
}

// startupBanner 시작 로그에 출력하는 프로그램 로고입니다.
var startupBanner = []string{
	"=============================================================================",
	"     ████ █████  ███  █████ █████             ████ █   █ █   █  ███",
	"    █       █   █   █   █   █                █      █ █  ██  █ █",
	"     ███    █   █████   █   ████     ████     ███    █   █ █ █ █",
	"        █   █   █   █   █   █                    █   █   █  ██ █",
	"    ████    █   █   █   █   █████            ████    █   █   █  ███",
}

const (
	amiConnectMaxAttempts    = 10
	amiConnectInitialBackoff = 1 * time.Second
	amiConnectMaxBackoff     = 30 * time.Second
)

// connectAMIWithRetry는 최초 AMI 연결을 유한 지수 백오프로 재시도합니다.
// ctx가 취소되면 대기를 즉시 중단하고 ctx.Err()를 반환합니다.
func connectAMIWithRetry(ctx context.Context, connect func() error, maxAttempts int, initialBackoff, maxBackoff time.Duration) error {
	return connectAMIWithRetryWait(ctx, connect, waitWithContext, maxAttempts, initialBackoff, maxBackoff)
}

func connectAMIWithRetryWait(
	ctx context.Context,
	connect func() error,
	wait func(context.Context, time.Duration) error,
	maxAttempts int,
	initialBackoff time.Duration,
	maxBackoff time.Duration,
) error {
	if maxAttempts < 1 {
		maxAttempts = 1
	}

	if initialBackoff < 0 {
		initialBackoff = 0
	}

	if maxBackoff < initialBackoff {
		maxBackoff = initialBackoff
	}

	backoff := initialBackoff
	var lastErr error

	for attempt := 1; attempt <= maxAttempts; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}

		lastErr = connect()
		if lastErr == nil {
			return nil
		}

		if err := ctx.Err(); err != nil {
			return err
		}

		if attempt == maxAttempts {
			break
		}

		zap.S().Warnf("Asterisk AMI 초기 연결 실패 (%d/%d), %s 후 재시도합니다: %v", attempt, maxAttempts, backoff, lastErr)

		if err := wait(ctx, backoff); err != nil {
			return err
		}

		backoff = nextBackoff(backoff, maxBackoff)
	}

	return fmt.Errorf("최대 연결 시도 횟수(%d회) 초과: %w", maxAttempts, lastErr)
}

func waitWithContext(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	select {
	case <-ctx.Done():
		timer.Stop()
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func nextBackoff(current, maxBackoff time.Duration) time.Duration {
	if current < 0 {
		current = 0
	}

	if maxBackoff < current {
		maxBackoff = current
	}

	if current >= maxBackoff {
		return maxBackoff
	}

	if current > maxBackoff/2 {
		return maxBackoff
	}

	return current * 2
}

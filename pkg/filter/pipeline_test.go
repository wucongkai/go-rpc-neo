package filter_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"go-rpc-neo/pkg/circuitbreaker"
	"go-rpc-neo/pkg/config"
	"go-rpc-neo/pkg/errs"
	"go-rpc-neo/pkg/filter"
	"go-rpc-neo/pkg/loadbalance"
	"go-rpc-neo/pkg/model"
	"go-rpc-neo/pkg/protocol"
	"go-rpc-neo/pkg/ratelimit"
	"go-rpc-neo/pkg/retry"
)

func TestConsumerPipelineReselectOnDrainingAndDoesNotTripBreaker(t *testing.T) {
	cfg := config.DefaultConfig()
	cfg.CircuitBreakerWindowSize = 2
	cfg.CircuitBreakerMinimumCalls = 2
	cfg.CircuitBreakerFailureRateThreshold = 50

	inst1 := &model.ServiceMetaInfo{
		ServiceName:               "svc",
		ServiceVersion:            "1.0",
		ServiceHost:               "127.0.0.1",
		ServicePort:               9001,
		SupportedSerializers:      []string{"msgpack"},
		SupportedProtocolVersions: []byte{1},
	}
	inst2 := &model.ServiceMetaInfo{
		ServiceName:               "svc",
		ServiceVersion:            "1.0",
		ServiceHost:               "127.0.0.1",
		ServicePort:               9002,
		SupportedSerializers:      []string{"msgpack"},
		SupportedProtocolVersions: []byte{1},
	}

	breakerMgr := circuitbreaker.NewManager()
	rateMgr := ratelimit.NewManager()

	fCtx := &filter.ConsumerContext{
		Ctx:                context.Background(),
		ServiceName:        "svc",
		MethodName:         "echo",
		ProtocolVersion:    protocol.ProtocolVersionV1,
		Config:             cfg,
		Candidates:         []*model.ServiceMetaInfo{inst1, inst2},
		LoadBalancer:       &loadbalance.RoundRobinLoadBalancer{},
		RetryStrategy:      &retry.NoRetryStrategy{},
		RateLimiterManager: rateMgr,
		BreakerManager:     breakerMgr,
	}

	res, err := filter.InvokeConsumer(fCtx, func(ctx *filter.ConsumerContext) (any, error) {
		if ctx.SelectedInstance.ServicePort == 9001 {
			return nil, &errs.ServerDrainingError{Message: "draining"}
		}
		return "ok-from-9002", nil
	})
	if err != nil {
		t.Fatalf("expected failover to inst2, got err=%v", err)
	}
	if res != "ok-from-9002" {
		t.Fatalf("unexpected res: %v", res)
	}
	if fCtx.ReselectCount != 1 {
		t.Fatalf("expected ReselectCount=1, got %d", fCtx.ReselectCount)
	}
	// draining 不计入熔断失败率
	b1, _ := breakerMgr.GetOrCreate(inst1.Address(), cfg)
	if b1.FailureRate() != 0 {
		t.Fatalf("draining should not count toward failure rate, got %v", b1.FailureRate())
	}
}

func TestRetryFilterOnlyRetriesIdempotentAndRespectsDeadline(t *testing.T) {
	cfg := config.DefaultConfig()
	cfg.CircuitBreakerEnabled = false
	cfg.ClientRateLimitEnabled = false

	inst := &model.ServiceMetaInfo{
		ServiceName:               "svc",
		ServiceVersion:            "1.0",
		ServiceHost:               "127.0.0.1",
		ServicePort:               9001,
		SupportedSerializers:      []string{"msgpack"},
		SupportedProtocolVersions: []byte{1},
	}

	// 1. 非幂等调用不重试
	var nonIdempAttempts atomic.Int32
	_, err := filter.InvokeConsumer(&filter.ConsumerContext{
		Ctx:             context.Background(),
		ServiceName:     "svc",
		MethodName:      "createOrder",
		ProtocolVersion: protocol.ProtocolVersionV1,
		Idempotent:      false,
		Config:          cfg,
		Candidates:      []*model.ServiceMetaInfo{inst},
		RetryStrategy:   &retry.FixedIntervalRetryStrategy{MaxAttempts: 3, Interval: 10 * time.Millisecond},
	}, func(_ *filter.ConsumerContext) (any, error) {
		nonIdempAttempts.Add(1)
		return nil, errors.New("transient io error")
	})
	if err == nil || nonIdempAttempts.Load() != 1 {
		t.Fatalf("non-idempotent call must execute only once, attempts=%d", nonIdempAttempts.Load())
	}

	// 2. 幂等调用成功重试
	var idempAttempts atomic.Int32
	res, err := filter.InvokeConsumer(&filter.ConsumerContext{
		Ctx:             context.Background(),
		ServiceName:     "svc",
		MethodName:      "getOrder",
		ProtocolVersion: protocol.ProtocolVersionV1,
		Idempotent:      true,
		Config:          cfg,
		Candidates:      []*model.ServiceMetaInfo{inst},
		RetryStrategy:   &retry.FixedIntervalRetryStrategy{MaxAttempts: 3, Interval: 10 * time.Millisecond},
	}, func(_ *filter.ConsumerContext) (any, error) {
		if idempAttempts.Add(1) < 3 {
			return nil, errors.New("transient io error")
		}
		return "recovered", nil
	})
	if err != nil || res != "recovered" || idempAttempts.Load() != 3 {
		t.Fatalf("expected 3 attempts and recovery, attempts=%d res=%v err=%v", idempAttempts.Load(), res, err)
	}
}

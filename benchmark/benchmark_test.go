package benchmark

import (
	"context"
	"fmt"
	"os"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"go-rpc-neo/examples/pb"
	"go-rpc-neo/pkg/circuitbreaker"
	"go-rpc-neo/pkg/config"
	"go-rpc-neo/pkg/model"
	"go-rpc-neo/pkg/protocol"
	v2 "go-rpc-neo/pkg/protocol/v2"
	"go-rpc-neo/pkg/proxy"
	"go-rpc-neo/pkg/ratelimit"
	"go-rpc-neo/pkg/registry"
	"go-rpc-neo/pkg/serializer"
	"go-rpc-neo/pkg/timer"
	"go-rpc-neo/pkg/transport"
)

func BenchmarkV2ProtobufEchoParallel(b *testing.B) {
	v2Reg := v2.NewServiceRegistry()
	_ = v2Reg.Register(
		"wheel.rpc.example.v2.UserService",
		"GetUser",
		func() proto.Message { return &pb.GetUserRequest{} },
		func(ctx context.Context, req proto.Message) (proto.Message, error) {
			r := req.(*pb.GetUserRequest)
			return &pb.GetUserResponse{Name: r.GetName()}, nil
		},
	)

	cfg := config.DefaultConfig()
	cfg.ServerRateLimitEnabled = false
	cfg.ClientRateLimitEnabled = false

	srv := transport.NewTCPServer(transport.WithV2Registry(v2Reg), transport.WithServerConfig(cfg))
	if err := srv.Start("127.0.0.1:0"); err != nil {
		b.Fatalf("start server failed: %v", err)
	}
	defer srv.Stop(2 * time.Second)

	client := transport.NewV2Client(cfg)
	defer client.Close()

	meta := &model.ServiceMetaInfo{
		ServiceName: "wheel.rpc.example.v2.UserService",
		ServiceHost: "127.0.0.1",
		ServicePort: srv.ActualPort(),
	}
	payload := strings.Repeat("a", 128)
	req := &pb.GetUserRequest{Name: payload}

	// 预热单连接
	warm := &pb.GetUserResponse{}
	if err := client.DoRequest(context.Background(), meta, "wheel.rpc.example.v2.UserService", "GetUser", req, warm, 0); err != nil {
		b.Fatalf("warmup failed: %v", err)
	}

	b.ResetTimer()
	b.RunParallel(func(p *testing.PB) {
		resp := &pb.GetUserResponse{}
		for p.Next() {
			if err := client.DoRequest(context.Background(), meta, "wheel.rpc.example.v2.UserService", "GetUser", req, resp, 0); err != nil {
				b.Error(err)
				return
			}
		}
	})
}

// TestLoopbackBenchmarkReport 单机 TCP 回环性能压测报告（设置 RPC_BENCH=1 运行）。
func TestLoopbackBenchmarkReport(t *testing.T) {
	if os.Getenv("RPC_BENCH") != "1" {
		t.Skip("set RPC_BENCH=1 to run full loopback benchmark report")
	}

	payload := strings.Repeat("x", 128)
	warmup := 1 * time.Second
	measure := 3 * time.Second

	v2Reg := v2.NewServiceRegistry()
	_ = v2Reg.Register(
		"wheel.rpc.example.v2.UserService",
		"GetUser",
		func() proto.Message { return &pb.GetUserRequest{} },
		func(ctx context.Context, req proto.Message) (proto.Message, error) {
			r := req.(*pb.GetUserRequest)
			return &pb.GetUserResponse{Name: r.GetName()}, nil
		},
	)
	v1Reg := transport.NewV1ServiceRegistry()
	_ = v1Reg.RegisterMethod("bench.EchoService", "Echo", func(_ context.Context, args []any) (any, error) {
		return args[0], nil
	})

	cfg := config.DefaultConfig()
	cfg.ServerRateLimitEnabled = false
	cfg.ClientRateLimitEnabled = false
	cfg.CircuitBreakerEnabled = false

	srv := transport.NewTCPServer(
		transport.WithV1Registry(v1Reg),
		transport.WithV2Registry(v2Reg),
		transport.WithServerConfig(cfg),
	)
	if err := srv.Start("127.0.0.1:0"); err != nil {
		t.Fatalf("start server failed: %v", err)
	}
	defer srv.Stop(3 * time.Second)

	fmt.Println("\n=== go-rpc-neo 单机 TCP 回环压测报告 (128 B Echo, 1 TCP 连接) ===")
	fmt.Printf("%-18s | %-6s | %-10s | %-9s | %-9s | %-6s\n", "协议/编码", "并发度", "QPS", "P50(ms)", "P99(ms)", "失败数")
	fmt.Println(strings.Repeat("-", 74))

	// V2 Protobuf 多并发度压测
	v2Meta := &model.ServiceMetaInfo{ServiceName: "wheel.rpc.example.v2.UserService", ServiceHost: "127.0.0.1", ServicePort: srv.ActualPort()}
	for _, conc := range []int{1, 16, 32, 64} {
		v2Client := transport.NewV2Client(cfg)
		req := &pb.GetUserRequest{Name: payload}
		qps, p50, p99, fails := runTimedBench(conc, warmup, measure, func() error {
			resp := &pb.GetUserResponse{}
			return v2Client.DoRequest(context.Background(), v2Meta, "wheel.rpc.example.v2.UserService", "GetUser", req, resp, 0)
		})
		v2Client.Close()
		fmt.Printf("%-18s | %-6d | %-10.0f | %-9.3f | %-9.3f | %-6d\n", "V2 Protobuf", conc, qps, p50, p99, fails)
		if fails > 0 {
			t.Fatalf("V2 Protobuf conc=%d had %d failures", conc, fails)
		}
	}

	// V1 4种编码（32并发）压测
	for _, codec := range []string{serializer.KeyMsgpack, serializer.KeyJSON, serializer.KeyCBOR, serializer.KeyGob} {
		cCfg := cfg.Clone()
		cCfg.Serializer = codec
		cCfg.SupportedSerializers = []string{codec}
		v1Client := transport.NewV1Client(cCfg)
		v1Meta := &model.ServiceMetaInfo{
			ServiceName: "bench.EchoService", ServiceVersion: "1.0",
			ServiceHost: "127.0.0.1", ServicePort: srv.ActualPort(),
		}
		_ = protocol.ApplyV1ProviderCapabilities(v1Meta, cfg)
		req := &model.RpcRequest{ServiceName: "bench.EchoService", MethodName: "Echo", Args: []any{payload}}
		qps, p50, p99, fails := runTimedBench(32, warmup, measure, func() error {
			_, err := v1Client.DoRequest(context.Background(), req, v1Meta)
			return err
		})
		v1Client.Close()
		fmt.Printf("%-18s | %-6d | %-10.0f | %-9.3f | %-9.3f | %-6d\n", "V1 "+codec, 32, qps, p50, p99, fails)
		if fails > 0 {
			t.Fatalf("V1 %s had %d failures", codec, fails)
		}
	}

	// 20 万时间轮任务取消演练
	wheel, _ := timer.NewHashedWheelTimer(50*time.Millisecond, 512)
	const wheelTasks = 200_000
	handles := make([]*timer.Timeout, wheelTasks)
	for i := 0; i < wheelTasks; i++ {
		h, _ := wheel.Schedule(10*time.Minute, func() {})
		handles[i] = h
	}
	cancelStart := time.Now()
	for i := 0; i < wheelTasks; i++ {
		handles[i].Cancel()
	}
	cancelElapsed := time.Since(cancelStart)
	residual := wheel.PendingTimeouts()
	wheel.Close()
	fmt.Printf("\n时间轮演练: %d 个长超时任务取消耗时 %.3f ms, 残留=%d\n",
		wheelTasks, float64(cancelElapsed.Microseconds())/1000.0, residual)

	// 10,000 次 draining 自动换址演练
	drainingSrv := transport.NewTCPServer(transport.WithV2Registry(v2Reg), transport.WithServerConfig(cfg))
	healthySrv := transport.NewTCPServer(transport.WithV2Registry(v2Reg), transport.WithServerConfig(cfg))
	_ = drainingSrv.Start("127.0.0.1:0")
	_ = healthySrv.Start("127.0.0.1:0")
	defer drainingSrv.Stop(2 * time.Second)
	defer healthySrv.Stop(2 * time.Second)

	memReg := registry.NewMemoryRegistry()
	_ = memReg.Init(config.RegistryConfig{Registry: registry.KeyLocal})
	m1 := &model.ServiceMetaInfo{ServiceName: "wheel.rpc.example.v2.UserService", ServiceVersion: "1.0", ServiceHost: "127.0.0.1", ServicePort: drainingSrv.ActualPort()}
	m2 := &model.ServiceMetaInfo{ServiceName: "wheel.rpc.example.v2.UserService", ServiceVersion: "1.0", ServiceHost: "127.0.0.1", ServicePort: healthySrv.ActualPort()}
	v2.ApplyProviderCapabilities(m1)
	v2.ApplyProviderCapabilities(m2)
	_ = memReg.Register(m1)
	_ = memReg.Register(m2)

	failoverClient := transport.NewV2Client(cfg)
	defer failoverClient.Close()
	p := &proxy.V2Proxy{
		Registry:       memReg,
		Client:         failoverClient,
		ConfigOverride: cfg,
		RateLimiterMgr: ratelimit.NewManager(),
		BreakerMgr:     circuitbreaker.NewManager(),
	}
	// 预热后令实例 1 进入 draining
	_ = p.InvokeDirect(context.Background(), "127.0.0.1", drainingSrv.ActualPort(), "wheel.rpc.example.v2.UserService", "GetUser", &pb.GetUserRequest{Name: "w"}, &pb.GetUserResponse{})
	drainingSrv.BeginDraining()

	const failoverTotal = 10_000
	var foFails atomic.Int64
	var foWg sync.WaitGroup
	foStart := time.Now()
	for w := 0; w < 16; w++ {
		foWg.Add(1)
		go func() {
			defer foWg.Done()
			req := &pb.GetUserRequest{Name: payload}
			for i := 0; i < failoverTotal/16; i++ {
				resp := &pb.GetUserResponse{}
				if err := p.Invoke(context.Background(), "wheel.rpc.example.v2.UserService", "GetUser", req, resp); err != nil {
					foFails.Add(1)
				}
			}
		}()
	}
	foWg.Wait()
	foElapsed := time.Since(foStart)
	fmt.Printf("优雅下线换址演练: %d 请求耗时 %.1f ms, 失败=%d, draining 拦截换址=%d\n",
		failoverTotal, float64(foElapsed.Microseconds())/1000.0, foFails.Load(), drainingSrv.RejectedDuringDrainCount())
	if foFails.Load() != 0 {
		t.Fatalf("failover drill had %d failures", foFails.Load())
	}
}

func runTimedBench(concurrency int, warmup, measure time.Duration, fn func() error) (qps, p50Ms, p99Ms float64, fails int64) {
	var stopWarmup, stopMeasure atomic.Bool
	var totalOps, totalFails atomic.Int64
	latSlices := make([][]int64, concurrency)

	var wg sync.WaitGroup
	for i := 0; i < concurrency; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			localLat := make([]int64, 0, 16384)
			for !stopWarmup.Load() {
				_ = fn()
			}
			for !stopMeasure.Load() {
				t0 := time.Now()
				err := fn()
				dt := time.Since(t0).Nanoseconds()
				if err != nil {
					totalFails.Add(1)
				} else {
					n := totalOps.Add(1)
					if n&7 == 0 { // 采样 1/8 延迟以降低压测开销
						localLat = append(localLat, dt)
					}
				}
			}
			latSlices[idx] = localLat
		}(i)
	}

	time.Sleep(warmup)
	start := time.Now()
	stopWarmup.Store(true)
	time.Sleep(measure)
	stopMeasure.Store(true)
	wg.Wait()
	elapsed := time.Since(start).Seconds()

	allLat := make([]int64, 0, 65536)
	for _, s := range latSlices {
		allLat = append(allLat, s...)
	}
	sort.Slice(allLat, func(i, j int) bool { return allLat[i] < allLat[j] })
	if len(allLat) > 0 {
		p50Ms = float64(allLat[len(allLat)*50/100]) / 1e6
		p99Ms = float64(allLat[len(allLat)*99/100]) / 1e6
	}
	qps = float64(totalOps.Load()) / elapsed
	return qps, p50Ms, p99Ms, totalFails.Load()
}

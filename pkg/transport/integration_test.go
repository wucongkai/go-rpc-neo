package transport_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"go-rpc-neo/examples/pb"
	"go-rpc-neo/pkg/circuitbreaker"
	"go-rpc-neo/pkg/config"
	"go-rpc-neo/pkg/errs"
	"go-rpc-neo/pkg/model"
	"go-rpc-neo/pkg/protocol"
	v2 "go-rpc-neo/pkg/protocol/v2"
	"go-rpc-neo/pkg/proxy"
	"go-rpc-neo/pkg/ratelimit"
	"go-rpc-neo/pkg/registry"
	"go-rpc-neo/pkg/serializer"
	"go-rpc-neo/pkg/transport"
)

type echoStructService struct{}

func (e *echoStructService) Echo(_ context.Context, msg string) (string, error) {
	return "echo:" + msg, nil
}

func TestEndToEndV1NegotiationAndAllCodecs(t *testing.T) {
	v1Reg := transport.NewV1ServiceRegistry()
	if err := v1Reg.RegisterService("demo.EchoService", &echoStructService{}); err != nil {
		t.Fatalf("register v1 service failed: %v", err)
	}

	serverCfg := config.DefaultConfig()
	serverCfg.ServerRateLimitEnabled = false
	srv := transport.NewTCPServer(
		transport.WithV1Registry(v1Reg),
		transport.WithServerConfig(serverCfg),
	)
	if err := srv.Start("127.0.0.1:0"); err != nil {
		t.Fatalf("start server failed: %v", err)
	}
	defer srv.Stop(2 * time.Second)

	for _, codec := range []string{serializer.KeyMsgpack, serializer.KeyJSON, serializer.KeyGob, serializer.KeyCBOR} {
		t.Run(codec, func(t *testing.T) {
			clientCfg := config.DefaultConfig()
			clientCfg.Serializer = codec
			clientCfg.SupportedSerializers = []string{codec}
			clientCfg.ClientRateLimitEnabled = false

			client := transport.NewV1Client(clientCfg)
			defer client.Close()

			meta := &model.ServiceMetaInfo{
				ServiceName:    "demo.EchoService",
				ServiceVersion: "1.0",
				ServiceHost:    "127.0.0.1",
				ServicePort:    srv.ActualPort(),
			}
			if err := protocol.ApplyV1ProviderCapabilities(meta, serverCfg); err != nil {
				t.Fatalf("apply capabilities failed: %v", err)
			}

			resp, err := client.DoRequest(context.Background(), &model.RpcRequest{
				ServiceName: "demo.EchoService",
				MethodName:  "echo", // 测试小驼峰自动匹配 Go 导出方法 Echo
				Args:        []any{"hello-" + codec},
			}, meta)
			if err != nil {
				t.Fatalf("DoRequest(%s) failed: %v", codec, err)
			}
			if resp.Data != "echo:hello-"+codec {
				t.Fatalf("unexpected response data: %v", resp.Data)
			}
		})
	}
}

func TestEndToEndV2MultiplexingAndConcurrency(t *testing.T) {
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

	srv := transport.NewTCPServer(
		transport.WithV2Registry(v2Reg),
		transport.WithServerConfig(cfg),
	)
	if err := srv.Start("127.0.0.1:0"); err != nil {
		t.Fatalf("start v2 server failed: %v", err)
	}
	defer srv.Stop(2 * time.Second)

	client := transport.NewV2Client(cfg)
	defer client.Close()

	meta := &model.ServiceMetaInfo{
		ServiceName: "wheel.rpc.example.v2.UserService",
		ServiceHost: "127.0.0.1",
		ServicePort: srv.ActualPort(),
	}

	// 64 并发协程复用 1 条 TCP 长连接，共 6,400 次乱序多路复用调用
	const workers = 64
	const perWorker = 100
	var wg sync.WaitGroup
	var errCount atomic.Int64

	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < perWorker; i++ {
				expected := fmt.Sprintf("worker-%d-req-%d", id, i)
				resp := &pb.GetUserResponse{}
				err := client.DoRequest(
					context.Background(),
					meta,
					"wheel.rpc.example.v2.UserService",
					"GetUser",
					&pb.GetUserRequest{Name: expected},
					resp,
					0,
				)
				if err != nil || resp.GetName() != expected {
					errCount.Add(1)
				}
			}
		}(w)
	}
	wg.Wait()
	if errCount.Load() != 0 {
		t.Fatalf("expected 0 errors across %d multiplexed requests, got %d", workers*perWorker, errCount.Load())
	}
}

func TestDrainingInstanceFailoverZeroBusinessFailure(t *testing.T) {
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

	drainingSrv := transport.NewTCPServer(transport.WithV2Registry(v2Reg), transport.WithServerConfig(cfg))
	healthySrv := transport.NewTCPServer(transport.WithV2Registry(v2Reg), transport.WithServerConfig(cfg))
	if err := drainingSrv.Start("127.0.0.1:0"); err != nil {
		t.Fatalf("start draining server failed: %v", err)
	}
	defer drainingSrv.Stop(2 * time.Second)
	if err := healthySrv.Start("127.0.0.1:0"); err != nil {
		t.Fatalf("start healthy server failed: %v", err)
	}
	defer healthySrv.Stop(2 * time.Second)

	memReg := registry.NewMemoryRegistry()
	_ = memReg.Init(config.RegistryConfig{Registry: registry.KeyLocal})

	m1 := &model.ServiceMetaInfo{ServiceName: "wheel.rpc.example.v2.UserService", ServiceVersion: "1.0", ServiceHost: "127.0.0.1", ServicePort: drainingSrv.ActualPort()}
	m2 := &model.ServiceMetaInfo{ServiceName: "wheel.rpc.example.v2.UserService", ServiceVersion: "1.0", ServiceHost: "127.0.0.1", ServicePort: healthySrv.ActualPort()}
	v2.ApplyProviderCapabilities(m1)
	v2.ApplyProviderCapabilities(m2)
	_ = memReg.Register(m1)
	_ = memReg.Register(m2)

	v2Client := transport.NewV2Client(cfg)
	defer v2Client.Close()

	p := &proxy.V2Proxy{
		Registry:       memReg,
		Client:         v2Client,
		ConfigOverride: cfg,
		RateLimiterMgr: ratelimit.NewManager(),
		BreakerMgr:     circuitbreaker.NewManager(),
	}

	// 预热长连接后让旧实例进入第三阶段排空（draining）
	warmResp := &pb.GetUserResponse{}
	_ = p.InvokeDirect(context.Background(), "127.0.0.1", drainingSrv.ActualPort(), "wheel.rpc.example.v2.UserService", "GetUser", &pb.GetUserRequest{Name: "warm"}, warmResp)
	drainingSrv.BeginDraining()

	const totalRequests = 1000
	var wg sync.WaitGroup
	var failures atomic.Int64
	for g := 0; g < 16; g++ {
		wg.Add(1)
		go func(gid int) {
			defer wg.Done()
			for i := 0; i < totalRequests/16; i++ {
				resp := &pb.GetUserResponse{}
				err := p.Invoke(context.Background(), "wheel.rpc.example.v2.UserService", "GetUser", &pb.GetUserRequest{Name: "failover"}, resp)
				if err != nil || resp.GetName() != "failover" {
					failures.Add(1)
				}
			}
		}(g)
	}
	wg.Wait()

	if failures.Load() != 0 {
		t.Fatalf("expected 0 business failures during draining failover, got %d", failures.Load())
	}
	if drainingSrv.RejectedDuringDrainCount() == 0 {
		t.Fatalf("expected draining server to reject and redirect traffic")
	}
}

func TestServerRateLimitAndDeadlineExceeded(t *testing.T) {
	v2Reg := v2.NewServiceRegistry()
	_ = v2Reg.Register(
		"demo.SlowService",
		"Work",
		func() proto.Message { return &pb.GetUserRequest{} },
		func(ctx context.Context, req proto.Message) (proto.Message, error) {
			return &pb.GetUserResponse{Name: "done"}, nil
		},
	)

	cfg := config.DefaultConfig()
	cfg.ServerRateLimitEnabled = true
	cfg.ServerRateLimitCapacity = 1
	cfg.ServerRateLimitTokensPerSecond = 0.01 // 基本不补充，第二次立即限流
	cfg.ClientRateLimitEnabled = false

	srv := transport.NewTCPServer(
		transport.WithV2Registry(v2Reg),
		transport.WithServerConfig(cfg),
		transport.WithServerRateLimiterManager(ratelimit.NewManager()),
	)
	if err := srv.Start("127.0.0.1:0"); err != nil {
		t.Fatalf("start server failed: %v", err)
	}
	defer srv.Stop(2 * time.Second)

	client := transport.NewV2Client(cfg)
	defer client.Close()

	meta := &model.ServiceMetaInfo{ServiceName: "demo.SlowService", ServiceHost: "127.0.0.1", ServicePort: srv.ActualPort()}
	resp := &pb.GetUserResponse{}

	// 1. 第一次成功
	if err := client.DoRequest(context.Background(), meta, "demo.SlowService", "Work", &pb.GetUserRequest{Name: "1"}, resp, 0); err != nil {
		t.Fatalf("first call should succeed, got %v", err)
	}
	// 2. 第二次触发服务端限流
	err := client.DoRequest(context.Background(), meta, "demo.SlowService", "Work", &pb.GetUserRequest{Name: "2"}, resp, 0)
	if !errs.IsRateLimited(err) {
		t.Fatalf("expected RateLimitExceededError, got %v", err)
	}
	// 3. 已过期的 Deadline 快速失败
	expired := time.Now().Add(-time.Second).UnixMilli()
	err = client.DoRequest(context.Background(), meta, "demo.SlowService", "Work", &pb.GetUserRequest{Name: "3"}, resp, expired)
	if !errs.IsDeadlineExceeded(err) {
		t.Fatalf("expected DeadlineExceededError, got %v", err)
	}
}

func TestConfigPropertiesHotReload(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "application.properties")
	initial := "rpc.serverPort=8087\nrpc.serializer=json\nrpc.requestTimeoutMillis=3000\n"
	if err := os.WriteFile(path, []byte(initial), 0o600); err != nil {
		t.Fatalf("write properties failed: %v", err)
	}
	cfg, err := config.LoadFile(path)
	if err != nil {
		t.Fatalf("LoadFile failed: %v", err)
	}
	if cfg.ServerPort != 8087 || cfg.Serializer != "json" || cfg.RequestTimeoutMillis != 3000 {
		t.Fatalf("unexpected loaded config: %+v", cfg)
	}
	config.Set(cfg)

	changed := make(chan int64, 1)
	w := config.NewWatcher(path, 25*time.Millisecond, func(oldCfg, newCfg *config.RpcConfig) {
		changed <- newCfg.RequestTimeoutMillis
	})
	w.Start()
	defer w.Stop()

	time.Sleep(40 * time.Millisecond)
	updated := "rpc.serverPort=8087\nrpc.serializer=msgpack\nrpc.requestTimeoutMillis=9000\n"
	if err := os.WriteFile(path, []byte(updated), 0o600); err != nil {
		t.Fatalf("update properties failed: %v", err)
	}
	select {
	case v := <-changed:
		if v != 9000 || config.Get().Serializer != "msgpack" {
			t.Fatalf("hot reload mismatch: timeout=%d serializer=%s", v, config.Get().Serializer)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("config watcher did not detect update")
	}
}

package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"

	"google.golang.org/protobuf/proto"

	"go-rpc-neo/examples/pb"
	"go-rpc-neo/pkg/bootstrap"
	"go-rpc-neo/pkg/config"
)

type UserServiceImpl struct{}

func (u *UserServiceImpl) GetUser(_ context.Context, name string) (map[string]any, error) {
	return map[string]any{"name": name, "source": "go-rpc-neo-v1"}, nil
}

func main() {
	cfgPath := flag.String("config", "", "配置文件路径 (.properties 或 .json)")
	regType := flag.String("registry", "nacos", "注册中心类型 (nacos | etcd | local)")
	regAddr := flag.String("registry-addr", "127.0.0.1:8848", "注册中心地址")
	port := flag.Int("port", 8087, "服务端 TCP 端口")
	flag.Parse()

	var cfg *config.RpcConfig
	if *cfgPath == "" {
		cfg = config.DefaultConfig()
		cfg.ServerPort = *port
		cfg.RegistryConfig.Registry = *regType
		cfg.RegistryConfig.Address = *regAddr
	}

	boot, err := bootstrap.NewProviderBootstrap(cfg, *cfgPath, true)
	if err != nil {
		log.Fatalf("初始化提供者失败: %v", err)
	}

	// 同时发布 V1 服务和 V2 跨语言 Protobuf 服务
	if err := boot.RegisterV1Service("common.service.UserService", &UserServiceImpl{}); err != nil {
		log.Fatalf("注册 V1 服务失败: %v", err)
	}
	if err := boot.RegisterV2Method(
		"wheel.rpc.example.v2.UserService",
		"GetUser",
		func() proto.Message { return &pb.GetUserRequest{} },
		func(ctx context.Context, req proto.Message) (proto.Message, error) {
			r := req.(*pb.GetUserRequest)
			return &pb.GetUserResponse{Name: r.GetName()}, nil
		},
	); err != nil {
		log.Fatalf("注册 V2 服务失败: %v", err)
	}

	if err := boot.Start(); err != nil {
		log.Fatalf("启动提供者失败: %v", err)
	}
	fmt.Printf("Full V1+V2 provider started on %s:%d (registry=%s)\n",
		config.Get().ServerHost, boot.Server.ActualPort(), config.Get().RegistryConfig.Registry)

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	<-sigCh
	report := boot.Shutdown()
	fmt.Printf("Graceful shutdown done: successful=%v drained=%v duration=%dms errors=%v\n",
		report.Successful(), report.Drained, report.DurationMillis, report.Errors)
}

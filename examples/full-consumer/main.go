package main

import (
	"context"
	"flag"
	"fmt"
	"log"

	"go-rpc-neo/examples/pb"
	"go-rpc-neo/pkg/bootstrap"
	"go-rpc-neo/pkg/config"
	"go-rpc-neo/pkg/proxy"
)

func main() {
	cfgPath := flag.String("config", "", "配置文件路径 (.properties 或 .json)")
	regType := flag.String("registry", "nacos", "注册中心类型 (nacos | etcd | local)")
	regAddr := flag.String("registry-addr", "127.0.0.1:8848", "注册中心地址")
	flag.Parse()

	var cfg *config.RpcConfig
	if *cfgPath == "" {
		cfg = config.DefaultConfig()
		cfg.RegistryConfig.Registry = *regType
		cfg.RegistryConfig.Address = *regAddr
	}

	consumer, err := bootstrap.NewConsumerBootstrap(cfg, *cfgPath, true)
	if err != nil {
		log.Fatalf("初始化消费者失败: %v", err)
	}
	defer consumer.Close()

	// 1. V1 调用（带能力协商、限流、Deadline、负载均衡、熔断与幂等重试）
	v1Resp, err := consumer.V1.Invoke(
		context.Background(),
		"common.service.UserService",
		"GetUser",
		[]any{"go-v1-consumer"},
		proxy.WithIdempotent(),
		proxy.WithVerboseLogging(true),
	)
	if err != nil {
		log.Fatalf("V1 RPC 调用失败: %v", err)
	}
	fmt.Printf("V1 response: %+v\n", v1Resp.Data)

	// 2. V2 Protobuf 跨语言调用
	v2Resp := &pb.GetUserResponse{}
	if err := consumer.V2.Invoke(
		context.Background(),
		"wheel.rpc.example.v2.UserService",
		"GetUser",
		&pb.GetUserRequest{Name: "go-v2-protobuf"},
		v2Resp,
		proxy.WithIdempotent(),
		proxy.WithVerboseLogging(true),
	); err != nil {
		log.Fatalf("V2 RPC 调用失败: %v", err)
	}
	fmt.Printf("V2 response: %s\n", v2Resp.GetName())
}

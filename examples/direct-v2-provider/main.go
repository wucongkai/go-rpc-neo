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

func main() {
	host := flag.String("host", "127.0.0.1", "监听地址")
	port := flag.Int("port", 8087, "监听端口")
	flag.Parse()

	cfg := config.DefaultConfig()
	cfg.ServerHost = *host
	cfg.ServerPort = *port

	pbBoot, err := bootstrap.NewProviderBootstrap(cfg, "", false)
	if err != nil {
		log.Fatalf("初始化提供者失败: %v", err)
	}

	err = pbBoot.RegisterV2Method(
		"wheel.rpc.example.v2.UserService",
		"GetUser",
		func() proto.Message { return &pb.GetUserRequest{} },
		func(ctx context.Context, req proto.Message) (proto.Message, error) {
			r := req.(*pb.GetUserRequest)
			return &pb.GetUserResponse{Name: r.GetName()}, nil
		},
	)
	if err != nil {
		log.Fatalf("注册 V2 方法失败: %v", err)
	}

	if err := pbBoot.Start(); err != nil {
		log.Fatalf("启动服务端失败: %v", err)
	}
	fmt.Printf("TCP server started on port %d (V2 Protobuf ready)\n", *port)

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	<-sigCh
	report := pbBoot.Shutdown()
	fmt.Printf("Provider shutdown report: successful=%v drained=%v duration=%dms\n",
		report.Successful(), report.Drained, report.DurationMillis)
}

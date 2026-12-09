package main

import (
	"context"
	"flag"
	"fmt"
	"log"

	"go-rpc-neo/examples/pb"
	"go-rpc-neo/pkg/proxy"
)

func main() {
	host := flag.String("host", "127.0.0.1", "目标服务端地址")
	port := flag.Int("port", 8087, "目标服务端端口")
	name := flag.String("name", "go-client", "请求用户名")
	flag.Parse()

	client := proxy.NewV2Proxy(nil)
	defer client.Client.Close()

	req := &pb.GetUserRequest{Name: *name}
	resp := &pb.GetUserResponse{}
	if err := client.InvokeDirect(
		context.Background(),
		*host,
		*port,
		"wheel.rpc.example.v2.UserService",
		"GetUser",
		req,
		resp,
	); err != nil {
		log.Fatalf("V2 RPC 调用失败: %v", err)
	}
	fmt.Printf("V2 response: %s\n", resp.GetName())
}

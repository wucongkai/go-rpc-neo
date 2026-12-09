package registry

import (
	"os"
	"testing"

	"go-rpc-neo/pkg/config"
	"go-rpc-neo/pkg/model"
	"go-rpc-neo/pkg/protocol"
	v2 "go-rpc-neo/pkg/protocol/v2"
)

func TestMemoryRegistryAndSPILookup(t *testing.T) {
	// 验证三大注册中心均已注册进 SPI
	for _, key := range []string{KeyLocal, KeyMemory, KeyEtcd, KeyNacos} {
		if _, err := New(key); err != nil {
			t.Fatalf("SPI registry missing %s: %v", key, err)
		}
	}

	reg := NewMemoryRegistry()
	if err := reg.Init(config.RegistryConfig{Registry: KeyLocal}); err != nil {
		t.Fatalf("init memory registry failed: %v", err)
	}
	meta := &model.ServiceMetaInfo{
		ServiceName:    "wheel.rpc.example.v2.UserService",
		ServiceVersion: "1.0",
		ServiceHost:    "127.0.0.1",
		ServicePort:    8087,
	}
	v2.ApplyProviderCapabilities(meta)

	if err := reg.Register(meta); err != nil {
		t.Fatalf("register failed: %v", err)
	}
	found, err := reg.ServiceDiscovery(meta.ServiceKey())
	if err != nil || len(found) != 1 || found[0].ServicePort != 8087 {
		t.Fatalf("discovery mismatch: found=%+v err=%v", found, err)
	}
	if err := reg.UnRegister(meta); err != nil {
		t.Fatalf("unregister failed: %v", err)
	}
	found, err = reg.ServiceDiscovery(meta.ServiceKey())
	if err != nil || len(found) != 0 {
		t.Fatalf("expected empty after unregister, got=%+v err=%v", found, err)
	}
	_ = reg.Destroy()
}

func TestAddressParsingForEtcdAndNacos(t *testing.T) {
	etcdEps := parseEtcdEndpoints("http://127.0.0.1:2379, http://127.0.0.1:2381")
	if len(etcdEps) != 2 || etcdEps[0] != "http://127.0.0.1:2379" {
		t.Fatalf("unexpected etcd endpoints: %v", etcdEps)
	}

	nacosCfgs, err := parseNacosServerConfigs("http://127.0.0.1:8848,127.0.0.1:8858")
	if err != nil || len(nacosCfgs) != 2 || nacosCfgs[0].Port != 8848 || nacosCfgs[1].Port != 8858 {
		t.Fatalf("unexpected nacos configs: %+v err=%v", nacosCfgs, err)
	}
}

// TestEtcdIntegration 仅在设置 RPC_ETCD_IT=1 时运行真实 Etcd 集成测试。
func TestEtcdIntegration(t *testing.T) {
	if os.Getenv("RPC_ETCD_IT") != "1" {
		t.Skip("set RPC_ETCD_IT=1 with running etcd on localhost:2379 to run")
	}
	addr := os.Getenv("RPC_ETCD_ADDR")
	if addr == "" {
		addr = "http://127.0.0.1:2379"
	}
	reg := NewEtcdRegistry()
	if err := reg.Init(config.RegistryConfig{Registry: KeyEtcd, Address: addr, Timeout: 5000}); err != nil {
		t.Fatalf("etcd init failed: %v", err)
	}
	defer reg.Destroy()

	meta := &model.ServiceMetaInfo{
		ServiceName: "it.EtcdTestService", ServiceVersion: "1.0",
		ServiceHost: "127.0.0.1", ServicePort: 19001,
	}
	_ = protocol.ApplyV1ProviderCapabilities(meta, config.DefaultConfig())
	if err := reg.Register(meta); err != nil {
		t.Fatalf("etcd register failed: %v", err)
	}
	list, err := reg.ServiceDiscovery(meta.ServiceKey())
	if err != nil || len(list) == 0 {
		t.Fatalf("etcd discovery failed: list=%+v err=%v", list, err)
	}
	if err := reg.UnRegister(meta); err != nil {
		t.Fatalf("etcd unregister failed: %v", err)
	}
}

// TestNacosIntegration 仅在设置 RPC_NACOS_IT=1 时运行真实 Nacos 集成测试。
func TestNacosIntegration(t *testing.T) {
	if os.Getenv("RPC_NACOS_IT") != "1" {
		t.Skip("set RPC_NACOS_IT=1 with running nacos on localhost:8848 to run")
	}
	addr := os.Getenv("RPC_NACOS_ADDR")
	if addr == "" {
		addr = "127.0.0.1:8848"
	}
	reg := NewNacosRegistry()
	if err := reg.Init(config.RegistryConfig{Registry: KeyNacos, Address: addr, Timeout: 10000}); err != nil {
		t.Fatalf("nacos init failed: %v", err)
	}
	defer reg.Destroy()

	meta := &model.ServiceMetaInfo{
		ServiceName: "it.NacosTestService", ServiceVersion: "1.0",
		ServiceHost: "127.0.0.1", ServicePort: 19002,
	}
	v2.ApplyProviderCapabilities(meta)
	if err := reg.Register(meta); err != nil {
		t.Fatalf("nacos register failed: %v", err)
	}
	list, err := reg.ServiceDiscovery(meta.ServiceKey())
	if err != nil || len(list) == 0 {
		t.Fatalf("nacos discovery failed: list=%+v err=%v", list, err)
	}
	if err := reg.UnRegister(meta); err != nil {
		t.Fatalf("nacos unregister failed: %v", err)
	}
}

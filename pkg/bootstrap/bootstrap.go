package bootstrap

import (
	"fmt"
	"log"
	"reflect"
	"time"

	"google.golang.org/protobuf/proto"

	"go-rpc-neo/pkg/circuitbreaker"
	"go-rpc-neo/pkg/config"
	"go-rpc-neo/pkg/lifecycle"
	"go-rpc-neo/pkg/model"
	"go-rpc-neo/pkg/protocol"
	v2 "go-rpc-neo/pkg/protocol/v2"
	"go-rpc-neo/pkg/proxy"
	"go-rpc-neo/pkg/ratelimit"
	"go-rpc-neo/pkg/registry"
	"go-rpc-neo/pkg/transport"
)

// ProviderBootstrap 一站式提供者引导器：整合配置热加载、V1/V2 服务注册、TCP 服务端与四阶段优雅下线。
type ProviderBootstrap struct {
	Config          *config.RpcConfig
	Registry        registry.Registry
	Server          *transport.TCPServer
	V1Registry      *transport.V1ServiceRegistry
	V2Registry      *v2.ServiceRegistry
	ShutdownManager *lifecycle.ProviderShutdownManager
	ConfigWatcher   *config.Watcher
}

func NewProviderBootstrap(cfg *config.RpcConfig, configFilePath string, enableRegistry bool) (*ProviderBootstrap, error) {
	if cfg == nil {
		if configFilePath != "" {
			loaded, err := config.LoadFile(configFilePath)
			if err != nil {
				return nil, err
			}
			cfg = loaded
		} else {
			cfg = config.DefaultConfig()
		}
	}
	config.Set(cfg)

	v1Reg := transport.NewV1ServiceRegistry()
	v2Reg := v2.NewServiceRegistry()
	srv := transport.NewTCPServer(
		transport.WithV1Registry(v1Reg),
		transport.WithV2Registry(v2Reg),
	)
	shutdownMgr := lifecycle.NewProviderShutdownManager()
	shutdownMgr.SetServer(srv)

	var reg registry.Registry
	if enableRegistry {
		var err error
		reg, err = registry.New(cfg.RegistryConfig.Registry)
		if err != nil {
			return nil, err
		}
		if err := reg.Init(cfg.RegistryConfig); err != nil {
			return nil, err
		}
		shutdownMgr.SetRegistry(reg)
	}

	b := &ProviderBootstrap{
		Config:          cfg,
		Registry:        reg,
		Server:          srv,
		V1Registry:      v1Reg,
		V2Registry:      v2Reg,
		ShutdownManager: shutdownMgr,
	}

	if configFilePath != "" {
		b.ConfigWatcher = config.NewWatcher(configFilePath, time.Second, b.onConfigChange)
		shutdownMgr.SetConfigWatcher(b.ConfigWatcher)
	}
	return b, nil
}

// RegisterV1Service 注册 V1 结构体服务实现。
func (b *ProviderBootstrap) RegisterV1Service(serviceName string, impl any) error {
	return b.V1Registry.RegisterService(serviceName, impl)
}

// RegisterV1Method 注册 V1 函数式方法处理器。
func (b *ProviderBootstrap) RegisterV1Method(serviceName, methodName string, fn transport.V1HandlerFunc) error {
	return b.V1Registry.RegisterMethod(serviceName, methodName, fn)
}

// RegisterV2Method 注册 V2 Protobuf 方法处理器。
func (b *ProviderBootstrap) RegisterV2Method(service, method string, newReq func() proto.Message, handler v2.MethodHandler) error {
	return b.V2Registry.Register(service, method, newReq, handler)
}

// Start 启动 TCP 服务端，将所有已注册 V1/V2 服务发布到注册中心，并启动配置热监听与信号钩子。
func (b *ProviderBootstrap) Start() error {
	cfg := config.Get()
	addr := fmt.Sprintf("%s:%d", cfg.ServerHost, cfg.ServerPort)
	if err := b.Server.Start(addr); err != nil {
		return err
	}
	actualPort := b.Server.ActualPort()
	if actualPort > 0 && actualPort != cfg.ServerPort {
		updated := cfg.Clone()
		updated.ServerPort = actualPort
		config.Set(updated)
		cfg = updated
	}

	if b.Registry != nil {
		if err := b.registerAllServices(cfg); err != nil {
			b.Server.Stop(time.Second)
			return err
		}
	}

	if b.ConfigWatcher != nil {
		b.ConfigWatcher.Start()
	}
	b.ShutdownManager.InstallSignalHook(func(report *lifecycle.ShutdownReport) {
		log.Printf("[go-rpc-neo] 优雅下线完成: success=%v drained=%v closed=%v duration=%dms errors=%v",
			report.Successful(), report.Drained, report.ResourcesClosed, report.DurationMillis, report.Errors)
	})
	return nil
}

func (b *ProviderBootstrap) registerAllServices(cfg *config.RpcConfig) error {
	for _, svc := range b.V1Registry.Services() {
		meta := &model.ServiceMetaInfo{
			ServiceName:    svc,
			ServiceVersion: model.DefaultServiceVersion,
			ServiceHost:    cfg.ServerHost,
			ServicePort:    cfg.ServerPort,
		}
		if err := protocol.ApplyV1ProviderCapabilities(meta, cfg); err != nil {
			return err
		}
		if err := b.Registry.Register(meta); err != nil {
			return err
		}
		b.ShutdownManager.TrackRegisteredService(meta)
	}
	for _, svc := range b.V2Registry.Services() {
		meta := &model.ServiceMetaInfo{
			ServiceName:    svc,
			ServiceVersion: model.DefaultServiceVersion,
			ServiceHost:    cfg.ServerHost,
			ServicePort:    cfg.ServerPort,
		}
		v2.ApplyProviderCapabilities(meta)
		if err := b.Registry.Register(meta); err != nil {
			return err
		}
		b.ShutdownManager.TrackRegisteredService(meta)
	}
	return nil
}

func (b *ProviderBootstrap) onConfigChange(oldCfg, newCfg *config.RpcConfig) {
	portChanged := oldCfg.ServerPort != newCfg.ServerPort
	hostChanged := oldCfg.ServerHost != newCfg.ServerHost
	regChanged := oldCfg.RegistryConfig.Address != newCfg.RegistryConfig.Address ||
		oldCfg.RegistryConfig.Registry != newCfg.RegistryConfig.Registry
	capChanged := !reflect.DeepEqual(oldCfg.SupportedSerializers, newCfg.SupportedSerializers) ||
		!reflect.DeepEqual(oldCfg.SupportedProtocolVersions, newCfg.SupportedProtocolVersions)

	if portChanged {
		b.Server.Stop(3 * time.Second)
		_ = b.Server.Start(fmt.Sprintf("%s:%d", newCfg.ServerHost, newCfg.ServerPort))
	}

	if regChanged && b.Registry != nil {
		_ = b.Registry.Destroy()
		if newReg, err := registry.New(newCfg.RegistryConfig.Registry); err == nil {
			if err := newReg.Init(newCfg.RegistryConfig); err == nil {
				b.Registry = newReg
				b.ShutdownManager.SetRegistry(newReg)
			}
		}
	}

	if (hostChanged || portChanged || regChanged || capChanged) && b.Registry != nil {
		for _, svc := range b.V1Registry.Services() {
			oldMeta := &model.ServiceMetaInfo{
				ServiceName: svc, ServiceVersion: model.DefaultServiceVersion,
				ServiceHost: oldCfg.ServerHost, ServicePort: oldCfg.ServerPort,
			}
			_ = b.Registry.UnRegister(oldMeta)
			b.ShutdownManager.UntrackRegisteredService(oldMeta)
		}
		for _, svc := range b.V2Registry.Services() {
			oldMeta := &model.ServiceMetaInfo{
				ServiceName: svc, ServiceVersion: model.DefaultServiceVersion,
				ServiceHost: oldCfg.ServerHost, ServicePort: oldCfg.ServerPort,
			}
			_ = b.Registry.UnRegister(oldMeta)
			b.ShutdownManager.UntrackRegisteredService(oldMeta)
		}
		_ = b.registerAllServices(newCfg)
	}

	ratelimit.DefaultManager().Clear()
	circuitbreaker.DefaultManager().Clear()
}

// Shutdown 主动触发四阶段优雅下线。
func (b *ProviderBootstrap) Shutdown() *lifecycle.ShutdownReport {
	return b.ShutdownManager.Shutdown()
}

// ConsumerBootstrap 一站式消费者引导器。
type ConsumerBootstrap struct {
	Config        *config.RpcConfig
	Registry      registry.Registry
	V1            *proxy.V1Proxy
	V2            *proxy.V2Proxy
	ConfigWatcher *config.Watcher
}

func NewConsumerBootstrap(cfg *config.RpcConfig, configFilePath string, enableRegistry bool) (*ConsumerBootstrap, error) {
	if cfg == nil {
		if configFilePath != "" {
			loaded, err := config.LoadFile(configFilePath)
			if err != nil {
				return nil, err
			}
			cfg = loaded
		} else {
			cfg = config.DefaultConfig()
		}
	}
	config.Set(cfg)

	var reg registry.Registry
	if enableRegistry {
		var err error
		reg, err = registry.New(cfg.RegistryConfig.Registry)
		if err != nil {
			return nil, err
		}
		if err := reg.Init(cfg.RegistryConfig); err != nil {
			return nil, err
		}
	}

	v1Client := transport.NewV1Client(nil)
	v2Client := transport.NewV2Client(nil)
	v1Proxy := &proxy.V1Proxy{Registry: reg, Client: v1Client}
	v2Proxy := &proxy.V2Proxy{Registry: reg, Client: v2Client}

	cb := &ConsumerBootstrap{
		Config:   cfg,
		Registry: reg,
		V1:       v1Proxy,
		V2:       v2Proxy,
	}

	if configFilePath != "" {
		cb.ConfigWatcher = config.NewWatcher(configFilePath, time.Second, func(oldCfg, newCfg *config.RpcConfig) {
			v1Client.ClearConnections()
			v2Client.ClearConnections()
			ratelimit.DefaultManager().Clear()
			circuitbreaker.DefaultManager().Clear()
		})
		cb.ConfigWatcher.Start()
	}
	return cb, nil
}

func (cb *ConsumerBootstrap) Close() {
	if cb.ConfigWatcher != nil {
		cb.ConfigWatcher.Stop()
	}
	if cb.V1 != nil && cb.V1.Client != nil {
		cb.V1.Client.Close()
	}
	if cb.V2 != nil && cb.V2.Client != nil {
		cb.V2.Client.Close()
	}
	if cb.Registry != nil {
		_ = cb.Registry.Destroy()
	}
}

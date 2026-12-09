package registry

import (
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/nacos-group/nacos-sdk-go/v2/clients"
	"github.com/nacos-group/nacos-sdk-go/v2/clients/naming_client"
	"github.com/nacos-group/nacos-sdk-go/v2/common/constant"
	nacosmodel "github.com/nacos-group/nacos-sdk-go/v2/model"
	"github.com/nacos-group/nacos-sdk-go/v2/vo"

	"go-rpc-neo/pkg/config"
	"go-rpc-neo/pkg/model"
	"go-rpc-neo/pkg/protocol"
	v2 "go-rpc-neo/pkg/protocol/v2"
)

type nacosInstanceKey struct {
	serviceName string
	ip          string
	port        uint64
}

// NacosRegistry 基于 Nacos 2.x 的服务注册与发现实现：
// - 在实例 metadata 中写入协议版本、编码与 Schema 能力声明，便于消费端路由前筛选；
// - 注册为临时实例（Ephemeral=true），由 Nacos SDK 自动维护心跳；
// - 消费端订阅服务变更事件并自动清理本地缓存；
// - 销毁时批量注销本机发布的全部实例并关闭客户端。
type NacosRegistry struct {
	client     naming_client.INamingClient
	groupName  string
	cache      *ServiceCache
	destroyed  atomic.Bool

	mu         sync.Mutex
	registered map[nacosInstanceKey]struct{}
	subscribed map[string]func(services []nacosmodel.Instance, err error)
}

func NewNacosRegistry() *NacosRegistry {
	return &NacosRegistry{
		cache:      NewServiceCache(),
		registered: make(map[nacosInstanceKey]struct{}),
		subscribed: make(map[string]func(services []nacosmodel.Instance, err error)),
	}
}

func (r *NacosRegistry) Init(cfg config.RegistryConfig) error {
	serverConfigs, err := parseNacosServerConfigs(cfg.Address)
	if err != nil {
		return err
	}
	timeoutMs := uint64(cfg.Timeout)
	if timeoutMs == 0 {
		timeoutMs = 10000
	}
	cacheDir := filepath.Join(os.TempDir(), "go-rpc-neo-nacos-cache")
	logDir := filepath.Join(os.TempDir(), "go-rpc-neo-nacos-log")

	clientConfig := constant.NewClientConfig(
		constant.WithNamespaceId(cfg.Namespace),
		constant.WithTimeoutMs(timeoutMs),
		constant.WithNotLoadCacheAtStart(true),
		constant.WithUsername(cfg.Username),
		constant.WithPassword(cfg.Password),
		constant.WithCacheDir(cacheDir),
		constant.WithLogDir(logDir),
		constant.WithLogLevel("warn"),
	)

	cli, err := clients.NewNamingClient(vo.NacosClientParam{
		ClientConfig:  clientConfig,
		ServerConfigs: serverConfigs,
	})
	if err != nil {
		return fmt.Errorf("初始化 Nacos 注册中心失败: %w", err)
	}
	r.client = cli
	r.groupName = cfg.Group
	if strings.TrimSpace(r.groupName) == "" {
		r.groupName = "DEFAULT_GROUP"
	}
	r.destroyed.Store(false)
	return nil
}

func parseNacosServerConfigs(raw string) ([]constant.ServerConfig, error) {
	if strings.TrimSpace(raw) == "" {
		raw = "127.0.0.1:8848"
	}
	parts := strings.Split(raw, ",")
	configs := make([]constant.ServerConfig, 0, len(parts))
	for _, item := range parts {
		addr := strings.TrimSpace(item)
		addr = strings.TrimPrefix(addr, "http://")
		addr = strings.TrimPrefix(addr, "https://")
		if addr == "" {
			continue
		}
		host := addr
		port := uint64(8848)
		if idx := strings.LastIndex(addr, ":"); idx > 0 {
			host = addr[:idx]
			if p, err := strconv.ParseUint(addr[idx+1:], 10, 64); err == nil {
				port = p
			}
		}
		configs = append(configs, *constant.NewServerConfig(host, port))
	}
	if len(configs) == 0 {
		return nil, fmt.Errorf("无效的 Nacos 地址: %q", raw)
	}
	return configs, nil
}

func (r *NacosRegistry) Register(meta *model.ServiceMetaInfo) error {
	if r.client == nil || r.destroyed.Load() {
		return fmt.Errorf("Nacos 注册中心未初始化或已销毁")
	}
	if meta == nil {
		return fmt.Errorf("serviceMetaInfo 不能为空")
	}
	serviceName := meta.ServiceKey()
	metadata := map[string]string{
		"serviceHost":                  meta.ServiceHost,
		"servicePort":                  strconv.Itoa(meta.ServicePort),
		"serviceVersion":               meta.NormalizedVersion(),
		"serviceName":                  meta.ServiceName,
		"supportedSerializers":         protocol.JoinSerializers(meta.SupportedSerializers),
		"supportedProtocolVersions":    protocol.JoinProtocolVersions(meta.SupportedProtocolVersions),
		"supportedWireProtocols":       v2.Join(meta.SupportedWireProtocols),
		"supportedSchemas":             v2.Join(meta.SupportedSchemas),
		"supportedSchemaVersions":      v2.Join(meta.SupportedSchemaVersions),
		"supportedPayloadCodecs":       v2.Join(meta.SupportedPayloadCodecs),
		"preserved.heart.beat.interval": "5000",
		"preserved.heart.beat.timeout":  "15000",
		"preserved.ip.delete.timeout":   "30000",
	}

	ok, err := r.client.RegisterInstance(vo.RegisterInstanceParam{
		Ip:          meta.ServiceHost,
		Port:        uint64(meta.ServicePort),
		ServiceName: serviceName,
		GroupName:   r.groupName,
		Weight:      10,
		Enable:      true,
		Healthy:     true,
		Ephemeral:   true,
		Metadata:    metadata,
	})
	if err != nil {
		return fmt.Errorf("Nacos 注册实例失败: %w", err)
	}
	if !ok {
		return fmt.Errorf("Nacos 注册实例返回 false: %s", meta.ServiceNodeKey())
	}

	r.mu.Lock()
	r.registered[nacosInstanceKey{
		serviceName: serviceName,
		ip:          meta.ServiceHost,
		port:        uint64(meta.ServicePort),
	}] = struct{}{}
	r.mu.Unlock()
	return nil
}

func (r *NacosRegistry) UnRegister(meta *model.ServiceMetaInfo) error {
	if meta == nil || r.client == nil {
		return nil
	}
	serviceName := meta.ServiceKey()
	key := nacosInstanceKey{
		serviceName: serviceName,
		ip:          meta.ServiceHost,
		port:        uint64(meta.ServicePort),
	}
	r.mu.Lock()
	delete(r.registered, key)
	r.mu.Unlock()

	_, err := r.client.DeregisterInstance(vo.DeregisterInstanceParam{
		Ip:          meta.ServiceHost,
		Port:        uint64(meta.ServicePort),
		ServiceName: serviceName,
		GroupName:   r.groupName,
		Ephemeral:   true,
	})
	if err != nil {
		return fmt.Errorf("Nacos 注销实例失败: %w", err)
	}
	return nil
}

func (r *NacosRegistry) ServiceDiscovery(serviceKey string) ([]*model.ServiceMetaInfo, error) {
	if cached, ok := r.cache.Read(serviceKey); ok {
		return cached, nil
	}
	if r.client == nil {
		return nil, fmt.Errorf("Nacos 注册中心未初始化")
	}
	instances, err := r.client.SelectInstances(vo.SelectInstancesParam{
		ServiceName: serviceKey,
		GroupName:   r.groupName,
		HealthyOnly: true,
	})
	if err != nil {
		// Nacos 在无可用实例时可能返回特定错误，空列表处理或向上返回
		return nil, fmt.Errorf("Nacos 发现服务 %s 失败: %w", serviceKey, err)
	}

	list := make([]*model.ServiceMetaInfo, 0, len(instances))
	parts := strings.SplitN(serviceKey, ":", 2)
	svcName := parts[0]
	svcVer := model.DefaultServiceVersion
	if len(parts) > 1 && parts[1] != "" {
		svcVer = parts[1]
	}

	for _, inst := range instances {
		meta := &model.ServiceMetaInfo{
			ServiceName:    svcName,
			ServiceVersion: svcVer,
			ServiceHost:    inst.Ip,
			ServicePort:    int(inst.Port),
		}
		if inst.Metadata != nil {
			meta.SupportedSerializers = protocol.ParseSerializers(inst.Metadata["supportedSerializers"])
			meta.SupportedProtocolVersions = protocol.ParseProtocolVersions(inst.Metadata["supportedProtocolVersions"])
			meta.SupportedWireProtocols = v2.Parse(inst.Metadata["supportedWireProtocols"])
			meta.SupportedSchemas = v2.Parse(inst.Metadata["supportedSchemas"])
			meta.SupportedSchemaVersions = v2.Parse(inst.Metadata["supportedSchemaVersions"])
			meta.SupportedPayloadCodecs = v2.Parse(inst.Metadata["supportedPayloadCodecs"])
		}
		list = append(list, meta)
	}

	r.Watch(serviceKey)
	r.cache.Write(serviceKey, list)
	return list, nil
}

func (r *NacosRegistry) HeartBeat() {
	// Nacos 2.x 临时实例由 SDK 自动保活
}

func (r *NacosRegistry) Watch(serviceKey string) {
	if r.client == nil || r.destroyed.Load() {
		return
	}
	// 兼容传入 serviceKey/xxx 格式
	if idx := strings.IndexByte(serviceKey, '/'); idx > 0 {
		serviceKey = serviceKey[:idx]
	}

	r.mu.Lock()
	if _, exists := r.subscribed[serviceKey]; exists {
		r.mu.Unlock()
		return
	}
	cb := func(_ []nacosmodel.Instance, _ error) {
		r.cache.Clear(serviceKey)
	}
	r.subscribed[serviceKey] = cb
	r.mu.Unlock()

	_ = r.client.Subscribe(&vo.SubscribeParam{
		ServiceName:       serviceKey,
		GroupName:         r.groupName,
		SubscribeCallback: cb,
	})
}

func (r *NacosRegistry) Destroy() error {
	if !r.destroyed.CompareAndSwap(false, true) {
		return nil
	}
	cli := r.client
	if cli == nil {
		return nil
	}

	r.mu.Lock()
	regList := make([]nacosInstanceKey, 0, len(r.registered))
	for k := range r.registered {
		regList = append(regList, k)
	}
	subMap := r.subscribed
	r.registered = make(map[nacosInstanceKey]struct{})
	r.subscribed = make(map[string]func(services []nacosmodel.Instance, err error))
	r.mu.Unlock()

	for _, item := range regList {
		_, _ = cli.DeregisterInstance(vo.DeregisterInstanceParam{
			Ip:          item.ip,
			Port:        item.port,
			ServiceName: item.serviceName,
			GroupName:   r.groupName,
			Ephemeral:   true,
		})
	}
	for svc, cb := range subMap {
		_ = cli.Unsubscribe(&vo.SubscribeParam{
			ServiceName:       svc,
			GroupName:         r.groupName,
			SubscribeCallback: cb,
		})
	}
	cli.CloseClient()
	r.client = nil
	r.cache.ClearAll()
	return nil
}

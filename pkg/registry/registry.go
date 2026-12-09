package registry

import (
	"sync"

	"go-rpc-neo/pkg/config"
	"go-rpc-neo/pkg/model"
	"go-rpc-neo/pkg/spi"
)

const (
	KeyEtcd   = "etcd"
	KeyNacos  = "nacos"
	KeyLocal  = "local"
	KeyMemory = "memory"
)

// Registry 服务注册与发现中心接口。
type Registry interface {
	Init(cfg config.RegistryConfig) error
	Register(meta *model.ServiceMetaInfo) error
	UnRegister(meta *model.ServiceMetaInfo) error
	ServiceDiscovery(serviceKey string) ([]*model.ServiceMetaInfo, error)
	HeartBeat()
	Watch(serviceKey string)
	Destroy() error
}

// SPIRegistry 注册中心 SPI 注册表（内置 etcd / nacos / local，支持自定义扩展）。
var SPIRegistry = spi.NewRegistry[Registry]("Registry")

func init() {
	SPIRegistry.RegisterBuiltin(KeyEtcd, func() Registry { return NewEtcdRegistry() })
	SPIRegistry.RegisterBuiltin(KeyNacos, func() Registry { return NewNacosRegistry() })
	SPIRegistry.RegisterBuiltin(KeyLocal, func() Registry { return NewMemoryRegistry() })
	SPIRegistry.RegisterBuiltin(KeyMemory, func() Registry { return NewMemoryRegistry() })
}

// Get 获取指定类型的注册中心单例。
func Get(name string) (Registry, error) {
	return SPIRegistry.Get(name)
}

// New 创建指定类型的全新注册中心实例。
func New(name string) (Registry, error) {
	return SPIRegistry.New(name)
}

// ServiceCache 消费端按 serviceKey 隔离的本地服务发现缓存。
type ServiceCache struct {
	mu    sync.RWMutex
	cache map[string][]*model.ServiceMetaInfo
}

func NewServiceCache() *ServiceCache {
	return &ServiceCache{
		cache: make(map[string][]*model.ServiceMetaInfo),
	}
}

func (c *ServiceCache) Read(serviceKey string) ([]*model.ServiceMetaInfo, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	list, ok := c.cache[serviceKey]
	if !ok {
		return nil, false
	}
	res := make([]*model.ServiceMetaInfo, len(list))
	for i, item := range list {
		res[i] = item.Clone()
	}
	return res, true
}

func (c *ServiceCache) Write(serviceKey string, list []*model.ServiceMetaInfo) {
	cp := make([]*model.ServiceMetaInfo, len(list))
	for i, item := range list {
		cp[i] = item.Clone()
	}
	c.mu.Lock()
	c.cache[serviceKey] = cp
	c.mu.Unlock()
}

func (c *ServiceCache) Clear(serviceKey string) {
	c.mu.Lock()
	delete(c.cache, serviceKey)
	c.mu.Unlock()
}

func (c *ServiceCache) ClearAll() {
	c.mu.Lock()
	c.cache = make(map[string][]*model.ServiceMetaInfo)
	c.mu.Unlock()
}

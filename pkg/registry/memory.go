package registry

import (
	"fmt"
	"sync"

	"go-rpc-neo/pkg/config"
	"go-rpc-neo/pkg/model"
)

// MemoryRegistry 线程安全的本地内存注册中心，支持单进程多实例演练与无外部依赖测试。
type MemoryRegistry struct {
	mu       sync.RWMutex
	services map[string]map[string]*model.ServiceMetaInfo // serviceKey -> nodeKey -> meta
	cache    *ServiceCache
	closed   bool
}

func NewMemoryRegistry() *MemoryRegistry {
	return &MemoryRegistry{
		services: make(map[string]map[string]*model.ServiceMetaInfo),
		cache:    NewServiceCache(),
	}
}

func (r *MemoryRegistry) Init(_ config.RegistryConfig) error {
	r.mu.Lock()
	r.closed = false
	if r.services == nil {
		r.services = make(map[string]map[string]*model.ServiceMetaInfo)
	}
	r.mu.Unlock()
	return nil
}

func (r *MemoryRegistry) Register(meta *model.ServiceMetaInfo) error {
	if meta == nil {
		return fmt.Errorf("serviceMetaInfo 不能为空")
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return fmt.Errorf("内存注册中心已销毁")
	}
	sk := meta.ServiceKey()
	if r.services[sk] == nil {
		r.services[sk] = make(map[string]*model.ServiceMetaInfo)
	}
	r.services[sk][meta.ServiceNodeKey()] = meta.Clone()
	r.cache.Clear(sk)
	return nil
}

func (r *MemoryRegistry) UnRegister(meta *model.ServiceMetaInfo) error {
	if meta == nil {
		return nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	sk := meta.ServiceKey()
	if nodes, ok := r.services[sk]; ok {
		delete(nodes, meta.ServiceNodeKey())
		if len(nodes) == 0 {
			delete(r.services, sk)
		}
	}
	r.cache.Clear(sk)
	return nil
}

func (r *MemoryRegistry) ServiceDiscovery(serviceKey string) ([]*model.ServiceMetaInfo, error) {
	if cached, ok := r.cache.Read(serviceKey); ok {
		return cached, nil
	}
	r.mu.RLock()
	nodes := r.services[serviceKey]
	out := make([]*model.ServiceMetaInfo, 0, len(nodes))
	for _, meta := range nodes {
		out = append(out, meta.Clone())
	}
	r.mu.RUnlock()
	r.cache.Write(serviceKey, out)
	return out, nil
}

func (r *MemoryRegistry) HeartBeat() {}

func (r *MemoryRegistry) Watch(_ string) {}

func (r *MemoryRegistry) Destroy() error {
	r.mu.Lock()
	r.closed = true
	r.services = make(map[string]map[string]*model.ServiceMetaInfo)
	r.mu.Unlock()
	r.cache.ClearAll()
	return nil
}

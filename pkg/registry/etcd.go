package registry

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"

	"go-rpc-neo/pkg/config"
	"go-rpc-neo/pkg/model"
)

const (
	etcdRootPath       = "/rpc/"
	etcdLeaseTTLSec    = 30
	etcdHeartbeatEvery = 10 * time.Second
)

// EtcdRegistry 基于 Etcd v3 的服务注册与发现实现：
// - 使用 `/rpc/<serviceKey>/<host>:<port>` 键路径及 JSON 载荷格式存储实例元数据；
// - 支持 30s Lease 租约与 10s 定时续期心跳；
// - 注销时先移出续期集合再同步删除，避免冷静期内被心跳复活；
// - 消费端按前缀监听 PUT/DELETE 事件自动失效本地缓存。
type EtcdRegistry struct {
	client     *clientv3.Client
	opTimeout  time.Duration
	cache      *ServiceCache
	destroyed  atomic.Bool
	regMu      sync.Mutex
	localNodes map[string]*model.ServiceMetaInfo
	pendingDel map[string]struct{}

	watchMu      sync.Mutex
	watchingKeys map[string]context.CancelFunc

	hbMu     sync.Mutex
	hbStopCh chan struct{}
	hbDoneCh chan struct{}
}

func NewEtcdRegistry() *EtcdRegistry {
	return &EtcdRegistry{
		cache:        NewServiceCache(),
		localNodes:   make(map[string]*model.ServiceMetaInfo),
		pendingDel:   make(map[string]struct{}),
		watchingKeys: make(map[string]context.CancelFunc),
		opTimeout:    5 * time.Second,
	}
}

func (r *EtcdRegistry) Init(cfg config.RegistryConfig) error {
	endpoints := parseEtcdEndpoints(cfg.Address)
	dialTimeout := time.Duration(cfg.Timeout) * time.Millisecond
	if dialTimeout <= 0 {
		dialTimeout = 10 * time.Second
	}
	cli, err := clientv3.New(clientv3.Config{
		Endpoints:   endpoints,
		DialTimeout: dialTimeout,
		Username:    cfg.Username,
		Password:    cfg.Password,
	})
	if err != nil {
		return fmt.Errorf("初始化 Etcd 客户端失败: %w", err)
	}
	r.client = cli
	r.opTimeout = dialTimeout
	r.destroyed.Store(false)
	r.HeartBeat()
	return nil
}

func parseEtcdEndpoints(raw string) []string {
	if strings.TrimSpace(raw) == "" {
		return []string{"http://127.0.0.1:2379"}
	}
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if s := strings.TrimSpace(p); s != "" {
			out = append(out, s)
		}
	}
	if len(out) == 0 {
		return []string{"http://127.0.0.1:2379"}
	}
	return out
}

func (r *EtcdRegistry) Register(meta *model.ServiceMetaInfo) error {
	if r.destroyed.Load() {
		return fmt.Errorf("Etcd 注册中心已销毁")
	}
	if r.client == nil {
		return fmt.Errorf("Etcd 客户端未初始化")
	}
	if meta == nil {
		return fmt.Errorf("serviceMetaInfo 不能为空")
	}

	r.regMu.Lock()
	defer r.regMu.Unlock()

	return r.putWithLeaseLocked(meta)
}

func (r *EtcdRegistry) putWithLeaseLocked(meta *model.ServiceMetaInfo) error {
	ctx, cancel := context.WithTimeout(context.Background(), r.opTimeout)
	defer cancel()

	leaseResp, err := r.client.Grant(ctx, etcdLeaseTTLSec)
	if err != nil {
		return fmt.Errorf("Etcd 申请租约失败: %w", err)
	}
	registerKey := etcdRootPath + meta.ServiceNodeKey()
	payload, err := json.Marshal(meta)
	if err != nil {
		return fmt.Errorf("序列化服务元数据失败: %w", err)
	}
	if _, err := r.client.Put(ctx, registerKey, string(payload), clientv3.WithLease(leaseResp.ID)); err != nil {
		return fmt.Errorf("Etcd 写入注册节点失败: %w", err)
	}
	r.localNodes[registerKey] = meta.Clone()
	delete(r.pendingDel, registerKey)
	return nil
}

func (r *EtcdRegistry) UnRegister(meta *model.ServiceMetaInfo) error {
	if meta == nil {
		return nil
	}
	registerKey := etcdRootPath + meta.ServiceNodeKey()
	r.regMu.Lock()
	defer r.regMu.Unlock()

	// 先移出续期集合，再执行删除，防止冷静期内被心跳重新写入
	delete(r.localNodes, registerKey)
	if r.client == nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), r.opTimeout)
	defer cancel()
	if _, err := r.client.Delete(ctx, registerKey); err != nil {
		r.pendingDel[registerKey] = struct{}{}
		return fmt.Errorf("Etcd 删除节点 %s 失败: %w", registerKey, err)
	}
	delete(r.pendingDel, registerKey)
	return nil
}

func (r *EtcdRegistry) ServiceDiscovery(serviceKey string) ([]*model.ServiceMetaInfo, error) {
	if cached, ok := r.cache.Read(serviceKey); ok {
		return cached, nil
	}
	if r.client == nil {
		return nil, fmt.Errorf("Etcd 客户端未初始化")
	}
	searchPrefix := etcdRootPath + serviceKey + "/"
	ctx, cancel := context.WithTimeout(context.Background(), r.opTimeout)
	defer cancel()

	resp, err := r.client.Get(ctx, searchPrefix, clientv3.WithPrefix())
	if err != nil {
		return nil, fmt.Errorf("Etcd 前缀发现服务失败 (%s): %w", serviceKey, err)
	}
	list := make([]*model.ServiceMetaInfo, 0, len(resp.Kvs))
	for _, kv := range resp.Kvs {
		meta := &model.ServiceMetaInfo{}
		if err := json.Unmarshal(kv.Value, meta); err != nil {
			continue
		}
		list = append(list, meta)
	}
	r.Watch(serviceKey)
	r.cache.Write(serviceKey, list)
	return list, nil
}

func (r *EtcdRegistry) HeartBeat() {
	r.hbMu.Lock()
	if r.hbStopCh != nil {
		r.hbMu.Unlock()
		return
	}
	stopCh := make(chan struct{})
	doneCh := make(chan struct{})
	r.hbStopCh = stopCh
	r.hbDoneCh = doneCh
	r.hbMu.Unlock()

	go func() {
		defer close(doneCh)
		ticker := time.NewTicker(etcdHeartbeatEvery)
		defer ticker.Stop()

		for {
			select {
			case <-stopCh:
				return
			case <-ticker.C:
				if r.destroyed.Load() {
					return
				}
				r.renewAll()
			}
		}
	}()
}

func (r *EtcdRegistry) renewAll() {
	r.regMu.Lock()
	keys := make([]string, 0, len(r.localNodes))
	for k := range r.localNodes {
		keys = append(keys, k)
	}
	r.regMu.Unlock()

	for _, key := range keys {
		r.regMu.Lock()
		meta, stillActive := r.localNodes[key]
		if !stillActive || r.destroyed.Load() || r.client == nil {
			r.regMu.Unlock()
			continue
		}
		_ = r.putWithLeaseLocked(meta)
		r.regMu.Unlock()
	}
}

// Watch 监听指定 serviceKey 下的前缀变化，任何 PUT/DELETE 均立即失效本地缓存。
func (r *EtcdRegistry) Watch(serviceKey string) {
	if r.client == nil || r.destroyed.Load() {
		return
	}
	prefix := etcdRootPath + serviceKey + "/"

	r.watchMu.Lock()
	if _, exists := r.watchingKeys[prefix]; exists {
		r.watchMu.Unlock()
		return
	}
	ctx, cancel := context.WithCancel(context.Background())
	r.watchingKeys[prefix] = cancel
	r.watchMu.Unlock()

	watchCh := r.client.Watch(ctx, prefix, clientv3.WithPrefix())
	go func() {
		for resp := range watchCh {
			if len(resp.Events) > 0 {
				r.cache.Clear(serviceKey)
			}
		}
	}()
}

func (r *EtcdRegistry) Destroy() error {
	if !r.destroyed.CompareAndSwap(false, true) {
		return nil
	}

	r.hbMu.Lock()
	stopCh := r.hbStopCh
	doneCh := r.hbDoneCh
	r.hbStopCh = nil
	r.hbDoneCh = nil
	r.hbMu.Unlock()
	if stopCh != nil {
		close(stopCh)
		<-doneCh
	}

	r.regMu.Lock()
	keysToDelete := make(map[string]struct{}, len(r.localNodes)+len(r.pendingDel))
	for k := range r.localNodes {
		keysToDelete[k] = struct{}{}
	}
	for k := range r.pendingDel {
		keysToDelete[k] = struct{}{}
	}
	if r.client != nil {
		for k := range keysToDelete {
			ctx, cancel := context.WithTimeout(context.Background(), r.opTimeout)
			_, _ = r.client.Delete(ctx, k)
			cancel()
		}
	}
	r.localNodes = make(map[string]*model.ServiceMetaInfo)
	r.pendingDel = make(map[string]struct{})
	r.regMu.Unlock()

	r.watchMu.Lock()
	for _, cancel := range r.watchingKeys {
		cancel()
	}
	r.watchingKeys = make(map[string]context.CancelFunc)
	r.watchMu.Unlock()

	r.cache.ClearAll()

	var closeErr error
	if r.client != nil {
		closeErr = r.client.Close()
		r.client = nil
	}
	return closeErr
}

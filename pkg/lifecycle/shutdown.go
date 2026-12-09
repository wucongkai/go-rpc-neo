package lifecycle

import (
	"fmt"
	"os"
	"os/signal"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"go-rpc-neo/pkg/config"
	"go-rpc-neo/pkg/model"
)

// Phase 优雅下线四阶段状态。
type Phase string

const (
	PhaseRunning           Phase = "RUNNING"
	PhaseDeregistering     Phase = "DEREGISTERING"
	PhaseQuietPeriod       Phase = "QUIET_PERIOD"
	PhaseDraining          Phase = "DRAINING"
	PhaseStoppingResources Phase = "STOPPING_RESOURCES"
	PhaseTerminated        Phase = "TERMINATED"
)

// DeregisterableRegistry 优雅下线需要操作的注册中心最小接口。
type DeregisterableRegistry interface {
	UnRegister(meta *model.ServiceMetaInfo) error
	Destroy() error
}

// DrainableServer 优雅下线需要操作的 TCP 服务端最小接口。
type DrainableServer interface {
	BeginDraining()
	AwaitInFlightRequests(timeout time.Duration) bool
	InFlightRequestCount() int64
	Stop(timeout time.Duration) bool
}

// StoppableWatcher 优雅下线阶段 1 需要停止的配置监听接口。
type StoppableWatcher interface {
	Stop()
}

// ShutdownReport 四阶段优雅下线执行报告。
type ShutdownReport struct {
	Drained         bool
	ResourcesClosed bool
	DurationMillis  int64
	Errors          []string
}

func (r *ShutdownReport) Successful() bool {
	return r != nil && r.Drained && r.ResourcesClosed && len(r.Errors) == 0
}

// ProviderShutdownManager 提供者四阶段优雅下线协调器：
// 1. 摘流（停止配置监听、同步从注册中心注销本进程实例）
// 2. 冷静期（保持正常服务，等待注册中心推送与消费者本地缓存收敛）
// 3. 排空（停止执行新请求并返回 SERVER_DRAINING，等待在途请求完成并写出响应）
// 4. 关闭资源（关闭监听端口、复用长连接、注册中心客户端与心跳）
type ProviderShutdownManager struct {
	mu                 sync.RWMutex
	registeredServices map[string]*model.ServiceMetaInfo
	registry           DeregisterableRegistry
	server             DrainableServer
	watcher            StoppableWatcher
	phase              Phase
	report             *ShutdownReport

	shutdownStarted atomic.Bool
	finishedCh      chan struct{}
	hookInstalled   atomic.Bool
	sleepFn         func(time.Duration)
}

func NewProviderShutdownManager() *ProviderShutdownManager {
	return &ProviderShutdownManager{
		registeredServices: make(map[string]*model.ServiceMetaInfo),
		phase:              PhaseRunning,
		finishedCh:         make(chan struct{}),
		sleepFn:            time.Sleep,
	}
}

var defaultShutdownManager = NewProviderShutdownManager()

func DefaultShutdownManager() *ProviderShutdownManager {
	return defaultShutdownManager
}

func (m *ProviderShutdownManager) SetRegistry(reg DeregisterableRegistry) {
	m.mu.Lock()
	m.registry = reg
	m.mu.Unlock()
}

func (m *ProviderShutdownManager) SetServer(srv DrainableServer) {
	m.mu.Lock()
	m.server = srv
	m.mu.Unlock()
}

func (m *ProviderShutdownManager) SetConfigWatcher(w StoppableWatcher) {
	m.mu.Lock()
	m.watcher = w
	m.mu.Unlock()
}

func (m *ProviderShutdownManager) TrackRegisteredService(meta *model.ServiceMetaInfo) {
	if meta == nil {
		return
	}
	m.mu.Lock()
	m.registeredServices[meta.ServiceNodeKey()] = meta.Clone()
	m.mu.Unlock()
}

func (m *ProviderShutdownManager) UntrackRegisteredService(meta *model.ServiceMetaInfo) {
	if meta == nil {
		return
	}
	m.mu.Lock()
	delete(m.registeredServices, meta.ServiceNodeKey())
	m.mu.Unlock()
}

func (m *ProviderShutdownManager) TrackedServiceCount() int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return len(m.registeredServices)
}

func (m *ProviderShutdownManager) Phase() Phase {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.phase
}

func (m *ProviderShutdownManager) setPhase(p Phase) {
	m.mu.Lock()
	m.phase = p
	m.mu.Unlock()
}

// InstallSignalHook 安装 SIGINT/SIGTERM 信号监听，触发四阶段优雅下线。
func (m *ProviderShutdownManager) InstallSignalHook(onComplete func(*ShutdownReport)) {
	if !m.hookInstalled.CompareAndSwap(false, true) {
		return
	}
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		<-sigCh
		signal.Stop(sigCh)
		report := m.Shutdown()
		if onComplete != nil {
			onComplete(report)
		}
	}()
}

// Shutdown 使用当前全局配置执行四阶段优雅下线。
func (m *ProviderShutdownManager) Shutdown() *ShutdownReport {
	cfg := config.Get()
	m.mu.RLock()
	hasResources := m.server != nil || len(m.registeredServices) > 0
	m.mu.RUnlock()

	graceful := cfg.GracefulShutdownEnabled && hasResources
	var quiet, drain time.Duration
	if graceful {
		quiet = time.Duration(cfg.GracefulShutdownQuietPeriodMillis) * time.Millisecond
		drain = time.Duration(cfg.GracefulShutdownDrainTimeoutMillis) * time.Millisecond
	}
	resourceTimeout := time.Duration(cfg.GracefulShutdownResourceTimeoutMillis) * time.Millisecond
	return m.ShutdownWithTimeouts(quiet, drain, resourceTimeout)
}

// ShutdownWithTimeouts 按指定阶段超时执行幂等四阶段优雅下线。
func (m *ProviderShutdownManager) ShutdownWithTimeouts(quietPeriod, drainTimeout, resourceTimeout time.Duration) *ShutdownReport {
	if !m.shutdownStarted.CompareAndSwap(false, true) {
		<-m.finishedCh
		m.mu.RLock()
		defer m.mu.RUnlock()
		return m.report
	}

	startedAt := time.Now()
	var errorsList []string
	drained := true
	resourcesClosed := true

	defer func() {
		m.mu.Lock()
		m.phase = PhaseTerminated
		m.report = &ShutdownReport{
			Drained:         drained,
			ResourcesClosed: resourcesClosed,
			DurationMillis:  time.Since(startedAt).Milliseconds(),
			Errors:          errorsList,
		}
		m.mu.Unlock()
		close(m.finishedCh)
	}()

	// 阶段 1/4：摘流 —— 停止配置监听并注销本进程发布的全部实例
	m.setPhase(PhaseDeregistering)
	m.mu.RLock()
	watcher := m.watcher
	reg := m.registry
	srv := m.server
	services := make([]*model.ServiceMetaInfo, 0, len(m.registeredServices))
	for _, svc := range m.registeredServices {
		services = append(services, svc.Clone())
	}
	m.mu.RUnlock()

	if watcher != nil {
		watcher.Stop()
	}
	if reg != nil {
		for _, svc := range services {
			if err := reg.UnRegister(svc); err != nil {
				errorsList = append(errorsList, fmt.Sprintf("注销服务失败 %s: %v", svc.ServiceNodeKey(), err))
			} else {
				m.UntrackRegisteredService(svc)
			}
		}
	}

	// 阶段 2/4：冷静期 —— 继续处理正常流量，等待注册中心通知和消费者缓存收敛
	m.setPhase(PhaseQuietPeriod)
	if quietPeriod > 0 && m.sleepFn != nil {
		m.sleepFn(quietPeriod)
	}

	// 阶段 3/4：排空 —— 旧连接上的新请求返回 SERVER_DRAINING，等待在途请求完成
	m.setPhase(PhaseDraining)
	if srv != nil {
		srv.BeginDraining()
		if drainTimeout < 0 {
			drainTimeout = 0
		}
		drained = srv.AwaitInFlightRequests(drainTimeout)
		if !drained {
			errorsList = append(errorsList, fmt.Sprintf("等待在途请求超时, remaining=%d", srv.InFlightRequestCount()))
		}
	}

	// 阶段 4/4：关闭资源 —— 无论前面阶段是否出错都尽力关闭 TCP 资源与注册中心
	m.setPhase(PhaseStoppingResources)
	if resourceTimeout <= 0 {
		resourceTimeout = time.Second
	}
	if srv != nil {
		if !srv.Stop(resourceTimeout) {
			resourcesClosed = false
			errorsList = append(errorsList, "关闭 TCP 监听或复用连接超时")
		}
	}
	if reg != nil {
		if err := reg.Destroy(); err != nil {
			resourcesClosed = false
			errorsList = append(errorsList, fmt.Sprintf("关闭注册中心客户端失败: %v", err))
		}
	}

	m.mu.RLock()
	defer m.mu.RUnlock()
	return &ShutdownReport{
		Drained:         drained,
		ResourcesClosed: resourcesClosed,
		DurationMillis:  time.Since(startedAt).Milliseconds(),
		Errors:          errorsList,
	}
}

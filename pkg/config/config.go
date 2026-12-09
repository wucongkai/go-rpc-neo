package config

import (
	"bufio"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// RegistryConfig 注册中心配置。
type RegistryConfig struct {
	Registry  string `json:"registry"`
	Address   string `json:"address"`
	Username  string `json:"username,omitempty"`
	Password  string `json:"password,omitempty"`
	Namespace string `json:"namespace,omitempty"`
	Group     string `json:"group,omitempty"`
	Timeout   int64  `json:"timeout"` // 毫秒
}

// RpcConfig RPC 框架全局配置。
type RpcConfig struct {
	Name       string `json:"name"`
	Version    string `json:"version"`
	ServerHost string `json:"serverHost"`
	ServerPort int    `json:"serverPort"`

	RegistryConfig RegistryConfig `json:"registryConfig"`
	Mock           bool           `json:"mock"`

	// V1 序列化与能力协商配置
	Serializer                string   `json:"serializer"`
	SupportedSerializers      []string `json:"supportedSerializers"`
	SupportedProtocolVersions []byte   `json:"supportedProtocolVersions"`

	// 超时配置
	RequestTimeoutMillis     int64 `json:"requestTimeoutMillis"`
	NegotiationTimeoutMillis int64 `json:"negotiationTimeoutMillis"`

	// 连接级写队列水位背压配置
	IoBackpressureEnabled              bool `json:"ioBackpressureEnabled"`
	ClientWriteQueueHighWaterMarkBytes int  `json:"clientWriteQueueHighWaterMarkBytes"`
	ServerWriteQueueHighWaterMarkBytes int  `json:"serverWriteQueueHighWaterMarkBytes"`

	// 四阶段优雅下线配置
	GracefulShutdownEnabled               bool  `json:"gracefulShutdownEnabled"`
	GracefulShutdownQuietPeriodMillis     int64 `json:"gracefulShutdownQuietPeriodMillis"`
	GracefulShutdownDrainTimeoutMillis    int64 `json:"gracefulShutdownDrainTimeoutMillis"`
	GracefulShutdownResourceTimeoutMillis int64 `json:"gracefulShutdownResourceTimeoutMillis"`

	// 令牌桶限流配置
	ClientRateLimitEnabled         bool    `json:"clientRateLimitEnabled"`
	ClientRateLimitCapacity        int64   `json:"clientRateLimitCapacity"`
	ClientRateLimitTokensPerSecond float64 `json:"clientRateLimitTokensPerSecond"`
	ServerRateLimitEnabled         bool    `json:"serverRateLimitEnabled"`
	ServerRateLimitCapacity        int64   `json:"serverRateLimitCapacity"`
	ServerRateLimitTokensPerSecond float64 `json:"serverRateLimitTokensPerSecond"`

	// 实例级熔断器配置
	CircuitBreakerEnabled                bool    `json:"circuitBreakerEnabled"`
	CircuitBreakerWindowSize             int     `json:"circuitBreakerWindowSize"`
	CircuitBreakerMinimumCalls           int     `json:"circuitBreakerMinimumCalls"`
	CircuitBreakerFailureRateThreshold   float64 `json:"circuitBreakerFailureRateThreshold"`
	CircuitBreakerOpenDurationMillis     int64   `json:"circuitBreakerOpenDurationMillis"`
	CircuitBreakerHalfOpenPermittedCalls int     `json:"circuitBreakerHalfOpenPermittedCalls"`

	// 策略配置
	LoadBalancer     string `json:"loadBalancer"`
	RetryStrategy    string `json:"retryStrategy"`
	TolerantStrategy string `json:"tolerantStrategy"`
}

// DefaultConfig 返回 RPC 框架默认配置。
func DefaultConfig() *RpcConfig {
	return &RpcConfig{
		Name:       "go-rpc-neo",
		Version:    "2.0",
		ServerHost: "127.0.0.1",
		ServerPort: 8087,
		RegistryConfig: RegistryConfig{
			Registry: "local",
			Address:  "http://127.0.0.1:2379",
			Timeout:  10000,
		},
		Mock:                                  false,
		Serializer:                            "msgpack",
		SupportedSerializers:                  []string{"msgpack", "json", "gob", "cbor"},
		SupportedProtocolVersions:             []byte{1},
		RequestTimeoutMillis:                  5000,
		NegotiationTimeoutMillis:              3000,
		IoBackpressureEnabled:                 true,
		ClientWriteQueueHighWaterMarkBytes:    1024 * 1024,
		ServerWriteQueueHighWaterMarkBytes:    1024 * 1024,
		GracefulShutdownEnabled:               true,
		GracefulShutdownQuietPeriodMillis:     3000,
		GracefulShutdownDrainTimeoutMillis:    15000,
		GracefulShutdownResourceTimeoutMillis: 5000,
		ClientRateLimitEnabled:                true,
		ClientRateLimitCapacity:               1000,
		ClientRateLimitTokensPerSecond:        1000,
		ServerRateLimitEnabled:                true,
		ServerRateLimitCapacity:               1000,
		ServerRateLimitTokensPerSecond:        1000,
		CircuitBreakerEnabled:                 true,
		CircuitBreakerWindowSize:              20,
		CircuitBreakerMinimumCalls:            10,
		CircuitBreakerFailureRateThreshold:    50,
		CircuitBreakerOpenDurationMillis:      10000,
		CircuitBreakerHalfOpenPermittedCalls:  1,
		LoadBalancer:                          "roundRobin",
		RetryStrategy:                         "no",
		TolerantStrategy:                      "failFast",
	}
}

// Clone 深拷贝配置快照，确保热路径只读不可变。
func (c *RpcConfig) Clone() *RpcConfig {
	if c == nil {
		return DefaultConfig()
	}
	cp := *c
	cp.SupportedSerializers = append([]string(nil), c.SupportedSerializers...)
	cp.SupportedProtocolVersions = append([]byte(nil), c.SupportedProtocolVersions...)
	return &cp
}

// 全局原子配置快照：请求热路径仅做无锁原子指针加载，不重复解析文件。
var globalConfig atomic.Pointer[RpcConfig]

func init() {
	globalConfig.Store(DefaultConfig())
}

// Get 返回当前不可变配置快照（热路径零锁）。
func Get() *RpcConfig {
	cfg := globalConfig.Load()
	if cfg == nil {
		cfg = DefaultConfig()
		globalConfig.Store(cfg)
	}
	return cfg
}

// Set 原子发布新的配置快照。
func Set(cfg *RpcConfig) {
	if cfg == nil {
		return
	}
	globalConfig.Store(cfg.Clone())
}

// LoadFile 支持加载 .json 或 .properties（支持 rpc.* 前缀配置）。
func LoadFile(path string) (*RpcConfig, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	cfg := DefaultConfig()
	ext := strings.ToLower(filepath.Ext(path))
	if ext == ".properties" {
		if err := parseProperties(string(data), cfg); err != nil {
			return nil, err
		}
		return cfg, nil
	}
	if err := json.Unmarshal(data, cfg); err != nil {
		return nil, fmt.Errorf("解析 JSON 配置失败: %w", err)
	}
	return cfg, nil
}

func parseProperties(content string, cfg *RpcConfig) error {
	scanner := bufio.NewScanner(strings.NewReader(content))
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" || strings.HasPrefix(line, "#") || strings.HasPrefix(line, "!") {
			continue
		}
		sep := strings.IndexAny(line, "=:")
		if sep <= 0 {
			continue
		}
		key := strings.TrimSpace(line[:sep])
		val := strings.TrimSpace(line[sep+1:])
		key = strings.TrimPrefix(key, "rpc.")
		switch key {
		case "name":
			cfg.Name = val
		case "version":
			cfg.Version = val
		case "serverHost":
			cfg.ServerHost = val
		case "serverPort":
			if v, err := strconv.Atoi(val); err == nil {
				cfg.ServerPort = v
			}
		case "mock":
			if v, err := strconv.ParseBool(val); err == nil {
				cfg.Mock = v
			}
		case "serializer":
			cfg.Serializer = val
		case "supportedSerializers":
			cfg.SupportedSerializers = splitStrings(val)
		case "supportedProtocolVersions":
			cfg.SupportedProtocolVersions = splitBytes(val)
		case "requestTimeoutMillis":
			if v, err := strconv.ParseInt(val, 10, 64); err == nil {
				cfg.RequestTimeoutMillis = v
			}
		case "negotiationTimeoutMillis":
			if v, err := strconv.ParseInt(val, 10, 64); err == nil {
				cfg.NegotiationTimeoutMillis = v
			}
		case "ioBackpressureEnabled":
			if v, err := strconv.ParseBool(val); err == nil {
				cfg.IoBackpressureEnabled = v
			}
		case "clientWriteQueueHighWaterMarkBytes":
			if v, err := strconv.Atoi(val); err == nil {
				cfg.ClientWriteQueueHighWaterMarkBytes = v
			}
		case "serverWriteQueueHighWaterMarkBytes":
			if v, err := strconv.Atoi(val); err == nil {
				cfg.ServerWriteQueueHighWaterMarkBytes = v
			}
		case "gracefulShutdownEnabled":
			if v, err := strconv.ParseBool(val); err == nil {
				cfg.GracefulShutdownEnabled = v
			}
		case "gracefulShutdownQuietPeriodMillis":
			if v, err := strconv.ParseInt(val, 10, 64); err == nil {
				cfg.GracefulShutdownQuietPeriodMillis = v
			}
		case "gracefulShutdownDrainTimeoutMillis":
			if v, err := strconv.ParseInt(val, 10, 64); err == nil {
				cfg.GracefulShutdownDrainTimeoutMillis = v
			}
		case "gracefulShutdownResourceTimeoutMillis":
			if v, err := strconv.ParseInt(val, 10, 64); err == nil {
				cfg.GracefulShutdownResourceTimeoutMillis = v
			}
		case "clientRateLimitEnabled":
			if v, err := strconv.ParseBool(val); err == nil {
				cfg.ClientRateLimitEnabled = v
			}
		case "clientRateLimitCapacity":
			if v, err := strconv.ParseInt(val, 10, 64); err == nil {
				cfg.ClientRateLimitCapacity = v
			}
		case "clientRateLimitTokensPerSecond":
			if v, err := strconv.ParseFloat(val, 64); err == nil {
				cfg.ClientRateLimitTokensPerSecond = v
			}
		case "serverRateLimitEnabled":
			if v, err := strconv.ParseBool(val); err == nil {
				cfg.ServerRateLimitEnabled = v
			}
		case "serverRateLimitCapacity":
			if v, err := strconv.ParseInt(val, 10, 64); err == nil {
				cfg.ServerRateLimitCapacity = v
			}
		case "serverRateLimitTokensPerSecond":
			if v, err := strconv.ParseFloat(val, 64); err == nil {
				cfg.ServerRateLimitTokensPerSecond = v
			}
		case "circuitBreakerEnabled":
			if v, err := strconv.ParseBool(val); err == nil {
				cfg.CircuitBreakerEnabled = v
			}
		case "circuitBreakerWindowSize":
			if v, err := strconv.Atoi(val); err == nil {
				cfg.CircuitBreakerWindowSize = v
			}
		case "circuitBreakerMinimumCalls":
			if v, err := strconv.Atoi(val); err == nil {
				cfg.CircuitBreakerMinimumCalls = v
			}
		case "circuitBreakerFailureRateThreshold":
			if v, err := strconv.ParseFloat(val, 64); err == nil {
				cfg.CircuitBreakerFailureRateThreshold = v
			}
		case "circuitBreakerOpenDurationMillis":
			if v, err := strconv.ParseInt(val, 10, 64); err == nil {
				cfg.CircuitBreakerOpenDurationMillis = v
			}
		case "circuitBreakerHalfOpenPermittedCalls":
			if v, err := strconv.Atoi(val); err == nil {
				cfg.CircuitBreakerHalfOpenPermittedCalls = v
			}
		case "loadBalancer":
			cfg.LoadBalancer = val
		case "retryStrategy":
			cfg.RetryStrategy = val
		case "tolerantStrategy":
			cfg.TolerantStrategy = val
		case "registryConfig.registry":
			cfg.RegistryConfig.Registry = val
		case "registryConfig.address":
			cfg.RegistryConfig.Address = val
		case "registryConfig.username":
			cfg.RegistryConfig.Username = val
		case "registryConfig.password":
			cfg.RegistryConfig.Password = val
		case "registryConfig.namespace":
			cfg.RegistryConfig.Namespace = val
		case "registryConfig.group":
			cfg.RegistryConfig.Group = val
		case "registryConfig.timeout":
			if v, err := strconv.ParseInt(val, 10, 64); err == nil {
				cfg.RegistryConfig.Timeout = v
			}
		}
	}
	return scanner.Err()
}

func splitStrings(val string) []string {
	parts := strings.Split(val, ",")
	res := make([]string, 0, len(parts))
	for _, p := range parts {
		if s := strings.TrimSpace(p); s != "" {
			res = append(res, s)
		}
	}
	return res
}

func splitBytes(val string) []byte {
	parts := strings.Split(val, ",")
	res := make([]byte, 0, len(parts))
	for _, p := range parts {
		if n, err := strconv.ParseInt(strings.TrimSpace(p), 10, 8); err == nil {
			res = append(res, byte(n))
		}
	}
	return res
}

// ChangeCallback 在配置文件变化时被调用，便于热更新连接池、限流器、熔断器或重新注册。
type ChangeCallback func(oldCfg, newCfg *RpcConfig)

// Watcher 定期检查配置文件变更并原子发布新快照。
type Watcher struct {
	path     string
	interval time.Duration
	mu       sync.Mutex
	started  bool
	stopCh   chan struct{}
	doneCh   chan struct{}
	onChange ChangeCallback
}

func NewWatcher(path string, interval time.Duration, onChange ChangeCallback) *Watcher {
	if interval <= 0 {
		interval = time.Second
	}
	return &Watcher{
		path:     path,
		interval: interval,
		onChange: onChange,
	}
}

func (w *Watcher) Start() {
	w.mu.Lock()
	if w.started {
		w.mu.Unlock()
		return
	}
	w.started = true
	w.stopCh = make(chan struct{})
	w.doneCh = make(chan struct{})
	stopCh := w.stopCh
	doneCh := w.doneCh
	w.mu.Unlock()

	go func() {
		defer close(doneCh)
		ticker := time.NewTicker(w.interval)
		defer ticker.Stop()

		var lastMod time.Time
		if info, err := os.Stat(w.path); err == nil {
			lastMod = info.ModTime()
		}
		last := Get()

		for {
			select {
			case <-stopCh:
				return
			case <-ticker.C:
				info, err := os.Stat(w.path)
				if err != nil {
					continue
				}
				if !info.ModTime().After(lastMod) {
					continue
				}
				latest, err := LoadFile(w.path)
				if err != nil {
					continue
				}
				lastMod = info.ModTime()
				old := last
				Set(latest)
				last = latest
				if w.onChange != nil {
					w.onChange(old, latest)
				}
			}
		}
	}()
}

// Stop 优雅停止配置监听线程，避免下线摘流后被重新注册。
func (w *Watcher) Stop() {
	w.mu.Lock()
	if !w.started {
		w.mu.Unlock()
		return
	}
	w.started = false
	close(w.stopCh)
	doneCh := w.doneCh
	w.mu.Unlock()
	<-doneCh
}

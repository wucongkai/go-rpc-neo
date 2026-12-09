package loadbalance

import (
	"fmt"
	"hash/fnv"
	"math/rand/v2"
	"sort"
	"sync/atomic"

	"go-rpc-neo/pkg/model"
	"go-rpc-neo/pkg/spi"
)

const (
	KeyRoundRobin     = "roundRobin"
	KeyRandom         = "random"
	KeyConsistentHash = "consistentHash"
)

// LoadBalancer 负载均衡器接口。
type LoadBalancer interface {
	Select(requestParams map[string]string, candidates []*model.ServiceMetaInfo) *model.ServiceMetaInfo
}

// Registry 负载均衡器 SPI 注册表。
var Registry = spi.NewRegistry[LoadBalancer]("LoadBalancer")

func init() {
	Registry.RegisterBuiltin(KeyRoundRobin, func() LoadBalancer { return &RoundRobinLoadBalancer{} })
	Registry.RegisterBuiltin(KeyRandom, func() LoadBalancer { return &RandomLoadBalancer{} })
	Registry.RegisterBuiltin(KeyConsistentHash, func() LoadBalancer { return &ConsistentHashLoadBalancer{VirtualNodes: 5} })
}

func Get(name string) (LoadBalancer, error) {
	return Registry.Get(name)
}

// RoundRobinLoadBalancer 无锁原子递增轮询。
type RoundRobinLoadBalancer struct {
	counter atomic.Uint64
}

func (lb *RoundRobinLoadBalancer) Select(_ map[string]string, candidates []*model.ServiceMetaInfo) *model.ServiceMetaInfo {
	n := len(candidates)
	if n == 0 {
		return nil
	}
	if n == 1 {
		return candidates[0]
	}
	idx := (lb.counter.Add(1) - 1) % uint64(n)
	return candidates[idx]
}

// RandomLoadBalancer 随机选择。
type RandomLoadBalancer struct{}

func (lb *RandomLoadBalancer) Select(_ map[string]string, candidates []*model.ServiceMetaInfo) *model.ServiceMetaInfo {
	n := len(candidates)
	if n == 0 {
		return nil
	}
	if n == 1 {
		return candidates[0]
	}
	return candidates[rand.IntN(n)]
}

// ConsistentHashLoadBalancer 一致性哈希（每次基于当前健康候选集合建环，避免下线/熔断节点残留）。
type ConsistentHashLoadBalancer struct {
	VirtualNodes int
}

type ringEntry struct {
	hash uint32
	meta *model.ServiceMetaInfo
}

func (lb *ConsistentHashLoadBalancer) Select(requestParams map[string]string, candidates []*model.ServiceMetaInfo) *model.ServiceMetaInfo {
	if len(candidates) == 0 {
		return nil
	}
	vnodes := lb.VirtualNodes
	if vnodes <= 0 {
		vnodes = 5
	}
	ring := make([]ringEntry, 0, len(candidates)*vnodes)
	for _, meta := range candidates {
		baseKey := meta.ServiceNodeKey()
		for i := 0; i < vnodes; i++ {
			h := fnvHash(fmt.Sprintf("%s#%d", baseKey, i))
			ring = append(ring, ringEntry{hash: h, meta: meta})
		}
	}
	sort.Slice(ring, func(i, j int) bool {
		return ring[i].hash < ring[j].hash
	})

	reqHash := hashParams(requestParams)
	idx := sort.Search(len(ring), func(i int) bool {
		return ring[i].hash >= reqHash
	})
	if idx == len(ring) {
		idx = 0
	}
	return ring[idx].meta
}

func hashParams(params map[string]string) uint32 {
	if len(params) == 0 {
		return fnvHash("")
	}
	keys := make([]string, 0, len(params))
	for k := range params {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	h := fnv.New32a()
	for _, k := range keys {
		_, _ = h.Write([]byte(k))
		_, _ = h.Write([]byte("="))
		_, _ = h.Write([]byte(params[k]))
		_, _ = h.Write([]byte(";"))
	}
	return h.Sum32()
}

func fnvHash(s string) uint32 {
	h := fnv.New32a()
	_, _ = h.Write([]byte(s))
	return h.Sum32()
}

package spi

import (
	"fmt"
	"strings"
	"sync"
)

// Registry 支持内置（builtin）和自定义（custom）双层注册与并发安全单例缓存的 SPI 容器。
// 自定义层同名 key 会覆盖内置层。
type Registry[T any] struct {
	name      string
	mu        sync.RWMutex
	builtin   map[string]func() T
	custom    map[string]func() T
	instances map[string]T
}

func NewRegistry[T any](name string) *Registry[T] {
	return &Registry[T]{
		name:      name,
		builtin:   make(map[string]func() T),
		custom:    make(map[string]func() T),
		instances: make(map[string]T),
	}
}

func normalizeKey(key string) string {
	return strings.TrimSpace(strings.ToLower(key))
}

// RegisterBuiltin 注册内置扩展实现。
func (r *Registry[T]) RegisterBuiltin(key string, factory func() T) {
	k := normalizeKey(key)
	if k == "" || factory == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.builtin[k] = factory
	delete(r.instances, k)
}

// RegisterCustom 注册用户自定义扩展实现，优先级高于内置实现。
func (r *Registry[T]) RegisterCustom(key string, factory func() T) {
	k := normalizeKey(key)
	if k == "" || factory == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.custom[k] = factory
	delete(r.instances, k)
}

// UnregisterCustom 移除自定义扩展并清除缓存（主要用于测试清理）。
func (r *Registry[T]) UnregisterCustom(key string) {
	k := normalizeKey(key)
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.custom, k)
	delete(r.instances, k)
}

// Get 获取单例缓存实例（并发安全，双检锁）。
func (r *Registry[T]) Get(key string) (T, error) {
	k := normalizeKey(key)
	r.mu.RLock()
	if inst, ok := r.instances[k]; ok {
		r.mu.RUnlock()
		return inst, nil
	}
	r.mu.RUnlock()

	r.mu.Lock()
	defer r.mu.Unlock()
	if inst, ok := r.instances[k]; ok {
		return inst, nil
	}
	factory, ok := r.lookupLocked(k)
	if !ok {
		var zero T
		return zero, fmt.Errorf("SPI %s 不存在 key=%q", r.name, key)
	}
	inst := factory()
	r.instances[k] = inst
	return inst, nil
}

// New 每次通过工厂创建新实例（不走单例缓存，适用于需要独立状态的组件如注册中心客户端）。
func (r *Registry[T]) New(key string) (T, error) {
	k := normalizeKey(key)
	r.mu.RLock()
	factory, ok := r.lookupLocked(k)
	r.mu.RUnlock()
	if !ok {
		var zero T
		return zero, fmt.Errorf("SPI %s 不存在 key=%q", r.name, key)
	}
	return factory(), nil
}

// Keys 返回所有已注册扩展名（合并 custom 和 builtin）。
func (r *Registry[T]) Keys() []string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	seen := make(map[string]struct{}, len(r.builtin)+len(r.custom))
	keys := make([]string, 0, len(r.builtin)+len(r.custom))
	for k := range r.builtin {
		seen[k] = struct{}{}
		keys = append(keys, k)
	}
	for k := range r.custom {
		if _, ok := seen[k]; !ok {
			keys = append(keys, k)
		}
	}
	return keys
}

func (r *Registry[T]) lookupLocked(k string) (func() T, bool) {
	if f, ok := r.custom[k]; ok {
		return f, true
	}
	f, ok := r.builtin[k]
	return f, ok
}

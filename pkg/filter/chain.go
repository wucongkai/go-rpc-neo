package filter

// Invocation 代表责任链终端调用。
type Invocation[C any, R any] func(ctx C) (R, error)

// Chain 代表过滤器链推进器。
type Chain[C any, R any] interface {
	Proceed(ctx C) (R, error)
}

// Filter 通用 RPC 过滤器接口。
type Filter[C any, R any] interface {
	Filter(ctx C, chain Chain[C, R]) (R, error)
}

// Func 将普通函数适配为 Filter。
type Func[C any, R any] func(ctx C, chain Chain[C, R]) (R, error)

func (f Func[C, R]) Filter(ctx C, chain Chain[C, R]) (R, error) {
	return f(ctx, chain)
}

type sliceChain[C any, R any] struct {
	filters  []Filter[C, R]
	index    int
	terminal Invocation[C, R]
}

func (c *sliceChain[C, R]) Proceed(ctx C) (R, error) {
	if c.index >= len(c.filters) {
		return c.terminal(ctx)
	}
	next := &sliceChain[C, R]{
		filters:  c.filters,
		index:    c.index + 1,
		terminal: c.terminal,
	}
	return c.filters[c.index].Filter(ctx, next)
}

// Execute 按顺序执行过滤器链及终端调用。
func Execute[C any, R any](filters []Filter[C, R], ctx C, terminal Invocation[C, R]) (R, error) {
	chain := &sliceChain[C, R]{
		filters:  filters,
		index:    0,
		terminal: terminal,
	}
	return chain.Proceed(ctx)
}

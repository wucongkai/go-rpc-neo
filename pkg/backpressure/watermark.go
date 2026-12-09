package backpressure

import (
	"fmt"
	"sync"
	"sync/atomic"

	"go-rpc-neo/pkg/errs"
)

// WaterMarkController 连接级写队列高低水位背压控制器：
// - 高水位 = highWaterMarkBytes，低水位 = max(1, highWaterMarkBytes/2)
// - 客户端过载（达到高水位）时快速失败（EnsureWritable），避免堆积 pending 请求导致 OOM
// - 服务端过载时暂停该连接继续读取新请求（Pause），待写队列降到低水位以下再唤醒恢复读取（Resume）
type WaterMarkController struct {
	enabled       bool
	highWaterMark int64
	lowWaterMark  int64
	pauseReads    bool

	queuedBytes atomic.Int64
	writeFull   atomic.Bool
	closed      atomic.Bool

	mu       sync.Mutex
	paused   bool
	resumeCh chan struct{}
}

func NewWaterMarkController(enabled bool, highWaterMarkBytes int, pauseReadsWhenFull bool) (*WaterMarkController, error) {
	if enabled && highWaterMarkBytes <= 0 {
		return nil, fmt.Errorf("写队列高水位必须大于 0, got=%d", highWaterMarkBytes)
	}
	high := int64(highWaterMarkBytes)
	low := high / 2
	if low < 1 {
		low = 1
	}
	return &WaterMarkController{
		enabled:       enabled,
		highWaterMark: high,
		lowWaterMark:  low,
		pauseReads:    pauseReadsWhenFull,
	}, nil
}

// IsWriteQueueFull 返回当前连接是否处于高水位过载状态。
func (c *WaterMarkController) IsWriteQueueFull() bool {
	return c.enabled && !c.closed.Load() && c.writeFull.Load()
}

// QueuedBytes 返回当前连接写队列待刷出字节数。
func (c *WaterMarkController) QueuedBytes() int64 {
	return c.queuedBytes.Load()
}

// EnsureWritable 客户端发包前调用：高水位时立即快速失败，不创建 requestId/等待通道/时间轮任务。
func (c *WaterMarkController) EnsureWritable(connName string) error {
	if c.IsWriteQueueFull() {
		return &errs.IoBackpressureError{
			Message: fmt.Sprintf("RPC 客户端写队列达到高水位 (%d/%d B): %s",
				c.queuedBytes.Load(), c.highWaterMark, connName),
		}
	}
	return nil
}

// OnEnqueue 帧进入写队列时计入字节数；达到高水位时标记写满并（在服务端）暂停读。
func (c *WaterMarkController) OnEnqueue(n int) {
	if !c.enabled || n <= 0 || c.closed.Load() {
		return
	}
	cur := c.queuedBytes.Add(int64(n))
	if cur >= c.highWaterMark {
		c.writeFull.Store(true)
		if c.pauseReads {
			c.mu.Lock()
			if !c.paused && !c.closed.Load() {
				c.paused = true
				c.resumeCh = make(chan struct{})
			}
			// 防止竞态：在加锁期间队列已降至低水位
			if c.paused && c.queuedBytes.Load() <= c.lowWaterMark {
				c.paused = false
				close(c.resumeCh)
				c.resumeCh = nil
			}
			c.mu.Unlock()
		}
	}
}

// OnFlushed 帧刷出到内核 socket 后扣减字节数；降到低水位以下时解除写满状态并恢复服务端读取。
func (c *WaterMarkController) OnFlushed(n int) {
	if !c.enabled || n <= 0 {
		return
	}
	cur := c.queuedBytes.Add(-int64(n))
	if cur < 0 {
		c.queuedBytes.Store(0)
		cur = 0
	}
	if cur <= c.lowWaterMark {
		c.writeFull.Store(false)
		if c.pauseReads {
			c.mu.Lock()
			if c.paused {
				c.paused = false
				if c.resumeCh != nil {
					close(c.resumeCh)
					c.resumeCh = nil
				}
			}
			c.mu.Unlock()
		}
	}
}

// WaitIfReadsPaused 服务端读协程在读取下一帧前调用；若当前连接因背压暂停，阻塞直到 drain 恢复或连接关闭。
func (c *WaterMarkController) WaitIfReadsPaused(stopCh <-chan struct{}) bool {
	if !c.enabled || !c.pauseReads {
		return true
	}
	c.mu.Lock()
	if !c.paused || c.closed.Load() {
		c.mu.Unlock()
		return !c.closed.Load()
	}
	ch := c.resumeCh
	c.mu.Unlock()

	if ch == nil {
		return !c.closed.Load()
	}
	select {
	case <-ch:
		return !c.closed.Load()
	case <-stopCh:
		return false
	}
}

// AreReadsPaused 用于观测或测试当前读侧是否处于背压暂停状态。
func (c *WaterMarkController) AreReadsPaused() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.paused
}

// Close 关闭控制器并唤醒任何因背压等待的读协程。
func (c *WaterMarkController) Close() {
	if !c.closed.CompareAndSwap(false, true) {
		return
	}
	c.writeFull.Store(false)
	c.mu.Lock()
	if c.paused && c.resumeCh != nil {
		close(c.resumeCh)
		c.resumeCh = nil
	}
	c.paused = false
	c.mu.Unlock()
}

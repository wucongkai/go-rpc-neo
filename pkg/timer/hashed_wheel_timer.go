package timer

import (
	"errors"
	"sync"
	"sync/atomic"
	"time"
)

const (
	stateInit      int32 = 0
	stateCancelled int32 = 1
	stateExpired   int32 = 2
)

var ErrTimerClosed = errors.New("hashed wheel timer is closed")

// Timeout 代表时间轮中已调度的一个超时任务。
type Timeout struct {
	timer           *HashedWheelTimer
	task            func()
	deadline        time.Time
	remainingRounds int64
	bucketIdx       int
	state           atomic.Int32
	removed         atomic.Bool

	// 仅在 worker goroutine 的 bucket 双向链表内访问
	prev *Timeout
	next *Timeout
	inBucket bool
}

// Cancel 以 O(1) 取消超时任务，若成功取消则立即递减待执行计数。
func (t *Timeout) Cancel() bool {
	if t == nil {
		return false
	}
	if !t.state.CompareAndSwap(stateInit, stateCancelled) {
		return false
	}
	t.markRemoved()
	select {
	case t.timer.cancelledQueue <- t:
	case <-t.timer.stopCh:
	default:
	}
	return true
}

func (t *Timeout) IsCancelled() bool {
	return t != nil && t.state.Load() == stateCancelled
}

func (t *Timeout) IsExpired() bool {
	return t != nil && t.state.Load() == stateExpired
}

func (t *Timeout) markRemoved() {
	if t.removed.CompareAndSwap(false, true) {
		t.timer.pendingTimeouts.Add(-1)
	}
}

type wheelBucket struct {
	head *Timeout
	tail *Timeout
}

func (b *wheelBucket) add(t *Timeout) {
	t.inBucket = true
	if b.head == nil {
		b.head = t
		b.tail = t
		return
	}
	b.tail.next = t
	t.prev = b.tail
	b.tail = t
}

func (b *wheelBucket) remove(t *Timeout) {
	if !t.inBucket {
		return
	}
	next := t.next
	if t.prev != nil {
		t.prev.next = next
	}
	if next != nil {
		next.prev = t.prev
	}
	if t == b.head {
		if t == b.tail {
			b.head = nil
			b.tail = nil
		} else {
			b.head = next
		}
	} else if t == b.tail {
		b.tail = t.prev
	}
	t.prev = nil
	t.next = nil
	t.inBucket = false
}

// HashedWheelTimer 单工作协程哈希时间轮：任务插入、取消与到期处理均摊 O(1)。
type HashedWheelTimer struct {
	tickDuration    time.Duration
	wheelSize       int
	mask            int
	wheel           []wheelBucket
	newTimeouts     chan *Timeout
	cancelledQueue  chan *Timeout
	pendingTimeouts atomic.Int64
	closed          atomic.Bool
	stopCh          chan struct{}
	doneCh          chan struct{}
	startTime       time.Time
	tick            int64
	closeOnce       sync.Once
}

// NewHashedWheelTimer 创建并启动哈希时间轮；wheelSize 必须是 2 的幂（默认 512 槽、50ms）。
func NewHashedWheelTimer(tickDuration time.Duration, wheelSize int) (*HashedWheelTimer, error) {
	if tickDuration <= 0 {
		return nil, errors.New("tickDuration 必须大于 0")
	}
	if wheelSize <= 0 || (wheelSize&(wheelSize-1)) != 0 {
		return nil, errors.New("wheelSize 必须是 2 的幂")
	}
	h := &HashedWheelTimer{
		tickDuration:   tickDuration,
		wheelSize:      wheelSize,
		mask:           wheelSize - 1,
		wheel:          make([]wheelBucket, wheelSize),
		newTimeouts:    make(chan *Timeout, 65536),
		cancelledQueue: make(chan *Timeout, 65536),
		stopCh:         make(chan struct{}),
		doneCh:         make(chan struct{}),
		startTime:      time.Now(),
	}
	go h.runWorker()
	return h, nil
}

// Schedule 向时间轮提交延迟任务。
func (h *HashedWheelTimer) Schedule(delay time.Duration, task func()) (*Timeout, error) {
	if task == nil {
		return nil, errors.New("task 不能为空")
	}
	if h.closed.Load() {
		return nil, ErrTimerClosed
	}
	if delay < 0 {
		delay = 0
	}
	t := &Timeout{
		timer:    h,
		task:     task,
		deadline: time.Now().Add(delay),
	}
	h.pendingTimeouts.Add(1)
	// 若队列暂时满（如批量压测 20 万任务），非阻塞等待 stopCh 防止关闭死锁
	select {
	case h.newTimeouts <- t:
	case <-h.stopCh:
		t.state.Store(stateCancelled)
		t.markRemoved()
		return nil, ErrTimerClosed
	}
	if h.closed.Load() {
		t.Cancel()
		return nil, ErrTimerClosed
	}
	return t, nil
}

func (h *HashedWheelTimer) PendingTimeouts() int64 {
	return h.pendingTimeouts.Load()
}

func (h *HashedWheelTimer) WheelSize() int {
	return h.wheelSize
}

func (h *HashedWheelTimer) TickDuration() time.Duration {
	return h.tickDuration
}

// Close 停止时间轮并清理所有未执行任务，保证无协程与内存残留。
func (h *HashedWheelTimer) Close() {
	h.closeOnce.Do(func() {
		h.closed.Store(true)
		close(h.stopCh)
		<-h.doneCh
	})
}

func (h *HashedWheelTimer) runWorker() {
	defer close(h.doneCh)
	ticker := time.NewTicker(h.tickDuration)
	defer ticker.Stop()

	for {
		select {
		case <-h.stopCh:
			h.cleanupAll()
			return
		case t := <-h.cancelledQueue:
			h.removeCancelled(t)
		case t := <-h.newTimeouts:
			h.placeTimeout(t)
		case now := <-ticker.C:
			h.drainQueues()
			h.tick++
			idx := int(h.tick & int64(h.mask))
			h.expireBucket(&h.wheel[idx], now)
		}
	}
}

func (h *HashedWheelTimer) drainQueues() {
	const maxBatch = 100_000
	for i := 0; i < maxBatch; i++ {
		select {
		case t := <-h.cancelledQueue:
			h.removeCancelled(t)
		default:
			goto drainNew
		}
	}
drainNew:
	for i := 0; i < maxBatch; i++ {
		select {
		case t := <-h.newTimeouts:
			h.placeTimeout(t)
		default:
			return
		}
	}
}

func (h *HashedWheelTimer) removeCancelled(t *Timeout) {
	if t.inBucket {
		h.wheel[t.bucketIdx].remove(t)
	}
	t.markRemoved()
}

func (h *HashedWheelTimer) placeTimeout(t *Timeout) {
	if t.IsCancelled() {
		t.markRemoved()
		return
	}
	rel := t.deadline.Sub(h.startTime)
	calculated := int64(rel / h.tickDuration)
	ticks := calculated - h.tick
	if ticks <= 0 {
		ticks = 1
	}
	rounds := (ticks - 1) / int64(h.wheelSize)
	stopIdx := int((h.tick + ticks) & int64(h.mask))
	t.remainingRounds = rounds
	t.bucketIdx = stopIdx
	h.wheel[stopIdx].add(t)
}

func (h *HashedWheelTimer) expireBucket(b *wheelBucket, now time.Time) {
	curr := b.head
	for curr != nil {
		next := curr.next
		if curr.IsCancelled() {
			b.remove(curr)
			curr.markRemoved()
		} else if curr.remainingRounds <= 0 || !curr.deadline.After(now) {
			b.remove(curr)
			if curr.state.CompareAndSwap(stateInit, stateExpired) {
				curr.markRemoved()
				h.safeRun(curr.task)
			} else {
				curr.markRemoved()
			}
		} else {
			curr.remainingRounds--
		}
		curr = next
	}
}

func (h *HashedWheelTimer) cleanupAll() {
	for i := range h.wheel {
		b := &h.wheel[i]
		for curr := b.head; curr != nil; {
			next := curr.next
			b.remove(curr)
			curr.state.CompareAndSwap(stateInit, stateCancelled)
			curr.markRemoved()
			curr = next
		}
	}
	for {
		select {
		case t := <-h.newTimeouts:
			t.state.CompareAndSwap(stateInit, stateCancelled)
			t.markRemoved()
		case t := <-h.cancelledQueue:
			t.markRemoved()
		default:
			return
		}
	}
}

func (h *HashedWheelTimer) safeRun(fn func()) {
	defer func() {
		_ = recover()
	}()
	fn()
}

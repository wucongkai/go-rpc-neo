package transport

import (
	"bufio"
	"errors"
	"net"
	"sync"
	"sync/atomic"

	"go-rpc-neo/pkg/backpressure"
)

var ErrConnectionClosed = errors.New("RPC TCP connection is closed")

type writeTask struct {
	data      []byte
	onWritten func(err error)
}

// framedWriter 负责单条 TCP 连接的异步批量写出与写队列高低水位记账。
type framedWriter struct {
	conn      net.Conn
	bw        *bufio.Writer
	watermark *backpressure.WaterMarkController
	queue     chan writeTask
	stopCh    chan struct{}
	doneCh    chan struct{}
	closed    atomic.Bool
	closeOnce sync.Once
	onError   func(error)
}

func newFramedWriter(conn net.Conn, watermark *backpressure.WaterMarkController, onError func(error)) *framedWriter {
	w := &framedWriter{
		conn:      conn,
		bw:        bufio.NewWriterSize(conn, 64*1024),
		watermark: watermark,
		queue:     make(chan writeTask, 4096),
		stopCh:    make(chan struct{}),
		doneCh:    make(chan struct{}),
		onError:   onError,
	}
	go w.loop()
	return w
}

// Enqueue 将已编码的协议帧加入写队列并更新水位；连接已关闭时立即返回错误。
func (w *framedWriter) Enqueue(frame []byte, onWritten func(err error)) error {
	if w.closed.Load() {
		if onWritten != nil {
			onWritten(ErrConnectionClosed)
		}
		return ErrConnectionClosed
	}
	if w.watermark != nil {
		w.watermark.OnEnqueue(len(frame))
	}
	task := writeTask{data: frame, onWritten: onWritten}
	select {
	case w.queue <- task:
		return nil
	case <-w.stopCh:
		if w.watermark != nil {
			w.watermark.OnFlushed(len(frame))
		}
		if onWritten != nil {
			onWritten(ErrConnectionClosed)
		}
		return ErrConnectionClosed
	}
}

func (w *framedWriter) loop() {
	defer close(w.doneCh)
	var batch []writeTask

	for {
		select {
		case <-w.stopCh:
			w.drainClosed()
			return
		case first := <-w.queue:
			batch = append(batch[:0], first)
			// 批量合并当前已就绪的写帧，显著减少高并发小包场景下的 syscall 次数
		drainReady:
			for len(batch) < 128 {
				select {
				case next := <-w.queue:
					batch = append(batch, next)
				default:
					break drainReady
				}
			}

			var writeErr error
			totalBytes := 0
			for i := range batch {
				if writeErr == nil {
					_, writeErr = w.bw.Write(batch[i].data)
				}
				totalBytes += len(batch[i].data)
			}
			if writeErr == nil {
				writeErr = w.bw.Flush()
			}
			if w.watermark != nil && totalBytes > 0 {
				w.watermark.OnFlushed(totalBytes)
			}
			for i := range batch {
				if batch[i].onWritten != nil {
					batch[i].onWritten(writeErr)
				}
			}
			if writeErr != nil {
				w.closeInternal()
				if w.onError != nil {
					w.onError(writeErr)
				}
				w.drainClosed()
				return
			}
		}
	}
}

func (w *framedWriter) drainClosed() {
	for {
		select {
		case t := <-w.queue:
			if w.watermark != nil {
				w.watermark.OnFlushed(len(t.data))
			}
			if t.onWritten != nil {
				t.onWritten(ErrConnectionClosed)
			}
		default:
			return
		}
	}
}

func (w *framedWriter) closeInternal() {
	w.closeOnce.Do(func() {
		w.closed.Store(true)
		close(w.stopCh)
	})
}

func (w *framedWriter) Close() {
	w.closeInternal()
	<-w.doneCh
}

package backpressure_test

import (
	"testing"
	"time"

	"go-rpc-neo/pkg/backpressure"
	"go-rpc-neo/pkg/errs"
)

func TestClientFastFailAndServerReadPauseResume(t *testing.T) {
	clientWM, err := backpressure.NewWaterMarkController(true, 1024, false)
	if err != nil {
		t.Fatalf("new client watermark failed: %v", err)
	}
	if err := clientWM.EnsureWritable("conn-1"); err != nil {
		t.Fatalf("expected writable initially, got %v", err)
	}
	clientWM.OnEnqueue(1024)
	if err := clientWM.EnsureWritable("conn-1"); !errs.IsIoBackpressure(err) {
		t.Fatalf("expected IoBackpressureError at high watermark, got %v", err)
	}
	// 仅刷出 200B（剩余 824B > low=512B），仍保持写满状态
	clientWM.OnFlushed(200)
	if !clientWM.IsWriteQueueFull() {
		t.Fatalf("expected still full above low watermark")
	}
	// 再刷出 400B（剩余 424B <= low=512B），恢复可写
	clientWM.OnFlushed(400)
	if clientWM.IsWriteQueueFull() {
		t.Fatalf("expected writable below low watermark")
	}

	serverWM, err := backpressure.NewWaterMarkController(true, 1024, true)
	if err != nil {
		t.Fatalf("new server watermark failed: %v", err)
	}
	serverWM.OnEnqueue(1200)
	if !serverWM.AreReadsPaused() {
		t.Fatalf("expected server reads paused at high watermark")
	}

	resumed := make(chan bool, 1)
	stopCh := make(chan struct{})
	go func() {
		resumed <- serverWM.WaitIfReadsPaused(stopCh)
	}()

	time.Sleep(20 * time.Millisecond)
	select {
	case <-resumed:
		t.Fatalf("reads should remain paused before drain")
	default:
	}

	serverWM.OnFlushed(900) // remaining 300 <= 512
	select {
	case ok := <-resumed:
		if !ok {
			t.Fatalf("expected WaitIfReadsPaused to return true on drain")
		}
	case <-time.After(500 * time.Millisecond):
		t.Fatalf("reads did not resume after drain")
	}
}

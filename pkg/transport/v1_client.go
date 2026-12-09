package transport

import (
	"bufio"
	"context"
	"fmt"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"go-rpc-neo/pkg/backpressure"
	"go-rpc-neo/pkg/config"
	"go-rpc-neo/pkg/errs"
	"go-rpc-neo/pkg/model"
	"go-rpc-neo/pkg/protocol"
	"go-rpc-neo/pkg/timer"
)

type pendingCall struct {
	ch        chan callResult
	completed atomic.Bool
}

type callResult struct {
	msg *protocol.Message
	err error
}

func newPendingCall() *pendingCall {
	return &pendingCall{ch: make(chan callResult, 1)}
}

func (p *pendingCall) complete(msg *protocol.Message, err error) bool {
	if p.completed.CompareAndSwap(false, true) {
		p.ch <- callResult{msg: msg, err: err}
		return true
	}
	return false
}

type multiplexedConn struct {
	poolKey            string
	conn               net.Conn
	watermark          *backpressure.WaterMarkController
	writer             *framedWriter
	pending            sync.Map // int64 -> *pendingCall
	protocolVersion    byte
	serializerID       byte
	closed             atomic.Bool
	closeOnce          sync.Once
	onClose            func()
	readDone           chan struct{}
}

func newMultiplexedConn(poolKey string, conn net.Conn, cfg *config.RpcConfig, onClose func()) (*multiplexedConn, error) {
	wm, err := backpressure.NewWaterMarkController(
		cfg.IoBackpressureEnabled,
		cfg.ClientWriteQueueHighWaterMarkBytes,
		false, // 客户端不暂停读取，只做发包前高水位快速失败
	)
	if err != nil {
		return nil, err
	}
	mc := &multiplexedConn{
		poolKey:   poolKey,
		conn:      conn,
		watermark: wm,
		onClose:   onClose,
		readDone:  make(chan struct{}),
	}
	mc.writer = newFramedWriter(conn, wm, func(err error) {
		mc.Close(err)
	})
	go mc.readLoop()
	return mc, nil
}

func (mc *multiplexedConn) readLoop() {
	defer close(mc.readDone)
	reader := bufio.NewReaderSize(mc.conn, 64*1024)
	for {
		frame, err := protocol.ReadFrame(reader)
		if err != nil {
			mc.Close(fmt.Errorf("RPC TCP 连接已关闭或读取失败: %w", err))
			return
		}
		msg, err := protocol.Decode(frame)
		if err != nil {
			mc.Close(fmt.Errorf("解码 RPC 响应帧失败: %w", err))
			return
		}
		if raw, ok := mc.pending.LoadAndDelete(msg.Header.RequestID); ok {
			raw.(*pendingCall).complete(msg, nil)
		}
	}
}

func (mc *multiplexedConn) Close(reason error) {
	mc.closeOnce.Do(func() {
		mc.closed.Store(true)
		if reason == nil {
			reason = ErrConnectionClosed
		}
		if mc.watermark != nil {
			mc.watermark.Close()
		}
		if mc.writer != nil {
			mc.writer.closeInternal()
		}
		_ = mc.conn.Close()
		if mc.onClose != nil {
			mc.onClose()
		}
		mc.pending.Range(func(key, value any) bool {
			if mc.pending.CompareAndDelete(key, value) {
				value.(*pendingCall).complete(nil, reason)
			}
			return true
		})
	})
}

type connFuture struct {
	ready chan struct{}
	conn  *multiplexedConn
	err   error
}

// V1Client 支持长连接复用、单连接多路复用、V1 二进制能力协商与时间轮超时的客户端。
type V1Client struct {
	mu          sync.Mutex
	pool        map[string]*connFuture
	wheel       *timer.HashedWheelTimer
	reqIDGen    atomic.Int64
	cfgOverride *config.RpcConfig
}

func NewV1Client(cfgOverride *config.RpcConfig) *V1Client {
	w, err := timer.NewHashedWheelTimer(50*time.Millisecond, 512)
	if err != nil {
		panic(err)
	}
	c := &V1Client{
		pool:        make(map[string]*connFuture),
		wheel:       w,
		cfgOverride: cfgOverride,
	}
	c.reqIDGen.Store(time.Now().UnixNano())
	return c
}

var DefaultV1Client = NewV1Client(nil)

func (c *V1Client) currentConfig() *config.RpcConfig {
	if c.cfgOverride != nil {
		return c.cfgOverride
	}
	return config.Get()
}

// DoRequest 发送一次 V1 RPC 请求并等待响应。
func (c *V1Client) DoRequest(ctx context.Context, req *model.RpcRequest, meta *model.ServiceMetaInfo) (*model.RpcResponse, error) {
	cfg := c.currentConfig()
	clientPrefs, err := protocol.GetClientPreferredSerializers(cfg)
	if err != nil {
		return nil, &errs.ProtocolNegotiationError{Message: err.Error(), Cause: err}
	}
	clientVers, err := protocol.GetSupportedProtocolVersions(cfg)
	if err != nil {
		return nil, &errs.ProtocolNegotiationError{Message: err.Error(), Cause: err}
	}
	commonSers := protocol.GetCommonSerializers(clientPrefs, meta.SupportedSerializers)
	commonVers := protocol.GetCommonProtocolVersions(clientVers, meta.SupportedProtocolVersions)
	if len(commonSers) == 0 || len(commonVers) == 0 {
		return nil, &errs.ProtocolNegotiationError{
			Message: "消费者与服务提供者没有共同的协议版本或序列化方式",
		}
	}

	mc, err := c.getOrConnect(meta, commonSers, commonVers, cfg)
	if err != nil {
		return nil, err
	}

	// 写队列高水位前置检查：过载时不分配 requestId、pendingCall 与时间轮任务
	if err := mc.watermark.EnsureWritable(mc.poolKey); err != nil {
		return nil, err
	}

	timeoutMs := cfg.RequestTimeoutMillis
	if timeoutMs <= 0 {
		timeoutMs = 5000
	}
	limitedByDeadline := false
	if req.DeadlineEpochMillis > 0 {
		remaining := req.DeadlineEpochMillis - time.Now().UnixMilli()
		if remaining <= 0 {
			return nil, &errs.DeadlineExceededError{Message: "RPC 请求发送前 Deadline 已到期"}
		}
		if remaining < timeoutMs {
			timeoutMs = remaining
			limitedByDeadline = true
		}
	}

	reqID := c.reqIDGen.Add(1)
	msg := &protocol.Message{
		Header: protocol.Header{
			Magic:      protocol.ProtocolMagic,
			Version:    mc.protocolVersion,
			Serializer: mc.serializerID,
			Type:       protocol.TypeRequest,
			Status:     protocol.StatusOK,
			RequestID:  reqID,
		},
		Body: req,
	}
	frame, err := protocol.Encode(msg)
	if err != nil {
		return nil, err
	}

	call := newPendingCall()
	mc.pending.Store(reqID, call)

	timeoutHandle, err := c.wheel.Schedule(time.Duration(timeoutMs)*time.Millisecond, func() {
		if mc.pending.CompareAndDelete(reqID, call) {
			if limitedByDeadline {
				call.complete(nil, &errs.DeadlineExceededError{Message: "RPC 请求在 Deadline 内未完成"})
			} else {
				call.complete(nil, fmt.Errorf("RPC 请求超时 (%d ms)", timeoutMs))
			}
		}
	})
	if err != nil {
		mc.pending.CompareAndDelete(reqID, call)
		return nil, err
	}
	defer timeoutHandle.Cancel()

	if err := mc.writer.Enqueue(frame, func(writeErr error) {
		if writeErr != nil && mc.pending.CompareAndDelete(reqID, call) {
			call.complete(nil, writeErr)
		}
	}); err != nil {
		mc.pending.CompareAndDelete(reqID, call)
		return nil, err
	}

	var res callResult
	if ctx != nil {
		select {
		case res = <-call.ch:
		case <-ctx.Done():
			mc.pending.CompareAndDelete(reqID, call)
			return nil, &errs.DeadlineExceededError{Message: fmt.Sprintf("RPC 请求上下文取消: %v", ctx.Err())}
		}
	} else {
		res = <-call.ch
	}
	if res.err != nil {
		return nil, res.err
	}

	respMsg := res.msg
	rpcResp, ok := respMsg.Body.(*model.RpcResponse)
	if respMsg.Header.Type != protocol.TypeResponse || !ok {
		return nil, fmt.Errorf("收到非法 V1 RPC 响应")
	}
	switch respMsg.Header.Status {
	case protocol.StatusOK:
		return rpcResp, nil
	case protocol.StatusRateLimited:
		return nil, &errs.RateLimitExceededError{Message: rpcResp.Message}
	case protocol.StatusDeadlineExceeded:
		return nil, &errs.DeadlineExceededError{Message: rpcResp.Message}
	case protocol.StatusServerDraining:
		return nil, &errs.ServerDrainingError{Message: rpcResp.Message}
	case protocol.StatusBadRequest:
		return nil, &errs.BadRequestError{Message: rpcResp.Message}
	default:
		return nil, fmt.Errorf("RPC 服务端调用失败: %s", rpcResp.Message)
	}
}

func (c *V1Client) getOrConnect(meta *model.ServiceMetaInfo, commonSers []string, commonVers []byte, cfg *config.RpcConfig) (*multiplexedConn, error) {
	providerDeclared := len(meta.SupportedSerializers) > 0 && len(meta.SupportedProtocolVersions) > 0
	mode := "legacy"
	if providerDeclared {
		mode = "negotiated"
	}
	poolKey := fmt.Sprintf("%s|%s|%s|%s",
		meta.Address(),
		protocol.JoinSerializers(commonSers),
		protocol.JoinProtocolVersions(commonVers),
		mode,
	)

	c.mu.Lock()
	if fut, ok := c.pool[poolKey]; ok {
		c.mu.Unlock()
		<-fut.ready
		if fut.err == nil && fut.conn != nil && !fut.conn.closed.Load() {
			return fut.conn, nil
		}
		// 连接已失效，移除并重试建立
		c.mu.Lock()
		if c.pool[poolKey] == fut {
			delete(c.pool, poolKey)
		}
		c.mu.Unlock()
		return c.getOrConnect(meta, commonSers, commonVers, cfg)
	}
	fut := &connFuture{ready: make(chan struct{})}
	c.pool[poolKey] = fut
	c.mu.Unlock()

	mc, err := c.dialAndNegotiate(meta, poolKey, commonSers, commonVers, providerDeclared, cfg)
	fut.conn = mc
	fut.err = err
	if err != nil {
		c.mu.Lock()
		if c.pool[poolKey] == fut {
			delete(c.pool, poolKey)
		}
		c.mu.Unlock()
	}
	close(fut.ready)
	return mc, err
}

func (c *V1Client) dialAndNegotiate(
	meta *model.ServiceMetaInfo,
	poolKey string,
	commonSers []string,
	commonVers []byte,
	providerDeclared bool,
	cfg *config.RpcConfig,
) (*multiplexedConn, error) {
	dialTimeout := time.Duration(cfg.NegotiationTimeoutMillis) * time.Millisecond
	if dialTimeout <= 0 {
		dialTimeout = 3 * time.Second
	}
	rawConn, err := net.DialTimeout("tcp", meta.Address(), dialTimeout)
	if err != nil {
		return nil, fmt.Errorf("连接 RPC 服务失败 %s: %w", meta.Address(), err)
	}
	if tc, ok := rawConn.(*net.TCPConn); ok {
		_ = tc.SetNoDelay(true)
		_ = tc.SetKeepAlive(true)
	}

	var mc *multiplexedConn
	mc, err = newMultiplexedConn(poolKey, rawConn, cfg, func() {
		c.removePoolConn(poolKey, mc)
	})
	if err != nil {
		_ = rawConn.Close()
		return nil, err
	}

	serIDs := protocol.ToSerializerIDs(commonSers)
	if !providerDeclared {
		// 滚动升级兼容：无能力元数据的旧节点跳过 NEGOTIATE 握手
		mc.protocolVersion = commonVers[0]
		mc.serializerID = serIDs[0]
		return mc, nil
	}

	if err := c.negotiate(mc, commonVers, serIDs, dialTimeout); err != nil {
		mc.Close(err)
		return nil, err
	}
	return mc, nil
}

func (c *V1Client) negotiate(mc *multiplexedConn, versions, serializerIDs []byte, timeout time.Duration) error {
	reqID := c.reqIDGen.Add(1)
	msg := &protocol.Message{
		Header: protocol.Header{
			Magic:      protocol.ProtocolMagic,
			Version:    protocol.ProtocolVersionV1,
			Serializer: serializerIDs[0],
			Type:       protocol.TypeNegotiate,
			Status:     protocol.StatusOK,
			RequestID:  reqID,
		},
		Body: &protocol.NegotiationRequest{
			ProtocolVersions: versions,
			Serializers:      serializerIDs,
		},
	}
	frame, err := protocol.Encode(msg)
	if err != nil {
		return &errs.ProtocolNegotiationError{Message: "编码握手请求失败", Cause: err}
	}

	call := newPendingCall()
	mc.pending.Store(reqID, call)

	timeoutHandle, err := c.wheel.Schedule(timeout, func() {
		if mc.pending.CompareAndDelete(reqID, call) {
			call.complete(nil, &errs.ProtocolNegotiationError{
				Message: fmt.Sprintf("V1 连接能力协商超时 (%v)", timeout),
			})
		}
	})
	if err != nil {
		mc.pending.CompareAndDelete(reqID, call)
		return &errs.ProtocolNegotiationError{Message: "调度握手超时任务失败", Cause: err}
	}
	defer timeoutHandle.Cancel()

	if err := mc.writer.Enqueue(frame, func(writeErr error) {
		if writeErr != nil && mc.pending.CompareAndDelete(reqID, call) {
			call.complete(nil, &errs.ProtocolNegotiationError{Message: "发送握手请求失败", Cause: writeErr})
		}
	}); err != nil {
		mc.pending.CompareAndDelete(reqID, call)
		return &errs.ProtocolNegotiationError{Message: "写入握手请求失败", Cause: err}
	}

	res := <-call.ch
	if res.err != nil {
		if errs.IsProtocolNegotiation(res.err) {
			return res.err
		}
		return &errs.ProtocolNegotiationError{Message: "V1 连接能力协商失败", Cause: res.err}
	}

	ack, ok := res.msg.Body.(*protocol.NegotiationResponse)
	if res.msg.Header.Type != protocol.TypeNegotiateAck || !ok {
		return &errs.ProtocolNegotiationError{Message: "收到非法的 NEGOTIATE_ACK 响应"}
	}
	if !ack.Accepted {
		return &errs.ProtocolNegotiationError{Message: "服务端拒绝连接能力协商: " + ack.Message}
	}
	if !containsByte(versions, ack.ProtocolVersion) || !containsByte(serializerIDs, ack.Serializer) {
		return &errs.ProtocolNegotiationError{Message: "服务端协商返回的协议版本或序列化方式不在客户端候选列表中"}
	}
	mc.protocolVersion = ack.ProtocolVersion
	mc.serializerID = ack.Serializer
	return nil
}

func (c *V1Client) removePoolConn(poolKey string, target *multiplexedConn) {
	c.mu.Lock()
	if fut, ok := c.pool[poolKey]; ok && fut.conn == target {
		delete(c.pool, poolKey)
	}
	c.mu.Unlock()
}

// ClearConnections 关闭并清理全部复用长连接（配置变更或测试重置时调用）。
func (c *V1Client) ClearConnections() {
	c.mu.Lock()
	futures := make([]*connFuture, 0, len(c.pool))
	for k, f := range c.pool {
		futures = append(futures, f)
		delete(c.pool, k)
	}
	c.mu.Unlock()

	for _, f := range futures {
		<-f.ready
		if f.conn != nil {
			f.conn.Close(ErrConnectionClosed)
			f.conn.writer.Close()
		}
	}
}

func (c *V1Client) Close() {
	c.ClearConnections()
	c.wheel.Close()
}

func containsByte(list []byte, target byte) bool {
	for _, b := range list {
		if b == target {
			return true
		}
	}
	return false
}

package transport

import (
	"context"
	"fmt"
	"net"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/protobuf/proto"

	"go-rpc-neo/pkg/config"
	"go-rpc-neo/pkg/errs"
	"go-rpc-neo/pkg/model"
	"go-rpc-neo/pkg/protocol"
	v2 "go-rpc-neo/pkg/protocol/v2"
	"go-rpc-neo/pkg/protocol/v2pb"
	"go-rpc-neo/pkg/timer"
)

// V2Client V2 跨语言 Protobuf 客户端。
// 按 host:port 复用长连接，通过 requestId 实现单连接高并发多路复用。
type V2Client struct {
	mu          sync.Mutex
	pool        map[string]*connFuture
	wheel       *timer.HashedWheelTimer
	reqIDGen    atomic.Int64
	cfgOverride *config.RpcConfig
}

func NewV2Client(cfgOverride *config.RpcConfig) *V2Client {
	w, err := timer.NewHashedWheelTimer(50*time.Millisecond, 512)
	if err != nil {
		panic(err)
	}
	c := &V2Client{
		pool:        make(map[string]*connFuture),
		wheel:       w,
		cfgOverride: cfgOverride,
	}
	c.reqIDGen.Store(time.Now().UnixNano())
	return c
}

var DefaultV2Client = NewV2Client(nil)

func (c *V2Client) currentConfig() *config.RpcConfig {
	if c.cfgOverride != nil {
		return c.cfgOverride
	}
	return config.Get()
}

// DoRequest 发送一次 V2 Protobuf 请求并将响应反序列化写入 respOut。
func (c *V2Client) DoRequest(
	ctx context.Context,
	meta *model.ServiceMetaInfo,
	service string,
	method string,
	req proto.Message,
	respOut proto.Message,
	deadlineEpochMillis int64,
) error {
	if meta == nil || service == "" || method == "" || req == nil || respOut == nil {
		return &errs.BadRequestError{Message: "V2 请求参数不能为空"}
	}
	cfg := c.currentConfig()
	mc, err := c.getOrConnect(meta, cfg)
	if err != nil {
		return err
	}

	// 客户端写队列高水位快速失败，避免堆积 pending 请求与时间轮任务
	if err := mc.watermark.EnsureWritable(mc.poolKey); err != nil {
		return err
	}

	timeoutMs := cfg.RequestTimeoutMillis
	if timeoutMs <= 0 {
		timeoutMs = 5000
	}
	nowMs := time.Now().UnixMilli()
	effectiveDeadline := deadlineEpochMillis
	if effectiveDeadline <= 0 {
		if ctx != nil {
			if dl, ok := ctx.Deadline(); ok {
				effectiveDeadline = dl.UnixMilli()
			}
		}
	}
	limitedByDeadline := false
	if effectiveDeadline > 0 {
		remaining := effectiveDeadline - nowMs
		if remaining <= 0 {
			return &errs.DeadlineExceededError{Message: "V2 RPC 请求发送前 Deadline 已到期"}
		}
		if remaining < timeoutMs {
			timeoutMs = remaining
			limitedByDeadline = true
		}
	} else {
		effectiveDeadline = nowMs + timeoutMs
	}

	payload, err := proto.Marshal(req)
	if err != nil {
		return fmt.Errorf("编码 V2 业务请求失败: %w", err)
	}

	reqID := c.reqIDGen.Add(1)
	env := &v2pb.RpcRequestEnvelope{
		Service:       service,
		Method:        method,
		RequestType:   string(req.ProtoReflect().Descriptor().FullName()),
		Payload:       payload,
		SchemaVersion: v2.SchemaVersionV1,
		Attachments: map[string]string{
			v2.DeadlineAttachmentKey: strconv.FormatInt(effectiveDeadline, 10),
		},
	}

	msg := &protocol.Message{
		Header: protocol.Header{
			Magic:      protocol.ProtocolMagic,
			Version:    protocol.ProtocolVersionV2,
			Serializer: protocol.CodecProtobufBinaryID,
			Type:       protocol.TypeRequest,
			Status:     protocol.StatusOK,
			RequestID:  reqID,
		},
		Body: env,
	}
	frame, err := protocol.Encode(msg)
	if err != nil {
		return err
	}

	call := newPendingCall()
	mc.pending.Store(reqID, call)

	timeoutHandle, err := c.wheel.Schedule(time.Duration(timeoutMs)*time.Millisecond, func() {
		if mc.pending.CompareAndDelete(reqID, call) {
			if limitedByDeadline {
				call.complete(nil, &errs.DeadlineExceededError{Message: "V2 RPC 请求在 Deadline 内未完成"})
			} else {
				call.complete(nil, fmt.Errorf("V2 RPC 请求超时 (%d ms)", timeoutMs))
			}
		}
	})
	if err != nil {
		mc.pending.CompareAndDelete(reqID, call)
		return err
	}
	defer timeoutHandle.Cancel()

	if err := mc.writer.Enqueue(frame, func(writeErr error) {
		if writeErr != nil && mc.pending.CompareAndDelete(reqID, call) {
			call.complete(nil, writeErr)
		}
	}); err != nil {
		mc.pending.CompareAndDelete(reqID, call)
		return err
	}

	var res callResult
	if ctx != nil {
		select {
		case res = <-call.ch:
		case <-ctx.Done():
			mc.pending.CompareAndDelete(reqID, call)
			return &errs.DeadlineExceededError{Message: fmt.Sprintf("V2 RPC 上下文取消: %v", ctx.Err())}
		}
	} else {
		res = <-call.ch
	}
	if res.err != nil {
		return res.err
	}

	respMsg := res.msg
	respEnv, ok := respMsg.Body.(*v2pb.RpcResponseEnvelope)
	if respMsg.Header.Type != protocol.TypeResponse || !ok {
		return fmt.Errorf("收到非法 V2 RPC 响应")
	}

	if respMsg.Header.Status == protocol.StatusRateLimited || respEnv.GetStatus() == v2pb.RpcResponseEnvelope_RATE_LIMITED {
		return &errs.RateLimitExceededError{Message: respEnv.GetMessage()}
	}
	if respMsg.Header.Status == protocol.StatusDeadlineExceeded || respEnv.GetStatus() == v2pb.RpcResponseEnvelope_DEADLINE_EXCEEDED {
		return &errs.DeadlineExceededError{Message: respEnv.GetMessage()}
	}
	if respMsg.Header.Status == protocol.StatusServerDraining || respEnv.GetStatus() == v2pb.RpcResponseEnvelope_SERVER_DRAINING {
		return &errs.ServerDrainingError{Message: respEnv.GetMessage()}
	}
	if respMsg.Header.Status != protocol.StatusOK || respEnv.GetStatus() != v2pb.RpcResponseEnvelope_OK {
		return &errs.ProtobufRpcError{
			Status:  int32(respEnv.GetStatus()),
			Message: respEnv.GetMessage(),
		}
	}
	if respEnv.GetSchemaVersion() != v2.SchemaVersionV1 {
		return fmt.Errorf("V2 响应 Schema 版本不匹配: %s", respEnv.GetSchemaVersion())
	}
	expectedType := string(respOut.ProtoReflect().Descriptor().FullName())
	if respEnv.GetResponseType() != expectedType {
		return fmt.Errorf("V2 响应类型不匹配: expected=%s, actual=%s", expectedType, respEnv.GetResponseType())
	}
	if err := proto.Unmarshal(respEnv.GetPayload(), respOut); err != nil {
		return fmt.Errorf("解析 V2 业务响应失败: %w", err)
	}
	return nil
}

func (c *V2Client) getOrConnect(meta *model.ServiceMetaInfo, cfg *config.RpcConfig) (*multiplexedConn, error) {
	poolKey := meta.Address()

	c.mu.Lock()
	if fut, ok := c.pool[poolKey]; ok {
		c.mu.Unlock()
		<-fut.ready
		if fut.err == nil && fut.conn != nil && !fut.conn.closed.Load() {
			return fut.conn, nil
		}
		c.mu.Lock()
		if c.pool[poolKey] == fut {
			delete(c.pool, poolKey)
		}
		c.mu.Unlock()
		return c.getOrConnect(meta, cfg)
	}
	fut := &connFuture{ready: make(chan struct{})}
	c.pool[poolKey] = fut
	c.mu.Unlock()

	dialTimeout := time.Duration(cfg.NegotiationTimeoutMillis) * time.Millisecond
	if dialTimeout <= 0 {
		dialTimeout = 3 * time.Second
	}
	rawConn, err := net.DialTimeout("tcp", poolKey, dialTimeout)
	if err != nil {
		fut.err = fmt.Errorf("连接 V2 RPC 服务失败 %s: %w", poolKey, err)
		c.mu.Lock()
		if c.pool[poolKey] == fut {
			delete(c.pool, poolKey)
		}
		c.mu.Unlock()
		close(fut.ready)
		return nil, fut.err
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
		fut.err = err
		c.mu.Lock()
		if c.pool[poolKey] == fut {
			delete(c.pool, poolKey)
		}
		c.mu.Unlock()
		close(fut.ready)
		return nil, err
	}
	mc.protocolVersion = protocol.ProtocolVersionV2
	mc.serializerID = protocol.CodecProtobufBinaryID
	fut.conn = mc
	close(fut.ready)
	return mc, nil
}

func (c *V2Client) removePoolConn(poolKey string, target *multiplexedConn) {
	c.mu.Lock()
	if fut, ok := c.pool[poolKey]; ok && fut.conn == target {
		delete(c.pool, poolKey)
	}
	c.mu.Unlock()
}

// ClearConnections 关闭并清理全部 V2 复用长连接。
func (c *V2Client) ClearConnections() {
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

func (c *V2Client) Close() {
	c.ClearConnections()
	c.wheel.Close()
}

package transport

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/protobuf/proto"

	"go-rpc-neo/pkg/backpressure"
	"go-rpc-neo/pkg/config"
	"go-rpc-neo/pkg/errs"
	"go-rpc-neo/pkg/filter"
	"go-rpc-neo/pkg/lifecycle"
	"go-rpc-neo/pkg/model"
	"go-rpc-neo/pkg/protocol"
	v2 "go-rpc-neo/pkg/protocol/v2"
	"go-rpc-neo/pkg/protocol/v2pb"
	"go-rpc-neo/pkg/ratelimit"
)

// ServerOption TCP 服务端可选项。
type ServerOption func(*TCPServer)

func WithV1Registry(reg *V1ServiceRegistry) ServerOption {
	return func(s *TCPServer) {
		if reg != nil {
			s.v1Registry = reg
		}
	}
}

func WithV2Registry(reg *v2.ServiceRegistry) ServerOption {
	return func(s *TCPServer) {
		if reg != nil {
			s.v2Registry = reg
		}
	}
}

func WithServerConfig(cfg *config.RpcConfig) ServerOption {
	return func(s *TCPServer) {
		s.cfgOverride = cfg
	}
}

func WithServerRateLimiterManager(mgr *ratelimit.Manager) ServerOption {
	return func(s *TCPServer) {
		s.rateLimitMgr = mgr
	}
}

func WithServerVerboseLogging(enabled bool) ServerOption {
	return func(s *TCPServer) {
		s.verboseLogging = enabled
	}
}

// TCPServer 支持 V1/V2 双协议与单连接多路复用的 NIO 风格 TCP RPC 服务端。
type TCPServer struct {
	v1Registry     *V1ServiceRegistry
	v2Registry     *v2.ServiceRegistry
	cfgOverride    *config.RpcConfig
	rateLimitMgr   *ratelimit.Manager
	verboseLogging bool

	tracker             *lifecycle.InFlightRequestTracker
	rejectedDuringDrain atomic.Int64

	mu       sync.Mutex
	listener net.Listener
	conns    map[net.Conn]*serverConnState
	stopping bool
	wg       sync.WaitGroup
}

type serverConnState struct {
	conn      net.Conn
	watermark *backpressure.WaterMarkController
	writer    *framedWriter
	stopCh    chan struct{}
	closeOnce sync.Once

	negMu                sync.RWMutex
	negotiated           bool
	negotiatedVersion    byte
	negotiatedSerializer byte
}

func (s *serverConnState) close() {
	s.closeOnce.Do(func() {
		close(s.stopCh)
		if s.watermark != nil {
			s.watermark.Close()
		}
		_ = s.conn.Close()
	})
}

func NewTCPServer(opts ...ServerOption) *TCPServer {
	s := &TCPServer{
		v1Registry: DefaultV1Registry,
		v2Registry: v2.DefaultRegistry,
		tracker:    lifecycle.NewInFlightRequestTracker(),
		conns:      make(map[net.Conn]*serverConnState),
	}
	for _, opt := range opts {
		opt(s)
	}
	return s
}

func (s *TCPServer) currentConfig() *config.RpcConfig {
	if s.cfgOverride != nil {
		return s.cfgOverride
	}
	return config.Get()
}

// Start 在指定地址启动监听（如 "127.0.0.1:8087" 或 ":0"），异步接受连接。
func (s *TCPServer) Start(addr string) error {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return fmt.Errorf("TCP 服务端监听 %s 失败: %w", addr, err)
	}
	s.mu.Lock()
	s.listener = ln
	s.stopping = false
	s.mu.Unlock()

	s.wg.Add(1)
	go s.acceptLoop(ln)
	return nil
}

// Addr 返回实际监听地址（当使用 :0 分配临时端口时非常有用）。
func (s *TCPServer) Addr() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.listener == nil {
		return ""
	}
	return s.listener.Addr().String()
}

// ActualPort 返回实际绑定的 TCP 端口号。
func (s *TCPServer) ActualPort() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.listener == nil {
		return 0
	}
	if tcpAddr, ok := s.listener.Addr().(*net.TCPAddr); ok {
		return tcpAddr.Port
	}
	return 0
}

// BeginDraining 进入优雅下线第三阶段：长连接继续保留以排空在途请求，新请求返回 SERVER_DRAINING。
func (s *TCPServer) BeginDraining() {
	s.tracker.StopAcceptingRequests()
}

func (s *TCPServer) AwaitInFlightRequests(timeout time.Duration) bool {
	return s.tracker.AwaitDrained(timeout)
}

func (s *TCPServer) InFlightRequestCount() int64 {
	return s.tracker.InFlightCount()
}

func (s *TCPServer) RejectedDuringDrainCount() int64 {
	return s.rejectedDuringDrain.Load()
}

// Stop 关闭监听端口、现有长连接，并等待服务端处理协程退出。
func (s *TCPServer) Stop(timeout time.Duration) bool {
	s.tracker.StopAcceptingRequests()

	s.mu.Lock()
	s.stopping = true
	ln := s.listener
	s.listener = nil
	activeConns := make([]*serverConnState, 0, len(s.conns))
	for _, st := range s.conns {
		activeConns = append(activeConns, st)
	}
	s.mu.Unlock()

	if ln != nil {
		_ = ln.Close()
	}
	for _, st := range activeConns {
		st.close()
	}

	done := make(chan struct{})
	go func() {
		s.wg.Wait()
		close(done)
	}()

	if timeout <= 0 {
		timeout = 5 * time.Second
	}
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-done:
		return true
	case <-timer.C:
		return false
	}
}

func (s *TCPServer) acceptLoop(ln net.Listener) {
	defer s.wg.Done()
	for {
		conn, err := ln.Accept()
		if err != nil {
			s.mu.Lock()
			stopping := s.stopping
			s.mu.Unlock()
			if stopping || errors.Is(err, net.ErrClosed) {
				return
			}
			continue
		}
		if tc, ok := conn.(*net.TCPConn); ok {
			_ = tc.SetNoDelay(true)
			_ = tc.SetKeepAlive(true)
		}
		s.wg.Add(1)
		go s.serveConn(conn)
	}
}

func (s *TCPServer) serveConn(conn net.Conn) {
	defer s.wg.Done()

	cfg := s.currentConfig()
	wm, err := backpressure.NewWaterMarkController(
		cfg.IoBackpressureEnabled,
		cfg.ServerWriteQueueHighWaterMarkBytes,
		true, // 服务端写队列满时暂停入站读取
	)
	if err != nil {
		_ = conn.Close()
		return
	}

	state := &serverConnState{
		conn:      conn,
		watermark: wm,
		stopCh:    make(chan struct{}),
	}
	state.writer = newFramedWriter(conn, wm, func(error) {
		state.close()
	})

	s.mu.Lock()
	if s.stopping {
		s.mu.Unlock()
		state.close()
		state.writer.Close()
		return
	}
	s.conns[conn] = state
	s.mu.Unlock()

	defer func() {
		state.close()
		state.writer.Close()
		s.mu.Lock()
		delete(s.conns, conn)
		s.mu.Unlock()
	}()

	reader := bufio.NewReaderSize(conn, 64*1024)
	for {
		// 服务端写缓冲达到高水位时暂停读取新请求，排空后自动恢复
		if !state.watermark.WaitIfReadsPaused(state.stopCh) {
			return
		}
		frame, err := protocol.ReadFrame(reader)
		if err != nil {
			if !errors.Is(err, io.EOF) && !errors.Is(err, net.ErrClosed) {
				// 协议损坏或连接异常，断开当前连接
			}
			return
		}
		msg, err := protocol.Decode(frame)
		if err != nil {
			return
		}
		if !s.dispatchMessage(state, msg) {
			return
		}
	}
}

func (s *TCPServer) dispatchMessage(state *serverConnState, msg *protocol.Message) bool {
	h := msg.Header
	if h.Version == protocol.ProtocolVersionV2 {
		if h.Type != protocol.TypeRequest {
			return false
		}
		env, ok := msg.Body.(*v2pb.RpcRequestEnvelope)
		if !ok {
			return false
		}
		if !s.tracker.TryAcquire() {
			s.rejectedDuringDrain.Add(1)
			s.sendV2Draining(state, h)
			return true
		}
		go s.handleV2Request(state, h, env)
		return true
	}

	switch h.Type {
	case protocol.TypeNegotiate:
		negReq, ok := msg.Body.(*protocol.NegotiationRequest)
		if !ok {
			return false
		}
		s.handleNegotiation(state, h, negReq)
		return true
	case protocol.TypeHeartBeat:
		return true
	case protocol.TypeRequest:
		rpcReq, ok := msg.Body.(*model.RpcRequest)
		if !ok {
			return false
		}
		// 校验已协商的连接能力，防止跳过握手或篡改消息头
		state.negMu.RLock()
		neg := state.negotiated
		negVer := state.negotiatedVersion
		negSer := state.negotiatedSerializer
		state.negMu.RUnlock()
		if neg && (h.Version != negVer || h.Serializer != negSer) {
			return false
		}
		if !s.tracker.TryAcquire() {
			s.rejectedDuringDrain.Add(1)
			s.sendV1Draining(state, h)
			return true
		}
		go s.handleV1Request(state, h, rpcReq)
		return true
	default:
		return false
	}
}

func (s *TCPServer) handleNegotiation(state *serverConnState, reqHeader protocol.Header, req *protocol.NegotiationRequest) {
	cfg := s.currentConfig()
	serverVers, errV := protocol.GetSupportedProtocolVersions(cfg)
	serverSers, errS := protocol.GetSupportedSerializers(cfg)

	var resp *protocol.NegotiationResponse
	status := protocol.StatusOK
	if errV != nil || errS != nil {
		resp = &protocol.NegotiationResponse{
			Accepted: false,
			Message:  "服务端能力配置异常",
		}
		status = protocol.StatusBadRequest
	} else {
		serverSerIDs := protocol.ToSerializerIDs(serverSers)
		selectedVer, okV := protocol.SelectFirstCommonByte(req.ProtocolVersions, serverVers)
		selectedSer, okS := protocol.SelectFirstCommonByte(req.Serializers, serverSerIDs)
		if !okV || !okS {
			resp = &protocol.NegotiationResponse{
				Accepted: false,
				Message:  "服务端与消费端没有共同的协议版本或序列化方式",
			}
			status = protocol.StatusBadRequest
		} else {
			state.negMu.Lock()
			state.negotiated = true
			state.negotiatedVersion = selectedVer
			state.negotiatedSerializer = selectedSer
			state.negMu.Unlock()
			resp = &protocol.NegotiationResponse{
				Accepted:        true,
				ProtocolVersion: selectedVer,
				Serializer:      selectedSer,
				Message:         "ok",
			}
		}
	}

	ackMsg := &protocol.Message{
		Header: protocol.Header{
			Magic:      protocol.ProtocolMagic,
			Version:    protocol.ProtocolVersionV1,
			Serializer: reqHeader.Serializer,
			Type:       protocol.TypeNegotiateAck,
			Status:     status,
			RequestID:  reqHeader.RequestID,
		},
		Body: resp,
	}
	frame, err := protocol.Encode(ackMsg)
	if err != nil {
		state.close()
		return
	}
	_ = state.writer.Enqueue(frame, func(writeErr error) {
		if writeErr != nil || !resp.Accepted {
			state.close()
		}
	})
}

func (s *TCPServer) handleV1Request(state *serverConnState, reqHeader protocol.Header, req *model.RpcRequest) {
	released := false
	releaseOnce := func() {
		if !released {
			released = true
			s.tracker.Release()
		}
	}

	cfg := s.currentConfig()
	pCtx := &filter.ProviderContext{
		Ctx:                 context.Background(),
		ServiceName:         req.ServiceName,
		MethodName:          req.MethodName,
		RequestID:           reqHeader.RequestID,
		DeadlineEpochMillis: req.DeadlineEpochMillis,
		Config:              cfg,
		RateLimiterManager:  s.rateLimitMgr,
		VerboseLogging:      s.verboseLogging,
	}

	res, err := filter.InvokeProvider(pCtx, func(fc *filter.ProviderContext) (any, error) {
		return s.v1Registry.Invoke(fc.Ctx, req)
	})

	respBody := &model.RpcResponse{}
	headerStatus := protocol.StatusOK
	if err != nil {
		respBody.Message = err.Error()
		respBody.Exception = err.Error()
		switch {
		case errs.IsRateLimited(err):
			headerStatus = protocol.StatusRateLimited
		case errs.IsDeadlineExceeded(err):
			headerStatus = protocol.StatusDeadlineExceeded
		case errs.IsBadRequest(err), errs.IsNotFound(err):
			headerStatus = protocol.StatusBadRequest
		default:
			headerStatus = protocol.StatusBadResponse
		}
	} else if r, ok := res.(*model.RpcResponse); ok {
		respBody = r
	} else {
		respBody.Data = res
		respBody.Message = "ok"
	}

	respMsg := &protocol.Message{
		Header: protocol.Header{
			Magic:      protocol.ProtocolMagic,
			Version:    reqHeader.Version,
			Serializer: reqHeader.Serializer,
			Type:       protocol.TypeResponse,
			Status:     headerStatus,
			RequestID:  reqHeader.RequestID,
		},
		Body: respBody,
	}
	frame, encErr := protocol.Encode(respMsg)
	if encErr != nil {
		releaseOnce()
		state.close()
		return
	}
	if err := state.writer.Enqueue(frame, func(error) { releaseOnce() }); err != nil {
		releaseOnce()
	}
}

func (s *TCPServer) handleV2Request(state *serverConnState, reqHeader protocol.Header, req *v2pb.RpcRequestEnvelope) {
	released := false
	releaseOnce := func() {
		if !released {
			released = true
			s.tracker.Release()
		}
	}

	respEnv := &v2pb.RpcResponseEnvelope{
		SchemaVersion: v2.SchemaVersionV1,
	}
	headerStatus := protocol.StatusOK

	var callErr error
	if req.GetSchemaVersion() != v2.SchemaVersionV1 {
		callErr = &errs.BadRequestError{
			Message: fmt.Sprintf("不支持的 V2 Schema 版本: %s", req.GetSchemaVersion()),
		}
	}

	var deadlineMs int64
	if callErr == nil {
		deadlineMs, callErr = parseV2Deadline(req)
	}

	if callErr == nil {
		cfg := s.currentConfig()
		pCtx := &filter.ProviderContext{
			Ctx:                 context.Background(),
			ServiceName:         req.GetService(),
			MethodName:          req.GetMethod(),
			RequestID:           reqHeader.RequestID,
			DeadlineEpochMillis: deadlineMs,
			Config:              cfg,
			RateLimiterManager:  s.rateLimitMgr,
			VerboseLogging:      s.verboseLogging,
		}
		res, err := filter.InvokeProvider(pCtx, func(fc *filter.ProviderContext) (any, error) {
			return s.v2Registry.Invoke(fc.Ctx, req)
		})
		if err != nil {
			callErr = err
		} else {
			pbResp, ok := res.(proto.Message)
			if !ok {
				callErr = fmt.Errorf("V2 服务返回非 proto.Message 类型")
			} else {
				payload, mErr := proto.Marshal(pbResp)
				if mErr != nil {
					callErr = mErr
				} else {
					respEnv.Status = v2pb.RpcResponseEnvelope_OK
					respEnv.Message = "ok"
					respEnv.ResponseType = string(pbResp.ProtoReflect().Descriptor().FullName())
					respEnv.Payload = payload
				}
			}
		}
	}

	if callErr != nil {
		respEnv.Message = callErr.Error()
		switch {
		case errs.IsRateLimited(callErr):
			respEnv.Status = v2pb.RpcResponseEnvelope_RATE_LIMITED
			headerStatus = protocol.StatusRateLimited
		case errs.IsDeadlineExceeded(callErr):
			respEnv.Status = v2pb.RpcResponseEnvelope_DEADLINE_EXCEEDED
			headerStatus = protocol.StatusDeadlineExceeded
		case errs.IsNotFound(callErr):
			respEnv.Status = v2pb.RpcResponseEnvelope_NOT_FOUND
			headerStatus = protocol.StatusBadRequest
		case errs.IsBadRequest(callErr):
			respEnv.Status = v2pb.RpcResponseEnvelope_BAD_REQUEST
			headerStatus = protocol.StatusBadRequest
		default:
			respEnv.Status = v2pb.RpcResponseEnvelope_INTERNAL_ERROR
			headerStatus = protocol.StatusBadResponse
		}
	}

	respMsg := &protocol.Message{
		Header: protocol.Header{
			Magic:      protocol.ProtocolMagic,
			Version:    protocol.ProtocolVersionV2,
			Serializer: protocol.CodecProtobufBinaryID,
			Type:       protocol.TypeResponse,
			Status:     headerStatus,
			RequestID:  reqHeader.RequestID,
		},
		Body: respEnv,
	}
	frame, encErr := protocol.Encode(respMsg)
	if encErr != nil {
		releaseOnce()
		state.close()
		return
	}
	if err := state.writer.Enqueue(frame, func(error) { releaseOnce() }); err != nil {
		releaseOnce()
	}
}

func (s *TCPServer) sendV1Draining(state *serverConnState, reqHeader protocol.Header) {
	respMsg := &protocol.Message{
		Header: protocol.Header{
			Magic:      protocol.ProtocolMagic,
			Version:    reqHeader.Version,
			Serializer: reqHeader.Serializer,
			Type:       protocol.TypeResponse,
			Status:     protocol.StatusServerDraining,
			RequestID:  reqHeader.RequestID,
		},
		Body: &model.RpcResponse{
			Message: "服务实例正在优雅下线，请切换其他实例",
		},
	}
	if frame, err := protocol.Encode(respMsg); err == nil {
		_ = state.writer.Enqueue(frame, nil)
	}
}

func (s *TCPServer) sendV2Draining(state *serverConnState, reqHeader protocol.Header) {
	respMsg := &protocol.Message{
		Header: protocol.Header{
			Magic:      protocol.ProtocolMagic,
			Version:    protocol.ProtocolVersionV2,
			Serializer: protocol.CodecProtobufBinaryID,
			Type:       protocol.TypeResponse,
			Status:     protocol.StatusServerDraining,
			RequestID:  reqHeader.RequestID,
		},
		Body: &v2pb.RpcResponseEnvelope{
			Status:        v2pb.RpcResponseEnvelope_SERVER_DRAINING,
			SchemaVersion: v2.SchemaVersionV1,
			Message:       "服务实例正在优雅下线，请切换其他实例",
		},
	}
	if frame, err := protocol.Encode(respMsg); err == nil {
		_ = state.writer.Enqueue(frame, nil)
	}
}

func parseV2Deadline(req *v2pb.RpcRequestEnvelope) (int64, error) {
	if req == nil || len(req.GetAttachments()) == 0 {
		return 0, nil
	}
	raw := strings.TrimSpace(req.GetAttachments()[v2.DeadlineAttachmentKey])
	if raw == "" {
		return 0, nil
	}
	v, err := strconv.ParseInt(raw, 10, 64)
	if err != nil {
		return 0, &errs.BadRequestError{Message: fmt.Sprintf("V2 Deadline 格式非法: %q", raw)}
	}
	return v, nil
}

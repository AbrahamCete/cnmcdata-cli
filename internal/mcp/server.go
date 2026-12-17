package mcp

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/AbrahamCete/cnmcdata-cli/internal/ckan"
)

const (
	defaultProtocolVersion      = "2025-06-18"
	maxFrameBytes               = 2 << 20 // 2 MiB symmetric JSON-RPC input cap per line (excluding trailing LF/CRLF)
	maxResponseFrameBytes       = 2 << 20 // 2 MiB symmetric JSON-RPC output line cap
	maxWriterQueueBytes         = 8 << 20 // 8 MiB aggregate queued outbound byte cap
	maxReadAheadBytes           = 1 << 20 // 1 MiB bounded single-queue stdin read-ahead byte budget
	maxReadAheadEvents          = 256
	ingressEventOverhead        = 64
	maxRequestIDBytes           = 256 // Maximum raw JSON-RPC request id token bytes
	maxConcurrentToolCalls      = 4
	maxInflightToolCalls        = 16
	defaultToolTimeout          = 25 * time.Second
	eofDrainTimeout             = 5 * time.Second
	defaultWriteProgressTimeout = 5 * time.Second
	defaultWriteShutdownTimeout = 150 * time.Millisecond
	writerQueueCapacity         = maxInflightToolCalls + 16
	maxJSONValidationDepth      = 64
	maxMCPObjectKeys            = 256
	maxMCPTotalMembers          = 4096
	maxMCPTotalTokens           = 16384
	maxMCPKeyBytes              = 1024
	maxMCPAggregateKeyBytes     = 64 << 10
	maxMCPNumberBytes           = 128
	maxErrorMessageBytes        = 512
)

const (
	handshakeUninitialized = iota
	handshakeInitializing
	handshakeReady
)

var (
	supportedProtocolVersions = map[string]bool{
		"2024-11-05": true,
		"2025-06-18": true,
	}
	errFrameTooLarge = errors.New("encoded frame exceeds maxResponseBytes")
)

type rpcResponse struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Result  any             `json:"result,omitempty"`
	Error   *rpcError       `json:"error,omitempty"`
}

type rpcError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

type toolAnnotations struct {
	ReadOnlyHint    bool `json:"readOnlyHint"`
	DestructiveHint bool `json:"destructiveHint"`
	IdempotentHint  bool `json:"idempotentHint"`
	OpenWorldHint   bool `json:"openWorldHint"`
}

type toolDefinition struct {
	Name        string          `json:"name"`
	Description string          `json:"description"`
	InputSchema map[string]any  `json:"inputSchema"`
	Annotations toolAnnotations `json:"annotations"`
}

type toolContent struct {
	Type string `json:"type"`
	Text string `json:"text"`
}

type toolCallResult struct {
	Content []toolContent `json:"content"`
	IsError bool          `json:"isError,omitempty"`
}

type readEvent struct {
	line     []byte
	tooLarge bool
	err      error
}

type outboundFrame struct {
	payload  []byte
	canceled *atomic.Bool
	onDone   func()
}

type activeRequestEntry struct {
	token          uint64
	cancel         context.CancelFunc
	clientCanceled *atomic.Bool
}

type serveOptions struct {
	toolTimeout          time.Duration
	eofDrainTimeout      time.Duration
	writeProgressTimeout time.Duration
	writeShutdownTimeout time.Duration
	maxResponseBytes     int
	maxQueueBytes        int
}

func defaultServeOptions() serveOptions {
	return serveOptions{
		toolTimeout:          defaultToolTimeout,
		eofDrainTimeout:      eofDrainTimeout,
		writeProgressTimeout: defaultWriteProgressTimeout,
		writeShutdownTimeout: defaultWriteShutdownTimeout,
		maxResponseBytes:     maxResponseFrameBytes,
		maxQueueBytes:        maxWriterQueueBytes,
	}
}

// ServeStdio runs a strictly read-only MCP JSON-RPC 2.0 server over stdin/stdout.
func ServeStdio(ctx context.Context, client *ckan.Client, version string, stdin io.Reader, stdout io.Writer) error {
	return serveStdio(ctx, client, version, stdin, stdout, defaultServeOptions())
}

// boundedEscapeBuffer writes UTF-8 JSON bytes while escaping display controls (DEL, C1, BiDi, U+2028/U+2029)
// and aborting immediately with errFrameTooLarge once the output would exceed limit bytes.
type boundedEscapeBuffer struct {
	buf   bytes.Buffer
	limit int
}

func (b *boundedEscapeBuffer) Write(p []byte) (int, error) {
	origLen := len(p)
	for len(p) > 0 {
		r, size := utf8.DecodeRune(p)
		if isDisplayControlRune(r) {
			if b.buf.Len()+6 > b.limit {
				return 0, errFrameTooLarge
			}
			fmt.Fprintf(&b.buf, "\\u%04x", r)
		} else {
			if b.buf.Len()+size > b.limit {
				return 0, errFrameTooLarge
			}
			b.buf.Write(p[:size])
		}
		p = p[size:]
	}
	return origLen, nil
}

func isDisplayControlRune(r rune) bool {
	return r == 0x7f ||
		(r >= 0x80 && r <= 0x9f) ||
		r == 0x061c ||
		r == 0x200e || r == 0x200f ||
		(r >= 0x202a && r <= 0x202e) ||
		(r >= 0x2066 && r <= 0x2069) ||
		r == 0x2028 || r == 0x2029
}

// boundedRawBuffer aborts encoding immediately once bytes exceed limit.
type boundedRawBuffer struct {
	buf   bytes.Buffer
	limit int
}

func (b *boundedRawBuffer) Write(p []byte) (int, error) {
	if b.buf.Len()+len(p) > b.limit {
		return 0, errFrameTooLarge
	}
	return b.buf.Write(p)
}

func boundErrorMessage(msg string) string {
	if len(msg) <= maxErrorMessageBytes {
		return msg
	}
	return msg[:maxErrorMessageBytes]
}

// ingressQueue implements a single byte-accounted stdin read-ahead queue (no secondary unbudgeted channel).
// Policy for a single large valid frame (> maxReadAheadBytes, <= maxFrameBytes): allowed to enter only when
// the queue is empty, and while held no further frames are read until the dispatcher pops it.
type ingressQueue struct {
	mu          sync.Mutex
	queue       []readEvent
	queuedBytes int
	readerDone  bool
	ready       chan struct{}
	spaceAvail  chan struct{}
}

func newIngressQueue() *ingressQueue {
	return &ingressQueue{
		ready:      make(chan struct{}, 1),
		spaceAvail: make(chan struct{}, 1),
	}
}

func signalChan(ch chan struct{}) {
	select {
	case ch <- struct{}{}:
	default:
	}
}

func (q *ingressQueue) push(ctx context.Context, ev readEvent) bool {
	evBytes := len(ev.line) + ingressEventOverhead
	for {
		q.mu.Lock()
		if len(q.queue) == 0 || (len(q.queue) < maxReadAheadEvents && q.queuedBytes+evBytes <= maxReadAheadBytes) {
			q.queue = append(q.queue, ev)
			q.queuedBytes += evBytes
			q.mu.Unlock()
			signalChan(q.ready)
			return true
		}
		q.mu.Unlock()
		select {
		case <-q.spaceAvail:
		case <-ctx.Done():
			return false
		}
	}
}

func (q *ingressQueue) closeWriter() {
	q.mu.Lock()
	q.readerDone = true
	q.mu.Unlock()
	signalChan(q.ready)
}

func (q *ingressQueue) pop(ctx context.Context) (readEvent, bool, bool) {
	for {
		q.mu.Lock()
		if len(q.queue) > 0 {
			ev := q.queue[0]
			q.queue[0] = readEvent{}
			q.queue = q.queue[1:]
			evBytes := len(ev.line) + ingressEventOverhead
			q.queuedBytes -= evBytes
			if q.queuedBytes < 0 {
				q.queuedBytes = 0
			}
			if len(q.queue) > 0 {
				signalChan(q.ready)
			}
			q.mu.Unlock()
			signalChan(q.spaceAvail)
			return ev, true, false
		}
		if q.readerDone {
			q.mu.Unlock()
			return readEvent{}, false, false
		}
		q.mu.Unlock()

		select {
		case <-q.ready:
		case <-ctx.Done():
			return readEvent{}, false, true
		}
	}
}

func serveStdio(ctx context.Context, client *ckan.Client, version string, stdin io.Reader, stdout io.Writer, opts serveOptions) error {
	if client == nil {
		client = ckan.NewClient()
	}
	if version == "" {
		version = "dev"
	}
	if opts.toolTimeout <= 0 {
		opts.toolTimeout = defaultToolTimeout
	}
	if opts.eofDrainTimeout <= 0 {
		opts.eofDrainTimeout = eofDrainTimeout
	}
	if opts.writeProgressTimeout <= 0 {
		opts.writeProgressTimeout = defaultWriteProgressTimeout
	}
	if opts.writeShutdownTimeout <= 0 {
		opts.writeShutdownTimeout = defaultWriteShutdownTimeout
	}
	if opts.maxResponseBytes <= 0 {
		opts.maxResponseBytes = maxResponseFrameBytes
	}
	if opts.maxQueueBytes <= 0 {
		opts.maxQueueBytes = maxWriterQueueBytes
	}

	sessionCtx, sessionCancel := context.WithCancel(ctx)
	defer sessionCancel()

	var writeErrMu sync.Mutex
	var fatalWriteErr error
	setWriteErr := func(err error) {
		writeErrMu.Lock()
		if fatalWriteErr == nil {
			fatalWriteErr = err
		}
		writeErrMu.Unlock()
	}
	getWriteErr := func() error {
		writeErrMu.Lock()
		defer writeErrMu.Unlock()
		return fatalWriteErr
	}

	outCh := make(chan outboundFrame, writerQueueCapacity)
	writerDone := make(chan struct{})

	var queueMu sync.Mutex
	queuedBytes := 0
	queueWake := make(chan struct{}, 1)
	notifyQueueWake := func() {
		select {
		case queueWake <- struct{}{}:
		default:
		}
	}

	stdinEOF := make(chan struct{})
	eofDrainExpired := make(chan struct{})
	go func() {
		select {
		case <-stdinEOF:
			timer := time.NewTimer(opts.eofDrainTimeout)
			defer timer.Stop()
			select {
			case <-timer.C:
				close(eofDrainExpired)
			case <-sessionCtx.Done():
			}
		case <-sessionCtx.Done():
		}
	}()

	// Blocked-writer / no-forward-progress watchdog independent of observing stdin EOF.
	writeStart := make(chan struct{})
	writeEnd := make(chan struct{})
	go func() {
		for {
			select {
			case <-writeStart:
				timer := time.NewTimer(opts.writeProgressTimeout)
				select {
				case <-writeEnd:
					timer.Stop()
				case <-sessionCtx.Done():
					timer.Stop()
					return
				case <-timer.C:
					setWriteErr(errors.New("stdout write blocked: no forward progress before deadline"))
					sessionCancel()
					return
				}
			case <-writerDone:
				return
			case <-sessionCtx.Done():
				return
			}
		}
	}()

	go func() {
		defer close(writerDone)
		for frame := range outCh {
			skip := frame.canceled != nil && frame.canceled.Load()
			if !skip && getWriteErr() == nil {
				started := false
				select {
				case writeStart <- struct{}{}:
					started = true
				case <-sessionCtx.Done():
				}
				if _, err := stdout.Write(frame.payload); err != nil {
					setWriteErr(err)
					sessionCancel()
				}
				if started {
					select {
					case writeEnd <- struct{}{}:
					case <-sessionCtx.Done():
					}
				}
			}
			if frame.onDone != nil {
				frame.onDone()
			}
			queueMu.Lock()
			queuedBytes -= len(frame.payload)
			if queuedBytes < 0 {
				queuedBytes = 0
			}
			queueMu.Unlock()
			notifyQueueWake()
		}
	}()

	encodeBounded := func(resp rpcResponse) ([]byte, error) {
		bb := &boundedEscapeBuffer{limit: opts.maxResponseBytes}
		enc := json.NewEncoder(bb)
		enc.SetEscapeHTML(false)
		if err := enc.Encode(resp); err != nil {
			return nil, err
		}
		return bb.buf.Bytes(), nil
	}

	encodeFrame := func(resp rpcResponse) ([]byte, error) {
		if resp.Error != nil {
			resp.Error = &rpcError{
				Code:    resp.Error.Code,
				Message: boundErrorMessage(resp.Error.Message),
			}
		}
		payload, err := encodeBounded(resp)
		if err == nil {
			return payload, nil
		}
		if !errors.Is(err, errFrameTooLarge) {
			return nil, err
		}
		// Reserve tool-result fallback strictly for tool results; protocol errors MUST remain JSON-RPC errors.
		if resp.Error != nil {
			fallbackErr := rpcResponse{
				JSONRPC: "2.0",
				ID:      resp.ID,
				Error: &rpcError{
					Code:    resp.Error.Code,
					Message: "error diagnostic exceeded output size limit",
				},
			}
			return encodeBounded(fallbackErr)
		}
		fallbackTool := toolJSONResponse(resp.ID, map[string]any{
			"error": map[string]any{
				"code":    "response_too_large",
				"message": fmt.Sprintf("response exceeded %d-byte output limit; retry with a smaller limit or narrower filter", opts.maxResponseBytes),
			},
		}, true, opts.maxResponseBytes)
		return encodeBounded(fallbackTool)
	}

	sendWithLifecycle := func(resp rpcResponse, canceled *atomic.Bool, onDone func()) error {
		if err := getWriteErr(); err != nil {
			return err
		}
		payload, err := encodeFrame(resp)
		if err != nil {
			return err
		}

		// Enforce aggregate queued outbound byte cap while remaining responsive to EOF timeout & cancellation.
		for {
			queueMu.Lock()
			if queuedBytes == 0 || queuedBytes+len(payload) <= opts.maxQueueBytes {
				queuedBytes += len(payload)
				queueMu.Unlock()
				break
			}
			queueMu.Unlock()
			select {
			case <-queueWake:
			case <-writerDone:
				if err := getWriteErr(); err != nil {
					return err
				}
				return io.ErrClosedPipe
			case <-eofDrainExpired:
				err := errors.New("stdout write backpressure timed out during EOF shutdown")
				setWriteErr(err)
				sessionCancel()
				return err
			case <-sessionCtx.Done():
				if werr := getWriteErr(); werr != nil {
					return werr
				}
				return sessionCtx.Err()
			}
		}

		frame := outboundFrame{
			payload:  payload,
			canceled: canceled,
			onDone:   onDone,
		}
		select {
		case outCh <- frame:
			return nil
		case <-writerDone:
			queueMu.Lock()
			queuedBytes -= len(payload)
			if queuedBytes < 0 {
				queuedBytes = 0
			}
			queueMu.Unlock()
			notifyQueueWake()
			if err := getWriteErr(); err != nil {
				return err
			}
			return io.ErrClosedPipe
		case <-eofDrainExpired:
			queueMu.Lock()
			queuedBytes -= len(payload)
			if queuedBytes < 0 {
				queuedBytes = 0
			}
			queueMu.Unlock()
			notifyQueueWake()
			err := errors.New("stdout write backpressure timed out during EOF shutdown")
			setWriteErr(err)
			sessionCancel()
			return err
		case <-sessionCtx.Done():
			queueMu.Lock()
			queuedBytes -= len(payload)
			if queuedBytes < 0 {
				queuedBytes = 0
			}
			queueMu.Unlock()
			notifyQueueWake()
			if werr := getWriteErr(); werr != nil {
				return werr
			}
			return sessionCtx.Err()
		}
	}

	sendUnreserved := func(resp rpcResponse) error {
		return sendWithLifecycle(resp, nil, nil)
	}

	iq := newIngressQueue()
	go readFramesIntoQueue(sessionCtx, stdin, iq, stdinEOF)

	var inflightMu sync.Mutex
	activeIDs := map[string]activeRequestEntry{}
	inflightTools := 0
	var tokenSeq atomic.Uint64
	sem := make(chan struct{}, maxConcurrentToolCalls)
	var wg sync.WaitGroup
	handshakePhase := handshakeUninitialized

	waitWorkers := func(deadline time.Time, boundedDrain bool) bool {
		done := make(chan struct{})
		go func() {
			wg.Wait()
			close(done)
		}()
		if !boundedDrain {
			sessionCancel()
			<-done
			return false
		}
		remaining := time.Until(deadline)
		if remaining <= 0 {
			sessionCancel()
			<-done
			return true
		}
		timer := time.NewTimer(remaining)
		defer timer.Stop()
		select {
		case <-done:
			return false
		case <-ctx.Done():
			sessionCancel()
			<-done
			return false
		case <-timer.C:
			sessionCancel()
			<-done
			return true
		}
	}

	shutdown := func(drain time.Duration) error {
		boundedDrain := drain > 0
		var deadline time.Time
		if boundedDrain {
			deadline = time.Now().Add(drain)
		}
		workersTimedOut := waitWorkers(deadline, boundedDrain)
		close(outCh)

		if boundedDrain && ctx.Err() == nil {
			flushWait := time.Until(deadline)
			if flushWait < opts.writeShutdownTimeout {
				flushWait = opts.writeShutdownTimeout
			}
			timer := time.NewTimer(flushWait)
			defer timer.Stop()
			select {
			case <-writerDone:
				if werr := getWriteErr(); werr != nil {
					return werr
				}
				if workersTimedOut {
					return errors.New("in-flight tool workers timed out during EOF shutdown")
				}
				return nil
			case <-ctx.Done():
			case <-timer.C:
				sessionCancel()
				if werr := getWriteErr(); werr != nil {
					return werr
				}
				return errors.New("stdout flush timed out during EOF shutdown")
			}
		}

		timer := time.NewTimer(opts.writeShutdownTimeout)
		defer timer.Stop()
		select {
		case <-writerDone:
			return getWriteErr()
		case <-timer.C:
			if werr := getWriteErr(); werr != nil {
				return werr
			}
			return errors.New("stdout flush aborted on shutdown with pending output")
		}
	}

	for {
		ev, ok, canceled := iq.pop(sessionCtx)
		if canceled {
			return shutdown(0)
		}
		if !ok {
			return shutdown(opts.eofDrainTimeout)
		}

		if ev.err != nil {
			if werr := shutdown(0); werr != nil {
				return werr
			}
			return ev.err
		}
		if ev.tooLarge {
			if err := sendUnreserved(rpcResponse{
				JSONRPC: "2.0",
				ID:      json.RawMessage("null"),
				Error:   &rpcError{Code: -32600, Message: fmt.Sprintf("invalid request: frame exceeds %d-byte limit", maxFrameBytes)},
			}); err != nil {
				if werr := shutdown(0); werr != nil {
					return werr
				}
				return err
			}
			continue
		}

		trimmed := trimJSONWhitespace(ev.line)
		if len(trimmed) == 0 {
			continue
		}
		if !utf8.Valid(trimmed) {
			if err := sendUnreserved(rpcResponse{JSONRPC: "2.0", ID: json.RawMessage("null"), Error: &rpcError{Code: -32700, Message: "parse error: invalid UTF-8"}}); err != nil {
				if werr := shutdown(0); werr != nil {
					return werr
				}
				return err
			}
			continue
		}

		env, parseCode, parseErr := validateAndExtractMCPFrame(sessionCtx, trimmed)
		if parseErr != nil {
			if sessionCtx.Err() != nil {
				return shutdown(0)
			}
			if err := sendUnreserved(rpcResponse{JSONRPC: "2.0", ID: json.RawMessage("null"), Error: &rpcError{Code: parseCode, Message: parseErr.Error()}}); err != nil {
				if werr := shutdown(0); werr != nil {
					return werr
				}
				return err
			}
			continue
		}

		var jrpc string
		if !env.hasJSONRPC || json.Unmarshal(env.jsonrpc, &jrpc) != nil || jrpc != "2.0" {
			if err := sendUnreserved(rpcResponse{JSONRPC: "2.0", ID: json.RawMessage("null"), Error: &rpcError{Code: -32600, Message: `invalid request: jsonrpc must be "2.0"`}}); err != nil {
				if werr := shutdown(0); werr != nil {
					return werr
				}
				return err
			}
			continue
		}
		var method string
		if !env.hasMethod || json.Unmarshal(env.method, &method) != nil || strings.TrimSpace(method) == "" {
			if err := sendUnreserved(rpcResponse{JSONRPC: "2.0", ID: json.RawMessage("null"), Error: &rpcError{Code: -32600, Message: "invalid request: method must be a non-empty string"}}); err != nil {
				if werr := shutdown(0); werr != nil {
					return werr
				}
				return err
			}
			continue
		}

		if !env.hasID {
			switch method {
			case "notifications/initialized":
				if handshakePhase == handshakeInitializing {
					validNotif := true
					if env.hasParams {
						if err := validateEmptyObjectParams(env.params); err != nil {
							validNotif = false
						}
					}
					if validNotif {
						handshakePhase = handshakeReady
					}
				}
			case "notifications/cancelled":
				if env.hasParams {
					if key, ok := parseCancelledNotificationParams(env.params); ok {
						inflightMu.Lock()
						if entry, exists := activeIDs[key]; exists {
							entry.clientCanceled.Store(true)
							if entry.cancel != nil {
								entry.cancel()
							}
						}
						inflightMu.Unlock()
					}
				}
			}
			continue
		}

		idRaw := env.id
		idKey, validID := canonicalRequestID(idRaw)
		if !validID {
			if err := sendUnreserved(rpcResponse{JSONRPC: "2.0", ID: json.RawMessage("null"), Error: &rpcError{Code: -32600, Message: "invalid request: id must be a string or integer"}}); err != nil {
				if werr := shutdown(0); werr != nil {
					return werr
				}
				return err
			}
			continue
		}

		// Reserve EVERY accepted request ID before dispatch (independently of tool concurrency)
		// and hold the reservation until the response is written, suppressed, or fails.
		tok := tokenSeq.Add(1)
		clientCanceled := &atomic.Bool{}
		inflightMu.Lock()
		if _, dup := activeIDs[idKey]; dup {
			inflightMu.Unlock()
			if err := sendUnreserved(rpcResponse{JSONRPC: "2.0", ID: json.RawMessage("null"), Error: &rpcError{Code: -32600, Message: "invalid request: duplicate in-flight request id"}}); err != nil {
				if werr := shutdown(0); werr != nil {
					return werr
				}
				return err
			}
			continue
		}
		activeIDs[idKey] = activeRequestEntry{token: tok, clientCanceled: clientCanceled}
		inflightMu.Unlock()

		var releaseOnce sync.Once
		var reqCancel context.CancelFunc
		releaseID := func() {
			releaseOnce.Do(func() {
				if reqCancel != nil {
					reqCancel()
				}
				inflightMu.Lock()
				if cur, exists := activeIDs[idKey]; exists && cur.token == tok {
					delete(activeIDs, idKey)
				}
				inflightMu.Unlock()
			})
		}
		sendReserved := func(resp rpcResponse) error {
			if err := sendWithLifecycle(resp, clientCanceled, releaseID); err != nil {
				releaseID()
				return err
			}
			return nil
		}

		switch method {
		case "initialize":
			if handshakePhase != handshakeUninitialized {
				if err := sendReserved(rpcResponse{JSONRPC: "2.0", ID: idRaw, Error: &rpcError{Code: -32600, Message: "invalid request: server already initialized"}}); err != nil {
					if werr := shutdown(0); werr != nil {
						return werr
					}
					return err
				}
				continue
			}
			resp, okInit := handleInitialize(idRaw, version, env.params, env.hasParams)
			if okInit {
				handshakePhase = handshakeInitializing
			}
			if err := sendReserved(resp); err != nil {
				if werr := shutdown(0); werr != nil {
					return werr
				}
				return err
			}

		case "notifications/initialized":
			if err := sendReserved(rpcResponse{JSONRPC: "2.0", ID: idRaw, Error: &rpcError{Code: -32600, Message: "invalid request: notifications/initialized must not include an id"}}); err != nil {
				if werr := shutdown(0); werr != nil {
					return werr
				}
				return err
			}

		case "ping":
			if env.hasParams {
				if err := validateEmptyObjectParams(env.params); err != nil {
					if serr := sendReserved(rpcResponse{JSONRPC: "2.0", ID: idRaw, Error: &rpcError{Code: -32602, Message: "invalid ping params: " + err.Error()}}); serr != nil {
						if werr := shutdown(0); werr != nil {
							return werr
						}
						return serr
					}
					continue
				}
			}
			if err := sendReserved(rpcResponse{JSONRPC: "2.0", ID: idRaw, Result: map[string]any{}}); err != nil {
				if werr := shutdown(0); werr != nil {
					return werr
				}
				return err
			}

		case "tools/list":
			if handshakePhase == handshakeUninitialized {
				if err := sendReserved(rpcResponse{JSONRPC: "2.0", ID: idRaw, Error: &rpcError{Code: -32600, Message: "invalid request: server not initialized"}}); err != nil {
					if werr := shutdown(0); werr != nil {
						return werr
					}
					return err
				}
				continue
			}
			if handshakePhase != handshakeReady {
				if err := sendReserved(rpcResponse{JSONRPC: "2.0", ID: idRaw, Error: &rpcError{Code: -32600, Message: "invalid request: server awaiting notifications/initialized"}}); err != nil {
					if werr := shutdown(0); werr != nil {
						return werr
					}
					return err
				}
				continue
			}
			if env.hasParams {
				if err := validateToolsListParams(env.params); err != nil {
					if serr := sendReserved(rpcResponse{JSONRPC: "2.0", ID: idRaw, Error: &rpcError{Code: -32602, Message: "invalid tools/list params: " + err.Error()}}); serr != nil {
						if werr := shutdown(0); werr != nil {
							return werr
						}
						return serr
					}
					continue
				}
			}
			if err := sendReserved(rpcResponse{JSONRPC: "2.0", ID: idRaw, Result: map[string]any{"tools": listTools()}}); err != nil {
				if werr := shutdown(0); werr != nil {
					return werr
				}
				return err
			}

		case "tools/call":
			if handshakePhase == handshakeUninitialized {
				if err := sendReserved(rpcResponse{JSONRPC: "2.0", ID: idRaw, Error: &rpcError{Code: -32600, Message: "invalid request: server not initialized"}}); err != nil {
					if werr := shutdown(0); werr != nil {
						return werr
					}
					return err
				}
				continue
			}
			if handshakePhase != handshakeReady {
				if err := sendReserved(rpcResponse{JSONRPC: "2.0", ID: idRaw, Error: &rpcError{Code: -32600, Message: "invalid request: server awaiting notifications/initialized"}}); err != nil {
					if werr := shutdown(0); werr != nil {
						return werr
					}
					return err
				}
				continue
			}
			if !env.hasParams {
				if err := sendReserved(rpcResponse{JSONRPC: "2.0", ID: idRaw, Error: &rpcError{Code: -32602, Message: "invalid tools/call params: missing params"}}); err != nil {
					if werr := shutdown(0); werr != nil {
						return werr
					}
					return err
				}
				continue
			}

			inflightMu.Lock()
			if inflightTools >= maxInflightToolCalls {
				inflightMu.Unlock()
				if err := sendReserved(rpcResponse{JSONRPC: "2.0", ID: idRaw, Error: &rpcError{Code: -32000, Message: "server busy: too many concurrent tool calls"}}); err != nil {
					if werr := shutdown(0); werr != nil {
						return werr
					}
					return err
				}
				continue
			}
			inflightTools++
			reqCtx, cancel := context.WithTimeout(sessionCtx, opts.toolTimeout)
			reqCancel = cancel
			if cur, exists := activeIDs[idKey]; exists && cur.token == tok {
				cur.cancel = cancel
				activeIDs[idKey] = cur
			}
			inflightMu.Unlock()

			idCopy := append(json.RawMessage(nil), idRaw...)
			paramsCopy := append(json.RawMessage(nil), env.params...)

			wg.Add(1)
			go func() {
				defer wg.Done()
				defer func() {
					inflightMu.Lock()
					inflightTools--
					inflightMu.Unlock()
				}()
				handedOff := false
				defer func() {
					if !handedOff {
						releaseID()
					}
				}()

				select {
				case sem <- struct{}{}:
					defer func() { <-sem }()
				case <-reqCtx.Done():
					if !clientCanceled.Load() && sessionCtx.Err() == nil && errors.Is(reqCtx.Err(), context.DeadlineExceeded) {
						if err := sendWithLifecycle(toolJSONResponse(idCopy, map[string]any{
							"error": map[string]any{
								"code":    "timeout",
								"message": "tool call timed out waiting for execution slot",
							},
						}, true, opts.maxResponseBytes), clientCanceled, releaseID); err == nil {
							handedOff = true
						}
					}
					return
				}

				resp := handleToolCall(reqCtx, client, idCopy, paramsCopy, opts.maxResponseBytes)
				if clientCanceled.Load() || sessionCtx.Err() != nil {
					return
				}
				if errors.Is(reqCtx.Err(), context.DeadlineExceeded) {
					if err := sendWithLifecycle(toolJSONResponse(idCopy, map[string]any{
						"error": map[string]any{
							"code":    "timeout",
							"message": "tool call timed out",
						},
					}, true, opts.maxResponseBytes), clientCanceled, releaseID); err == nil {
						handedOff = true
					}
					return
				}
				if reqCtx.Err() != nil {
					return
				}
				if err := sendWithLifecycle(resp, clientCanceled, releaseID); err == nil {
					handedOff = true
				}
			}()

		default:
			if err := sendReserved(rpcResponse{JSONRPC: "2.0", ID: idRaw, Error: &rpcError{Code: -32601, Message: "method not found"}}); err != nil {
				if werr := shutdown(0); werr != nil {
					return werr
				}
				return err
			}
		}
	}
}

func readFramesIntoQueue(ctx context.Context, r io.Reader, iq *ingressQueue, stdinEOF chan<- struct{}) {
	defer iq.closeWriter()
	var eofOnce sync.Once
	signalEOF := func() {
		eofOnce.Do(func() {
			if stdinEOF != nil {
				close(stdinEOF)
			}
		})
	}
	br := bufio.NewReaderSize(r, 64*1024)
	var buf bytes.Buffer

	for {
		buf.Reset()
		tooLarge := false
		for {
			chunk, err := br.ReadSlice('\n')
			if errors.Is(err, bufio.ErrBufferFull) {
				if !tooLarge {
					if buf.Len()+len(chunk) > maxFrameBytes+2 {
						tooLarge = true
						buf.Reset()
					} else {
						buf.Write(chunk)
					}
				}
				continue
			}
			if err != nil {
				if !tooLarge {
					if buf.Len()+len(chunk) > maxFrameBytes {
						tooLarge = true
						buf.Reset()
					} else {
						buf.Write(chunk)
					}
				}
				if errors.Is(err, io.EOF) {
					signalEOF()
					if tooLarge {
						iq.push(ctx, readEvent{tooLarge: true})
					} else if buf.Len() > 0 {
						line := append([]byte(nil), buf.Bytes()...)
						iq.push(ctx, readEvent{line: line})
					}
					return
				}
				iq.push(ctx, readEvent{err: err})
				return
			}

			if !tooLarge {
				if len(chunk) > 0 && chunk[len(chunk)-1] == '\n' {
					chunk = chunk[:len(chunk)-1]
				}
				if buf.Len()+len(chunk) > maxFrameBytes+1 {
					tooLarge = true
					buf.Reset()
				} else {
					buf.Write(chunk)
					b := buf.Bytes()
					if len(b) > 0 && b[len(b)-1] == '\r' {
						buf.Truncate(len(b) - 1)
					}
					if buf.Len() > maxFrameBytes {
						tooLarge = true
						buf.Reset()
					}
				}
			}

			ev := readEvent{tooLarge: tooLarge}
			if !tooLarge {
				ev.line = append([]byte(nil), buf.Bytes()...)
			}
			if !iq.push(ctx, ev) {
				return
			}
			break
		}
	}
}

type mcpEnvelope struct {
	hasJSONRPC bool
	jsonrpc    json.RawMessage
	hasMethod  bool
	method     json.RawMessage
	hasID      bool
	id         json.RawMessage
	hasParams  bool
	params     json.RawMessage
}

// validateAndExtractMCPFrame performs a single-pass, zero-copy validation of an entire JSON-RPC
// request frame BEFORE any map allocation or value copy:
//   - enforces full-frame nesting depth <= maxJSONValidationDepth (root '{' is depth 1) across
//     the envelope, extensions, params, _meta, and notifications;
//   - enforces per-object key caps, aggregate member/token caps, key-byte caps, and number-byte caps;
//   - detects duplicate keys at every depth without echoing raw keys;
//   - rejects unpaired UTF-16 surrogate escapes and reserved response keys ("result", "error");
//   - extracts only the 4 known top-level slices ("jsonrpc", "method", "id", "params") without
//     allocating maps or copies for arbitrary extension fields.
func validateAndExtractMCPFrame(ctx context.Context, raw []byte) (mcpEnvelope, int, error) {
	if len(raw) == 0 {
		return mcpEnvelope{}, -32700, errors.New("parse error: empty JSON frame")
	}
	// If root is not '{', distinguish malformed JSON (-32700) from valid non-object JSON (-32600).
	if raw[0] != '{' {
		if !json.Valid(raw) {
			return mcpEnvelope{}, -32700, errors.New("parse error: malformed JSON")
		}
		return mcpEnvelope{}, -32600, errors.New("invalid request: expected JSON object")
	}

	type frame struct {
		kind     byte // '{' or '['
		state    byte // 0: start, 1: expect ':', 2: expect val, 3: expect ',' or close
		seenKeys map[string]struct{}
		topKey   string
		valStart int
		capture  bool
	}

	var env mcpEnvelope
	var stack []frame
	i := 0
	n := len(raw)
	totalMembers := 0
	totalTokens := 0
	totalKeyBytes := 0
	sawRoot := false

	skipWS := func() {
		for i < n && isJSONWhitespace(raw[i]) {
			i++
		}
	}

	bumpToken := func() error {
		totalTokens++
		if totalTokens > maxMCPTotalTokens {
			return errors.New("invalid request: JSON token safety limit exceeded")
		}
		if ctx != nil && totalTokens&0xff == 0 {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		return nil
	}

	bumpMember := func() error {
		totalMembers++
		if totalMembers > maxMCPTotalMembers {
			return errors.New("invalid request: JSON member/element safety limit exceeded")
		}
		return nil
	}

	finishValue := func(endPos int) {
		if len(stack) == 0 {
			sawRoot = true
			return
		}
		top := &stack[len(stack)-1]
		if len(stack) == 1 && top.kind == '{' && top.capture {
			slice := raw[top.valStart:endPos]
			switch top.topKey {
			case "jsonrpc":
				env.hasJSONRPC = true
				env.jsonrpc = slice
			case "method":
				env.hasMethod = true
				env.method = slice
			case "id":
				env.hasID = true
				env.id = slice
			case "params":
				env.hasParams = true
				env.params = slice
			}
			top.capture = false
			top.topKey = ""
		}
		top.state = 3
	}

	for {
		skipWS()
		if len(stack) == 0 {
			if sawRoot {
				if i < n {
					return mcpEnvelope{}, -32700, errors.New("parse error: trailing tokens")
				}
				return env, 0, nil
			}
			if i >= n {
				return mcpEnvelope{}, -32700, errors.New("parse error: truncated JSON")
			}
		} else {
			if i >= n {
				return mcpEnvelope{}, -32700, errors.New("parse error: truncated JSON")
			}
			top := &stack[len(stack)-1]
			if top.kind == '{' {
				switch top.state {
				case 0:
					if raw[i] == '}' {
						if err := bumpToken(); err != nil {
							return mcpEnvelope{}, -32600, err
						}
						i++
						stack = stack[:len(stack)-1]
						finishValue(i)
						continue
					}
					if raw[i] != '"' {
						return mcpEnvelope{}, -32700, errors.New("parse error: malformed JSON")
					}
					if err := bumpToken(); err != nil {
						return mcpEnvelope{}, -32600, err
					}
					end, hasEsc, code, err := scanMCPJSONString(raw, i)
					if err != nil {
						return mcpEnvelope{}, code, err
					}
					rawKeyLen := end - i - 2
					if rawKeyLen > maxMCPKeyBytes {
						return mcpEnvelope{}, -32600, errors.New("invalid request: object key exceeds length limit")
					}
					totalKeyBytes += rawKeyLen
					if totalKeyBytes > maxMCPAggregateKeyBytes {
						return mcpEnvelope{}, -32600, errors.New("invalid request: aggregate key bytes exceeded")
					}
					var key string
					if !hasEsc {
						key = string(raw[i+1 : end-1])
					} else {
						if err := json.Unmarshal(raw[i:end], &key); err != nil {
							return mcpEnvelope{}, -32700, errors.New("parse error: malformed JSON")
						}
					}
					if _, dup := top.seenKeys[key]; dup {
						return mcpEnvelope{}, -32600, errors.New("invalid request: duplicate key")
					}
					if len(top.seenKeys) >= maxMCPObjectKeys {
						return mcpEnvelope{}, -32600, errors.New("invalid request: object key limit exceeded")
					}
					if err := bumpMember(); err != nil {
						return mcpEnvelope{}, -32600, err
					}
					top.seenKeys[key] = struct{}{}
					if len(stack) == 1 {
						if key == "result" {
							return mcpEnvelope{}, -32600, errors.New(`invalid request: reserved response field "result" is not allowed`)
						}
						if key == "error" {
							return mcpEnvelope{}, -32600, errors.New(`invalid request: reserved response field "error" is not allowed`)
						}
						if key == "jsonrpc" || key == "method" || key == "id" || key == "params" {
							top.topKey = key
							top.capture = true
						}
					}
					top.state = 1
					i = end
					continue
				case 1:
					if raw[i] != ':' {
						return mcpEnvelope{}, -32700, errors.New("parse error: malformed JSON")
					}
					i++
					top.state = 2
					continue
				case 3:
					if raw[i] == '}' {
						if err := bumpToken(); err != nil {
							return mcpEnvelope{}, -32600, err
						}
						i++
						stack = stack[:len(stack)-1]
						finishValue(i)
						continue
					}
					if raw[i] != ',' {
						return mcpEnvelope{}, -32700, errors.New("parse error: malformed JSON")
					}
					i++
					skipWS()
					if i >= n || raw[i] != '"' {
						return mcpEnvelope{}, -32700, errors.New("parse error: malformed JSON")
					}
					top.state = 0
					continue
				}
			} else { // '['
				switch top.state {
				case 0:
					if raw[i] == ']' {
						if err := bumpToken(); err != nil {
							return mcpEnvelope{}, -32600, err
						}
						i++
						stack = stack[:len(stack)-1]
						finishValue(i)
						continue
					}
					if err := bumpMember(); err != nil {
						return mcpEnvelope{}, -32600, err
					}
				case 3:
					if raw[i] == ']' {
						if err := bumpToken(); err != nil {
							return mcpEnvelope{}, -32600, err
						}
						i++
						stack = stack[:len(stack)-1]
						finishValue(i)
						continue
					}
					if raw[i] != ',' {
						return mcpEnvelope{}, -32700, errors.New("parse error: malformed JSON")
					}
					i++
					skipWS()
					if i >= n || raw[i] == ']' {
						return mcpEnvelope{}, -32700, errors.New("parse error: malformed JSON")
					}
					if err := bumpMember(); err != nil {
						return mcpEnvelope{}, -32600, err
					}
				}
			}
		}

		if len(stack) == 1 && stack[0].kind == '{' && stack[0].capture {
			stack[0].valStart = i
		}
		if err := bumpToken(); err != nil {
			return mcpEnvelope{}, -32600, err
		}
		switch raw[i] {
		case '{':
			if len(stack) >= maxJSONValidationDepth {
				return mcpEnvelope{}, -32600, errors.New("invalid request: JSON nesting depth exceeded")
			}
			stack = append(stack, frame{
				kind:     '{',
				state:    0,
				seenKeys: make(map[string]struct{}),
			})
			i++
		case '[':
			if len(stack) >= maxJSONValidationDepth {
				return mcpEnvelope{}, -32600, errors.New("invalid request: JSON nesting depth exceeded")
			}
			stack = append(stack, frame{kind: '[', state: 0})
			i++
		case '"':
			end, _, code, err := scanMCPJSONString(raw, i)
			if err != nil {
				return mcpEnvelope{}, code, err
			}
			i = end
			finishValue(i)
		case 't':
			if i+4 > n || string(raw[i:i+4]) != "true" {
				return mcpEnvelope{}, -32700, errors.New("parse error: malformed JSON")
			}
			i += 4
			finishValue(i)
		case 'f':
			if i+5 > n || string(raw[i:i+5]) != "false" {
				return mcpEnvelope{}, -32700, errors.New("parse error: malformed JSON")
			}
			i += 5
			finishValue(i)
		case 'n':
			if i+4 > n || string(raw[i:i+4]) != "null" {
				return mcpEnvelope{}, -32700, errors.New("parse error: malformed JSON")
			}
			i += 4
			finishValue(i)
		default:
			if raw[i] == '-' || (raw[i] >= '0' && raw[i] <= '9') {
				end, err := scanMCPJSONNumber(raw, i)
				if err != nil {
					return mcpEnvelope{}, -32700, errors.New("parse error: malformed JSON")
				}
				if end-i > maxMCPNumberBytes {
					return mcpEnvelope{}, -32600, errors.New("invalid request: number token exceeds length limit")
				}
				i = end
				finishValue(i)
			} else {
				return mcpEnvelope{}, -32700, errors.New("parse error: malformed JSON")
			}
		}
	}
}

func scanMCPJSONString(raw []byte, start int) (end int, hasEsc bool, errCode int, err error) {
	n := len(raw)
	if start >= n || raw[start] != '"' {
		return 0, false, -32700, errors.New("parse error: malformed JSON")
	}
	for i := start + 1; i < n; i++ {
		c := raw[i]
		if c == '"' {
			return i + 1, hasEsc, 0, nil
		}
		if c < 0x20 {
			return 0, false, -32700, errors.New("parse error: malformed JSON")
		}
		if c != '\\' {
			continue
		}
		hasEsc = true
		i++
		if i >= n {
			return 0, false, -32700, errors.New("parse error: malformed JSON")
		}
		switch raw[i] {
		case '"', '\\', '/', 'b', 'f', 'n', 'r', 't':
		case 'u':
			if i+5 > n {
				return 0, false, -32700, errors.New("parse error: malformed JSON")
			}
			u1, ok := parseMCPHex4(raw[i+1 : i+5])
			if !ok {
				return 0, false, -32700, errors.New("parse error: malformed JSON")
			}
			if u1 >= 0xD800 && u1 <= 0xDBFF {
				if i+11 > n || raw[i+5] != '\\' || raw[i+6] != 'u' {
					return 0, false, -32600, errors.New("invalid request: unpaired UTF-16 surrogate escape")
				}
				u2, ok2 := parseMCPHex4(raw[i+7 : i+11])
				if !ok2 || u2 < 0xDC00 || u2 > 0xDFFF {
					return 0, false, -32600, errors.New("invalid request: unpaired UTF-16 surrogate escape")
				}
				i += 10
			} else if u1 >= 0xDC00 && u1 <= 0xDFFF {
				return 0, false, -32600, errors.New("invalid request: unpaired UTF-16 surrogate escape")
			} else {
				i += 4
			}
		default:
			return 0, false, -32700, errors.New("parse error: malformed JSON")
		}
	}
	return 0, false, -32700, errors.New("parse error: malformed JSON")
}

func parseMCPHex4(b []byte) (uint16, bool) {
	if len(b) != 4 {
		return 0, false
	}
	var v uint16
	for i := 0; i < 4; i++ {
		c := b[i]
		var d uint16
		switch {
		case c >= '0' && c <= '9':
			d = uint16(c - '0')
		case c >= 'a' && c <= 'f':
			d = uint16(c-'a') + 10
		case c >= 'A' && c <= 'F':
			d = uint16(c-'A') + 10
		default:
			return 0, false
		}
		v = (v << 4) | d
	}
	return v, true
}

func scanMCPJSONNumber(raw []byte, start int) (int, error) {
	n := len(raw)
	i := start
	if i < n && raw[i] == '-' {
		i++
	}
	if i >= n {
		return 0, errors.New("malformed JSON number")
	}
	if raw[i] == '0' {
		i++
	} else if raw[i] >= '1' && raw[i] <= '9' {
		i++
		for i < n && raw[i] >= '0' && raw[i] <= '9' {
			i++
		}
	} else {
		return 0, errors.New("malformed JSON number")
	}
	if i < n && raw[i] == '.' {
		i++
		if i >= n || raw[i] < '0' || raw[i] > '9' {
			return 0, errors.New("malformed JSON number")
		}
		for i < n && raw[i] >= '0' && raw[i] <= '9' {
			i++
		}
	}
	if i < n && (raw[i] == 'e' || raw[i] == 'E') {
		i++
		if i < n && (raw[i] == '+' || raw[i] == '-') {
			i++
		}
		if i >= n || raw[i] < '0' || raw[i] > '9' {
			return 0, errors.New("malformed JSON number")
		}
		for i < n && raw[i] >= '0' && raw[i] <= '9' {
			i++
		}
	}
	return i, nil
}

func trimJSONWhitespace(b []byte) []byte {
	start := 0
	for start < len(b) && isJSONWhitespace(b[start]) {
		start++
	}
	end := len(b)
	for end > start && isJSONWhitespace(b[end-1]) {
		end--
	}
	return b[start:end]
}

func isJSONWhitespace(c byte) bool {
	return c == ' ' || c == '\t' || c == '\r' || c == '\n'
}

func canonicalRequestID(raw json.RawMessage) (string, bool) {
	trimmed := trimJSONWhitespace(raw)
	if len(trimmed) == 0 || len(trimmed) > maxRequestIDBytes || bytes.Equal(trimmed, []byte("null")) {
		return "", false
	}
	if trimmed[0] == '"' {
		if ckan.HasUnpairedSurrogateEscape(trimmed) {
			return "", false
		}
		var s string
		if err := json.Unmarshal(trimmed, &s); err != nil {
			return "", false
		}
		return "s:" + s, true
	}
	if (trimmed[0] >= '0' && trimmed[0] <= '9') || trimmed[0] == '-' {
		n, err := ckan.ParseExactJSONInt64(trimmed)
		if err != nil {
			return "", false
		}
		return "n:" + strconv.FormatInt(n, 10), true
	}
	return "", false
}

func parseCancelledNotificationParams(raw json.RawMessage) (string, bool) {
	trimmed := trimJSONWhitespace(raw)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return "", false
	}
	fields, err := parseObjectNoDuplicateKeys(trimmed)
	if err != nil {
		return "", false
	}
	var reqIDRaw json.RawMessage
	var hasReqID bool
	for k, v := range fields {
		switch k {
		case "requestId":
			reqIDRaw = v
			hasReqID = true
		case "reason":
			if _, err := decodeString(v, "reason"); err != nil {
				return "", false
			}
		case "_meta":
			if err := validateMetaObject(v); err != nil {
				return "", false
			}
		default:
			return "", false
		}
	}
	if !hasReqID {
		return "", false
	}
	return canonicalRequestID(reqIDRaw)
}

func parseObjectNoDuplicateKeys(raw []byte) (map[string]json.RawMessage, error) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	tok, err := dec.Token()
	if err != nil {
		return nil, err
	}
	if delim, ok := tok.(json.Delim); !ok || delim != '{' {
		return nil, errors.New("expected JSON object")
	}
	fields := make(map[string]json.RawMessage)
	for dec.More() {
		keyTok, err := dec.Token()
		if err != nil {
			return nil, err
		}
		key, ok := keyTok.(string)
		if !ok {
			return nil, errors.New("expected string key")
		}
		if _, exists := fields[key]; exists {
			return nil, errors.New("duplicate key")
		}
		if len(fields) >= maxMCPObjectKeys {
			return nil, errors.New("object key limit exceeded")
		}
		var val json.RawMessage
		if err := dec.Decode(&val); err != nil {
			return nil, err
		}
		fields[key] = val
	}
	endTok, err := dec.Token()
	if err != nil {
		return nil, err
	}
	if delim, ok := endTok.(json.Delim); !ok || delim != '}' {
		return nil, errors.New("unterminated JSON object")
	}
	var trailing any
	if err := dec.Decode(&trailing); err != io.EOF {
		return nil, errors.New("unexpected trailing tokens")
	}
	return fields, nil
}

func validateMetaObject(raw json.RawMessage) error {
	trimmed := trimJSONWhitespace(raw)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return errors.New("_meta must be a JSON object")
	}
	fields, err := parseObjectNoDuplicateKeys(trimmed)
	if err != nil {
		return err
	}
	if v, ok := fields["progressToken"]; ok && !isValidProgressToken(v) {
		return errors.New("_meta.progressToken must be a string or integer")
	}
	return nil
}

func isValidProgressToken(raw json.RawMessage) bool {
	tv := trimJSONWhitespace(raw)
	if len(tv) == 0 {
		return false
	}
	if tv[0] == '"' {
		if ckan.HasUnpairedSurrogateEscape(tv) {
			return false
		}
		var s string
		return json.Unmarshal(tv, &s) == nil
	}
	if (tv[0] >= '0' && tv[0] <= '9') || tv[0] == '-' {
		_, err := ckan.ParseExactJSONInt64(tv)
		return err == nil
	}
	return false
}

func validateEmptyObjectParams(raw json.RawMessage) error {
	trimmed := trimJSONWhitespace(raw)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return errors.New("params must be a JSON object")
	}
	fields, err := parseObjectNoDuplicateKeys(trimmed)
	if err != nil {
		return err
	}
	for k, v := range fields {
		if k != "_meta" {
			return errors.New("unexpected parameter")
		}
		if err := validateMetaObject(v); err != nil {
			return err
		}
	}
	return nil
}

func validateToolsListParams(raw json.RawMessage) error {
	trimmed := trimJSONWhitespace(raw)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return errors.New("params must be a JSON object")
	}
	fields, err := parseObjectNoDuplicateKeys(trimmed)
	if err != nil {
		return err
	}
	for k, v := range fields {
		switch k {
		case "_meta":
			if err := validateMetaObject(v); err != nil {
				return err
			}
		case "cursor":
			s, err := decodeString(v, "cursor")
			if err != nil {
				return errors.New("cursor must be a string")
			}
			if s != "" {
				return errors.New("invalid cursor: tools/list does not support pagination")
			}
		default:
			return errors.New("unexpected parameter")
		}
	}
	return nil
}

func validateClientCapabilities(raw json.RawMessage) error {
	trimmed := trimJSONWhitespace(raw)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return errors.New("capabilities must be a JSON object")
	}
	fields, err := parseObjectNoDuplicateKeys(trimmed)
	if err != nil {
		return err
	}
	if rawRoots, ok := fields["roots"]; ok {
		tr := trimJSONWhitespace(rawRoots)
		if len(tr) == 0 || tr[0] != '{' {
			return errors.New("capabilities.roots must be a JSON object")
		}
		rootsFields, err := parseObjectNoDuplicateKeys(tr)
		if err != nil {
			return fmt.Errorf("capabilities.roots: %w", err)
		}
		if rawLC, okLC := rootsFields["listChanged"]; okLC {
			tlc := trimJSONWhitespace(rawLC)
			if !bytes.Equal(tlc, []byte("true")) && !bytes.Equal(tlc, []byte("false")) {
				return errors.New("capabilities.roots.listChanged must be a boolean")
			}
		}
	}
	for _, key := range []string{"sampling", "elicitation", "experimental"} {
		if rawVal, ok := fields[key]; ok {
			tv := trimJSONWhitespace(rawVal)
			if len(tv) == 0 || tv[0] != '{' {
				return fmt.Errorf("capabilities.%s must be a JSON object", key)
			}
		}
	}
	return nil
}

func handleInitialize(id json.RawMessage, version string, rawParams json.RawMessage, hasParams bool) (rpcResponse, bool) {
	if !hasParams {
		return rpcResponse{JSONRPC: "2.0", ID: id, Error: &rpcError{Code: -32602, Message: "invalid initialize params: params object is required"}}, false
	}
	trimmed := trimJSONWhitespace(rawParams)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return rpcResponse{JSONRPC: "2.0", ID: id, Error: &rpcError{Code: -32602, Message: "invalid initialize params: expected JSON object"}}, false
	}
	fields, err := parseObjectNoDuplicateKeys(trimmed)
	if err != nil {
		return rpcResponse{JSONRPC: "2.0", ID: id, Error: &rpcError{Code: -32602, Message: "invalid initialize params: " + err.Error()}}, false
	}
	if rawMeta, ok := fields["_meta"]; ok {
		if err := validateMetaObject(rawMeta); err != nil {
			return rpcResponse{JSONRPC: "2.0", ID: id, Error: &rpcError{Code: -32602, Message: "invalid initialize params: " + err.Error()}}, false
		}
	}
	rawProto, okProto := fields["protocolVersion"]
	if !okProto {
		return rpcResponse{JSONRPC: "2.0", ID: id, Error: &rpcError{Code: -32602, Message: "invalid initialize params: protocolVersion must be a non-empty string"}}, false
	}
	protoReq, err := decodeString(rawProto, "protocolVersion")
	if err != nil || strings.TrimSpace(protoReq) == "" {
		return rpcResponse{JSONRPC: "2.0", ID: id, Error: &rpcError{Code: -32602, Message: "invalid initialize params: protocolVersion must be a non-empty string"}}, false
	}
	rawCaps, okCaps := fields["capabilities"]
	if !okCaps {
		return rpcResponse{JSONRPC: "2.0", ID: id, Error: &rpcError{Code: -32602, Message: "invalid initialize params: capabilities must be a JSON object"}}, false
	}
	if err := validateClientCapabilities(rawCaps); err != nil {
		return rpcResponse{JSONRPC: "2.0", ID: id, Error: &rpcError{Code: -32602, Message: "invalid initialize params: " + err.Error()}}, false
	}
	rawClient, okClient := fields["clientInfo"]
	trimmedClient := trimJSONWhitespace(rawClient)
	if !okClient || len(trimmedClient) == 0 || trimmedClient[0] != '{' {
		return rpcResponse{JSONRPC: "2.0", ID: id, Error: &rpcError{Code: -32602, Message: "invalid initialize params: clientInfo must be a JSON object"}}, false
	}
	clientFields, err := parseObjectNoDuplicateKeys(trimmedClient)
	if err != nil {
		return rpcResponse{JSONRPC: "2.0", ID: id, Error: &rpcError{Code: -32602, Message: "invalid initialize params: clientInfo: " + err.Error()}}, false
	}
	rn, okN := clientFields["name"]
	if !okN {
		return rpcResponse{JSONRPC: "2.0", ID: id, Error: &rpcError{Code: -32602, Message: "invalid initialize params: clientInfo.name must be a non-empty string"}}, false
	}
	clientName, err := decodeString(rn, "clientInfo.name")
	if err != nil || strings.TrimSpace(clientName) == "" {
		return rpcResponse{JSONRPC: "2.0", ID: id, Error: &rpcError{Code: -32602, Message: "invalid initialize params: clientInfo.name must be a non-empty string"}}, false
	}
	rv, okV := clientFields["version"]
	if !okV {
		return rpcResponse{JSONRPC: "2.0", ID: id, Error: &rpcError{Code: -32602, Message: "invalid initialize params: clientInfo.version must be a non-empty string"}}, false
	}
	clientVer, err := decodeString(rv, "clientInfo.version")
	if err != nil || strings.TrimSpace(clientVer) == "" {
		return rpcResponse{JSONRPC: "2.0", ID: id, Error: &rpcError{Code: -32602, Message: "invalid initialize params: clientInfo.version must be a non-empty string"}}, false
	}

	proto := defaultProtocolVersion
	if supportedProtocolVersions[protoReq] {
		proto = protoReq
	}
	return rpcResponse{
		JSONRPC: "2.0",
		ID:      id,
		Result: map[string]any{
			"protocolVersion": proto,
			"capabilities":    map[string]any{"tools": map[string]any{}},
			"serverInfo":      map[string]any{"name": "cnmcdata-cli", "version": version},
		},
	}, true
}

func listTools() []toolDefinition {
	ro := toolAnnotations{
		ReadOnlyHint:    true,
		DestructiveHint: false,
		IdempotentHint:  true,
		OpenWorldHint:   true,
	}

	return []toolDefinition{
		{
			Name:        "cnmcdata_search_datasets",
			Description: "Search Spain's CNMCData open-data catalog (~208 datasets across telecoms, electricity, gas, petroleum, rail, postal, and e-commerce) via CKAN package_search. Returns normalized metadata, coverage_period, datastore_resource_ids, and CC BY-SA 4.0 attribution.",
			InputSchema: map[string]any{
				"type":                 "object",
				"additionalProperties": false,
				"properties": map[string]any{
					"query":  map[string]any{"type": "string", "minLength": 1, "maxLength": ckan.MaxQueryLength, "pattern": `\S`, "description": "Optional free-text search query (e.g. 'banda ancha', 'gas', 'fibra')."},
					"group":  map[string]any{"type": "string", "minLength": ckan.MinGroupSlugLength, "maxLength": ckan.MaxGroupSlugLength, "pattern": `^[a-z0-9][a-z0-9_-]{0,98}[a-z0-9]$`, "description": "Optional CNMC thematic group slug (e.g. 'grupo_telco', 'grupo_energia_electrica', 'grupo_gas_natural')."},
					"limit":  map[string]any{"type": "integer", "minimum": ckan.MinLimit, "maximum": ckan.MaxDatasetsLimit, "description": "Maximum datasets to return (default 20; range 1..100)."},
					"offset": map[string]any{"type": "integer", "minimum": 0, "maximum": ckan.MaxDatasetsOffset, "description": "Number of datasets to skip for pagination (default 0)."},
				},
			},
			Annotations: ro,
		},
		{
			Name:        "cnmcdata_get_dataset",
			Description: "Fetch full metadata, coverage period, and resource list (including datastore_active resource IDs for querying rows) for one CNMCData dataset via CKAN package_show (e.g. 'ds_24495_1'). Note that metadata_modified reflects catalog metadata updates and can be newer than the latest loaded data row.",
			InputSchema: map[string]any{
				"type":                 "object",
				"additionalProperties": false,
				"required":             []string{"dataset_id"},
				"properties": map[string]any{
					"dataset_id": map[string]any{"type": "string", "minLength": 1, "maxLength": ckan.MaxIdentifierLength, "pattern": `^[A-Za-z0-9_-]*[A-Za-z0-9][A-Za-z0-9_-]*$`, "description": "CKAN dataset slug or UUID (e.g. 'ds_24495_1', 'ds_24537_1')."},
				},
			},
			Annotations: ro,
		},
		{
			Name:        "cnmcdata_query_resource",
			Description: "Query tabular rows from a datastore-enabled CNMCData CKAN resource via datastore_search. Supports exact flat scalar filters, full-text search, safe sorting (with an internal _id tie-breaker for deterministic pagination across tied rows), and bounded pagination (1..500 rows).",
			InputSchema: map[string]any{
				"type":                 "object",
				"additionalProperties": false,
				"required":             []string{"resource_id"},
				"properties": map[string]any{
					"resource_id": map[string]any{"type": "string", "minLength": 1, "maxLength": ckan.MaxIdentifierLength, "pattern": `^[A-Za-z0-9_-]*[A-Za-z0-9][A-Za-z0-9_-]*$`, "description": "Datastore-active resource UUID or slug (from cnmcdata_get_dataset)."},
					"query":       map[string]any{"type": "string", "minLength": 1, "maxLength": ckan.MaxQueryLength, "pattern": `\S`, "description": "Optional full-text search across datastore rows."},
					"filters": map[string]any{
						"type":          "object",
						"minProperties": 1,
						"maxProperties": ckan.MaxFilterKeys,
						"additionalProperties": map[string]any{
							"type": []string{"string", "number", "boolean"},
						},
						"description": "Optional flat JSON object of exact column filters (keys matching [A-Za-z0-9_], scalar string/number/boolean values).",
					},
					"sort":   map[string]any{"type": "string", "pattern": `^[A-Za-z0-9_]+ (asc|desc)$`, "description": "Optional sort expression '<column> asc' or '<column> desc' (e.g. 'mes desc'). An internal _id tie-breaker is appended for deterministic pagination."},
					"limit":  map[string]any{"type": "integer", "minimum": ckan.MinLimit, "maximum": ckan.MaxResourceLimit, "description": "Maximum rows to return (default 20; range 1..500)."},
					"offset": map[string]any{"type": "integer", "minimum": 0, "maximum": ckan.MaxResourceOffset, "description": "Number of rows to skip for pagination (default 0)."},
				},
			},
			Annotations: ro,
		},
		{
			Name:        "cnmcdata_list_groups",
			Description: "List thematic sectors/groups in Spain's CNMCData catalog via CKAN group_list?all_fields=true, with optional accent-insensitive text filtering.",
			InputSchema: map[string]any{
				"type":                 "object",
				"additionalProperties": false,
				"properties": map[string]any{
					"query": map[string]any{"type": "string", "minLength": 1, "maxLength": ckan.MaxQueryLength, "pattern": `\S`, "description": "Optional accent-insensitive filter on group slug, title, or description."},
				},
			},
			Annotations: ro,
		},
	}
}

func parseStrictArgs(raw json.RawMessage, allowed map[string]bool) (map[string]json.RawMessage, error) {
	trimmed := trimJSONWhitespace(raw)
	if len(trimmed) == 0 {
		return map[string]json.RawMessage{}, nil
	}
	if trimmed[0] != '{' {
		return nil, errors.New("arguments must be a JSON object")
	}
	fields, err := parseObjectNoDuplicateKeys(trimmed)
	if err != nil {
		return nil, err
	}
	for k, v := range fields {
		if !allowed[k] {
			return nil, errors.New("unknown argument")
		}
		if bytes.Equal(trimJSONWhitespace(v), []byte("null")) {
			return nil, fmt.Errorf("argument %q must not be null", k)
		}
	}
	return fields, nil
}

func decodeString(raw json.RawMessage, name string) (string, error) {
	trimmed := trimJSONWhitespace(raw)
	if len(trimmed) == 0 || trimmed[0] != '"' {
		return "", fmt.Errorf("argument %q must be a string", name)
	}
	if ckan.HasUnpairedSurrogateEscape(trimmed) {
		return "", fmt.Errorf("argument %q contains an unpaired UTF-16 surrogate escape", name)
	}
	var s string
	if err := json.Unmarshal(trimmed, &s); err != nil {
		return "", fmt.Errorf("argument %q must be a string", name)
	}
	return s, nil
}

func decodeIntegral(raw json.RawMessage, name string, minVal, maxVal int) (int, error) {
	trimmed := trimJSONWhitespace(raw)
	n, err := ckan.ParseExactJSONInt64(trimmed)
	if err != nil {
		return 0, fmt.Errorf("argument %q must be an integer", name)
	}
	if n < int64(minVal) || n > int64(maxVal) {
		return 0, fmt.Errorf("argument %q must be an integer between %d and %d", name, minVal, maxVal)
	}
	return int(n), nil
}

func invalidParamsError(id json.RawMessage, msg string) rpcResponse {
	return rpcResponse{JSONRPC: "2.0", ID: id, Error: &rpcError{Code: -32602, Message: boundErrorMessage("invalid arguments: " + msg)}}
}

// toolJSONResponse encodes tool results as compact JSON inside content[0].text with bounded
// intermediate buffering so oversized payloads abort immediately at maxResponseBytes.
func toolJSONResponse(id json.RawMessage, payload any, isError bool, maxBytes int) rpcResponse {
	if maxBytes <= 0 {
		maxBytes = maxResponseFrameBytes
	}
	bb := &boundedRawBuffer{limit: maxBytes}
	enc := json.NewEncoder(bb)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(payload); err != nil {
		if errors.Is(err, errFrameTooLarge) {
			return toolJSONResponse(id, map[string]any{
				"error": map[string]any{
					"code":    "response_too_large",
					"message": fmt.Sprintf("response exceeded %d-byte output limit; retry with a smaller limit or narrower filter", maxBytes),
				},
			}, true, maxBytes)
		}
		return rpcResponse{JSONRPC: "2.0", ID: id, Error: &rpcError{Code: -32603, Message: "failed to encode tool response"}}
	}
	text := strings.TrimSuffix(bb.buf.String(), "\n")
	return rpcResponse{
		JSONRPC: "2.0",
		ID:      id,
		Result: toolCallResult{
			Content: []toolContent{{Type: "text", Text: text}},
			IsError: isError,
		},
	}
}

func mapDomainError(id json.RawMessage, err error, maxBytes int) rpcResponse {
	var valErr *ckan.ValidationError
	if errors.As(err, &valErr) {
		return invalidParamsError(id, valErr.Message)
	}
	var nfErr *ckan.NotFoundError
	if errors.As(err, &nfErr) {
		return toolJSONResponse(id, map[string]any{
			"error": map[string]any{
				"code":    "not_found",
				"message": nfErr.Message,
			},
		}, true, maxBytes)
	}
	var upErr *ckan.UpstreamError
	if errors.As(err, &upErr) {
		code := "upstream_error"
		if upErr.Blocked {
			code = "rate_limited"
		}
		errObj := map[string]any{
			"code":    code,
			"message": upErr.Error(),
		}
		if upErr.StatusCode > 0 {
			errObj["status_code"] = upErr.StatusCode
		}
		if upErr.RetryAfter != "" {
			errObj["retry_after"] = upErr.RetryAfter
		}
		return toolJSONResponse(id, map[string]any{"error": errObj}, true, maxBytes)
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return toolJSONResponse(id, map[string]any{
			"error": map[string]any{
				"code":    "timeout",
				"message": "request timed out",
			},
		}, true, maxBytes)
	}
	return toolJSONResponse(id, map[string]any{
		"error": map[string]any{
			"code":    "internal_error",
			"message": boundErrorMessage(err.Error()),
		},
	}, true, maxBytes)
}

func handleToolCall(ctx context.Context, client *ckan.Client, id json.RawMessage, rawParams json.RawMessage, maxBytes int) rpcResponse {
	trimmed := trimJSONWhitespace(rawParams)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return rpcResponse{JSONRPC: "2.0", ID: id, Error: &rpcError{Code: -32602, Message: "invalid tools/call params: expected JSON object"}}
	}
	topFields, err := parseObjectNoDuplicateKeys(trimmed)
	if err != nil {
		return rpcResponse{JSONRPC: "2.0", ID: id, Error: &rpcError{Code: -32602, Message: "invalid tools/call params: " + err.Error()}}
	}
	for k, v := range topFields {
		switch k {
		case "name", "arguments":
		case "_meta":
			if err := validateMetaObject(v); err != nil {
				return rpcResponse{JSONRPC: "2.0", ID: id, Error: &rpcError{Code: -32602, Message: "invalid tools/call params: " + err.Error()}}
			}
		default:
			return rpcResponse{JSONRPC: "2.0", ID: id, Error: &rpcError{Code: -32602, Message: "invalid tools/call params: unknown field"}}
		}
	}
	rawName, okName := topFields["name"]
	if !okName {
		return rpcResponse{JSONRPC: "2.0", ID: id, Error: &rpcError{Code: -32602, Message: "invalid tools/call params: name must be a non-empty string"}}
	}
	toolName, err := decodeString(rawName, "name")
	if err != nil || strings.TrimSpace(toolName) == "" {
		return rpcResponse{JSONRPC: "2.0", ID: id, Error: &rpcError{Code: -32602, Message: "invalid tools/call params: name must be a non-empty string"}}
	}
	rawArgs := topFields["arguments"]

	switch toolName {
	case "cnmcdata_search_datasets":
		return callSearchDatasets(ctx, client, id, rawArgs, maxBytes)
	case "cnmcdata_get_dataset":
		return callGetDataset(ctx, client, id, rawArgs, maxBytes)
	case "cnmcdata_query_resource":
		return callQueryResource(ctx, client, id, rawArgs, maxBytes)
	case "cnmcdata_list_groups":
		return callListGroups(ctx, client, id, rawArgs, maxBytes)
	default:
		return rpcResponse{JSONRPC: "2.0", ID: id, Error: &rpcError{Code: -32602, Message: "unknown tool"}}
	}
}

func callSearchDatasets(ctx context.Context, client *ckan.Client, id json.RawMessage, rawArgs json.RawMessage, maxBytes int) rpcResponse {
	allowed := map[string]bool{"query": true, "group": true, "limit": true, "offset": true}
	fields, err := parseStrictArgs(rawArgs, allowed)
	if err != nil {
		return invalidParamsError(id, err.Error())
	}
	opts := ckan.SearchDatasetsOptions{Limit: ckan.DefaultDatasetsLimit}
	if r, ok := fields["query"]; ok {
		v, err := decodeString(r, "query")
		if err != nil {
			return invalidParamsError(id, err.Error())
		}
		if ckan.HasInvalidInputText(v) || strings.TrimSpace(v) == "" {
			return invalidParamsError(id, "query must not be empty or contain control characters")
		}
		opts.Query = v
	}
	if r, ok := fields["group"]; ok {
		v, err := decodeString(r, "group")
		if err != nil {
			return invalidParamsError(id, err.Error())
		}
		if _, err := ckan.ValidateGroupSlug(v); err != nil {
			return mapDomainError(id, err, maxBytes)
		}
		opts.Group = v
	}
	if r, ok := fields["limit"]; ok {
		v, err := decodeIntegral(r, "limit", ckan.MinLimit, ckan.MaxDatasetsLimit)
		if err != nil {
			return invalidParamsError(id, err.Error())
		}
		opts.Limit = v
	}
	if r, ok := fields["offset"]; ok {
		v, err := decodeIntegral(r, "offset", 0, ckan.MaxDatasetsOffset)
		if err != nil {
			return invalidParamsError(id, err.Error())
		}
		opts.Offset = v
	}
	if _, err := ckan.ValidateSearchDatasetsOptions(opts); err != nil {
		return mapDomainError(id, err, maxBytes)
	}
	res, err := client.SearchDatasets(ctx, opts)
	if err != nil {
		return mapDomainError(id, err, maxBytes)
	}
	return toolJSONResponse(id, res, false, maxBytes)
}

func callGetDataset(ctx context.Context, client *ckan.Client, id json.RawMessage, rawArgs json.RawMessage, maxBytes int) rpcResponse {
	fields, err := parseStrictArgs(rawArgs, map[string]bool{"dataset_id": true})
	if err != nil {
		return invalidParamsError(id, err.Error())
	}
	rawID, ok := fields["dataset_id"]
	if !ok {
		return invalidParamsError(id, "dataset_id is required")
	}
	dsID, err := decodeString(rawID, "dataset_id")
	if err != nil {
		return invalidParamsError(id, err.Error())
	}
	if _, err := ckan.ValidateDatasetID(dsID); err != nil {
		return mapDomainError(id, err, maxBytes)
	}
	res, err := client.GetDataset(ctx, dsID)
	if err != nil {
		return mapDomainError(id, err, maxBytes)
	}
	return toolJSONResponse(id, res, false, maxBytes)
}

func callQueryResource(ctx context.Context, client *ckan.Client, id json.RawMessage, rawArgs json.RawMessage, maxBytes int) rpcResponse {
	allowed := map[string]bool{
		"resource_id": true, "query": true, "filters": true,
		"sort": true, "limit": true, "offset": true,
	}
	fields, err := parseStrictArgs(rawArgs, allowed)
	if err != nil {
		return invalidParamsError(id, err.Error())
	}
	rawRID, ok := fields["resource_id"]
	if !ok {
		return invalidParamsError(id, "resource_id is required")
	}
	rid, err := decodeString(rawRID, "resource_id")
	if err != nil {
		return invalidParamsError(id, err.Error())
	}
	opts := ckan.QueryResourceOptions{
		ResourceID: rid,
		Limit:      ckan.DefaultResourceLimit,
	}
	if r, ok := fields["query"]; ok {
		v, err := decodeString(r, "query")
		if err != nil {
			return invalidParamsError(id, err.Error())
		}
		if ckan.HasInvalidInputText(v) || strings.TrimSpace(v) == "" {
			return invalidParamsError(id, "query must not be empty or contain control characters")
		}
		opts.Query = v
	}
	if r, ok := fields["filters"]; ok {
		tf := trimJSONWhitespace(r)
		if len(tf) == 0 || tf[0] != '{' {
			return invalidParamsError(id, "filters must be a JSON object")
		}
		opts.FiltersRaw = string(tf)
	}
	if r, ok := fields["sort"]; ok {
		v, err := decodeString(r, "sort")
		if err != nil {
			return invalidParamsError(id, err.Error())
		}
		// Validate sort strictly on presence so explicit empty string "" is rejected pre-I/O.
		if _, err := ckan.ValidateSortExpr(v); err != nil {
			return mapDomainError(id, err, maxBytes)
		}
		opts.Sort = v
	}
	if r, ok := fields["limit"]; ok {
		v, err := decodeIntegral(r, "limit", ckan.MinLimit, ckan.MaxResourceLimit)
		if err != nil {
			return invalidParamsError(id, err.Error())
		}
		opts.Limit = v
	}
	if r, ok := fields["offset"]; ok {
		v, err := decodeIntegral(r, "offset", 0, ckan.MaxResourceOffset)
		if err != nil {
			return invalidParamsError(id, err.Error())
		}
		opts.Offset = v
	}
	if _, err := ckan.ValidateQueryResourceOptions(opts); err != nil {
		return mapDomainError(id, err, maxBytes)
	}
	res, err := client.QueryResource(ctx, opts)
	if err != nil {
		return mapDomainError(id, err, maxBytes)
	}
	return toolJSONResponse(id, res, false, maxBytes)
}

func callListGroups(ctx context.Context, client *ckan.Client, id json.RawMessage, rawArgs json.RawMessage, maxBytes int) rpcResponse {
	fields, err := parseStrictArgs(rawArgs, map[string]bool{"query": true})
	if err != nil {
		return invalidParamsError(id, err.Error())
	}
	query := ""
	if r, ok := fields["query"]; ok {
		v, err := decodeString(r, "query")
		if err != nil {
			return invalidParamsError(id, err.Error())
		}
		if ckan.HasInvalidInputText(v) || strings.TrimSpace(v) == "" {
			return invalidParamsError(id, "query must not be empty or contain control characters")
		}
		query = v
	}
	if err := ckan.ValidateGroupsQuery(query); err != nil {
		return mapDomainError(id, err, maxBytes)
	}
	res, err := client.ListGroups(ctx, query)
	if err != nil {
		return mapDomainError(id, err, maxBytes)
	}
	return toolJSONResponse(id, res, false, maxBytes)
}

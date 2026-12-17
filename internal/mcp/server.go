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
	maxFrameBytes               = 10 << 20 // 10 MiB JSON input payload per line (excluding trailing LF/CRLF)
	maxResponseFrameBytes       = 2 << 20  // 2 MiB encoded JSON-RPC output line cap
	maxWriterQueueBytes         = 8 << 20  // 8 MiB aggregate queued outbound byte cap
	maxReadAheadBytes           = 1 << 20  // 1 MiB bounded stdin read-ahead so EOF is observed under stdout backpressure
	maxReadAheadEvents          = 256
	maxRequestIDBytes           = 256 // Maximum raw JSON-RPC request id token bytes
	maxConcurrentToolCalls      = 4
	maxInflightToolCalls        = 16
	defaultToolTimeout          = 25 * time.Second
	eofDrainTimeout             = 5 * time.Second
	defaultWriteShutdownTimeout = 150 * time.Millisecond
	writerQueueCapacity         = maxInflightToolCalls + 16
	maxJSONValidationDepth      = 64
)

var supportedProtocolVersions = map[string]bool{
	"2024-11-05": true,
	"2025-06-18": true,
}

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

type inflightEntry struct {
	token          uint64
	cancel         context.CancelFunc
	clientCanceled *atomic.Bool
}

type serveOptions struct {
	toolTimeout          time.Duration
	eofDrainTimeout      time.Duration
	writeShutdownTimeout time.Duration
	maxResponseBytes     int
	maxQueueBytes        int
}

func defaultServeOptions() serveOptions {
	return serveOptions{
		toolTimeout:          defaultToolTimeout,
		eofDrainTimeout:      eofDrainTimeout,
		writeShutdownTimeout: defaultWriteShutdownTimeout,
		maxResponseBytes:     maxResponseFrameBytes,
		maxQueueBytes:        maxWriterQueueBytes,
	}
}

// ServeStdio runs a strictly read-only MCP JSON-RPC 2.0 server over stdin/stdout.
func ServeStdio(ctx context.Context, client *ckan.Client, version string, stdin io.Reader, stdout io.Writer) error {
	return serveStdio(ctx, client, version, stdin, stdout, defaultServeOptions())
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

	go func() {
		defer close(writerDone)
		for frame := range outCh {
			skip := frame.canceled != nil && frame.canceled.Load()
			if !skip && getWriteErr() == nil {
				if _, err := stdout.Write(frame.payload); err != nil {
					setWriteErr(err)
					sessionCancel()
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

	encodeFrame := func(resp rpcResponse) ([]byte, error) {
		var buf bytes.Buffer
		enc := json.NewEncoder(&buf)
		enc.SetEscapeHTML(false)
		if err := enc.Encode(resp); err != nil {
			return nil, err
		}
		payload := ckan.EscapeJSONDisplayControls(buf.Bytes())
		if len(payload) > opts.maxResponseBytes {
			fallback := toolJSONResponse(resp.ID, map[string]any{
				"error": map[string]any{
					"code":    "response_too_large",
					"message": fmt.Sprintf("response exceeded %d-byte output limit; retry with a smaller limit or narrower filter", opts.maxResponseBytes),
				},
			}, true)
			buf.Reset()
			enc2 := json.NewEncoder(&buf)
			enc2.SetEscapeHTML(false)
			if err := enc2.Encode(fallback); err != nil {
				return nil, err
			}
			payload = ckan.EscapeJSONDisplayControls(buf.Bytes())
		}
		return payload, nil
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
			return getWriteErr()
		}
	}

	send := func(resp rpcResponse) error {
		return sendWithLifecycle(resp, nil, nil)
	}

	events := make(chan readEvent, 1)
	go readFramesBuffered(sessionCtx, stdin, events, stdinEOF)

	var inflightMu sync.Mutex
	inflight := map[string]inflightEntry{}
	var tokenSeq atomic.Uint64
	sem := make(chan struct{}, maxConcurrentToolCalls)
	var wg sync.WaitGroup
	initialized := false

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
		case <-timer.C:
		}
		return getWriteErr()
	}

	for {
		var ev readEvent
		var ok bool
		select {
		case <-sessionCtx.Done():
			return shutdown(0)
		case ev, ok = <-events:
			if !ok {
				return shutdown(opts.eofDrainTimeout)
			}
		}

		if ev.err != nil {
			if werr := shutdown(0); werr != nil {
				return werr
			}
			return ev.err
		}
		if ev.tooLarge {
			if err := send(rpcResponse{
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
			if err := send(rpcResponse{JSONRPC: "2.0", ID: json.RawMessage("null"), Error: &rpcError{Code: -32700, Message: "parse error: invalid UTF-8"}}); err != nil {
				if werr := shutdown(0); werr != nil {
					return werr
				}
				return err
			}
			continue
		}
		if !json.Valid(trimmed) {
			if err := send(rpcResponse{JSONRPC: "2.0", ID: json.RawMessage("null"), Error: &rpcError{Code: -32700, Message: "parse error: malformed JSON"}}); err != nil {
				if werr := shutdown(0); werr != nil {
					return werr
				}
				return err
			}
			continue
		}
		if trimmed[0] != '{' {
			if err := send(rpcResponse{JSONRPC: "2.0", ID: json.RawMessage("null"), Error: &rpcError{Code: -32600, Message: "invalid request: expected JSON object"}}); err != nil {
				if werr := shutdown(0); werr != nil {
					return werr
				}
				return err
			}
			continue
		}
		if ckan.HasUnpairedSurrogateEscape(trimmed) {
			if err := send(rpcResponse{JSONRPC: "2.0", ID: json.RawMessage("null"), Error: &rpcError{Code: -32600, Message: "invalid request: unpaired UTF-16 surrogate escape"}}); err != nil {
				if werr := shutdown(0); werr != nil {
					return werr
				}
				return err
			}
			continue
		}

		raw, err := parseObjectNoDuplicateKeys(trimmed)
		if err != nil {
			if err := send(rpcResponse{JSONRPC: "2.0", ID: json.RawMessage("null"), Error: &rpcError{Code: -32600, Message: "invalid request: " + err.Error()}}); err != nil {
				if werr := shutdown(0); werr != nil {
					return werr
				}
				return err
			}
			continue
		}
		// Reject mixed request+response envelopes carrying reserved "result" or "error" fields.
		if _, hasResult := raw["result"]; hasResult {
			if err := send(rpcResponse{JSONRPC: "2.0", ID: json.RawMessage("null"), Error: &rpcError{Code: -32600, Message: `invalid request: reserved response field "result" is not allowed`}}); err != nil {
				if werr := shutdown(0); werr != nil {
					return werr
				}
				return err
			}
			continue
		}
		if _, hasErr := raw["error"]; hasErr {
			if err := send(rpcResponse{JSONRPC: "2.0", ID: json.RawMessage("null"), Error: &rpcError{Code: -32600, Message: `invalid request: reserved response field "error" is not allowed`}}); err != nil {
				if werr := shutdown(0); werr != nil {
					return werr
				}
				return err
			}
			continue
		}
		extErr := error(nil)
		for k, v := range raw {
			if k == "jsonrpc" || k == "method" || k == "id" || k == "params" {
				continue
			}
			if err := validateJSONStreaming(sessionCtx, v, maxJSONValidationDepth); err != nil {
				if sessionCtx.Err() != nil {
					return shutdown(0)
				}
				extErr = err
				break
			}
		}
		if extErr != nil {
			if err := send(rpcResponse{JSONRPC: "2.0", ID: json.RawMessage("null"), Error: &rpcError{Code: -32600, Message: "invalid request: " + extErr.Error()}}); err != nil {
				if werr := shutdown(0); werr != nil {
					return werr
				}
				return err
			}
			continue
		}

		var jrpc string
		if rawJrpc, ok := raw["jsonrpc"]; !ok || ckan.HasUnpairedSurrogateEscape(rawJrpc) || json.Unmarshal(rawJrpc, &jrpc) != nil || jrpc != "2.0" {
			if err := send(rpcResponse{JSONRPC: "2.0", ID: json.RawMessage("null"), Error: &rpcError{Code: -32600, Message: `invalid request: jsonrpc must be "2.0"`}}); err != nil {
				if werr := shutdown(0); werr != nil {
					return werr
				}
				return err
			}
			continue
		}
		var method string
		if rawMethod, ok := raw["method"]; !ok || ckan.HasUnpairedSurrogateEscape(rawMethod) || json.Unmarshal(rawMethod, &method) != nil || strings.TrimSpace(method) == "" {
			if err := send(rpcResponse{JSONRPC: "2.0", ID: json.RawMessage("null"), Error: &rpcError{Code: -32600, Message: "invalid request: method must be a non-empty string"}}); err != nil {
				if werr := shutdown(0); werr != nil {
					return werr
				}
				return err
			}
			continue
		}

		idRaw, hasID := raw["id"]
		if !hasID {
			if method == "notifications/cancelled" {
				if p, ok := raw["params"]; ok {
					if err := validateJSONStreaming(sessionCtx, p, maxJSONValidationDepth); err == nil {
						if key, ok := parseCancelledNotificationParams(p); ok {
							inflightMu.Lock()
							if entry, exists := inflight[key]; exists {
								entry.clientCanceled.Store(true)
								entry.cancel()
							}
							inflightMu.Unlock()
						}
					}
				}
			}
			continue
		}

		idKey, validID := canonicalRequestID(idRaw)
		if !validID {
			if err := send(rpcResponse{JSONRPC: "2.0", ID: json.RawMessage("null"), Error: &rpcError{Code: -32600, Message: "invalid request: id must be a string or integer"}}); err != nil {
				if werr := shutdown(0); werr != nil {
					return werr
				}
				return err
			}
			continue
		}

		// Use id: null when rejecting a duplicate in-flight request ID so the rejection frame
		// never collides on the wire with the still-active original request.
		inflightMu.Lock()
		_, dupInflight := inflight[idKey]
		inflightMu.Unlock()
		if dupInflight {
			if err := send(rpcResponse{JSONRPC: "2.0", ID: json.RawMessage("null"), Error: &rpcError{Code: -32600, Message: "invalid request: duplicate in-flight request id"}}); err != nil {
				if werr := shutdown(0); werr != nil {
					return werr
				}
				return err
			}
			continue
		}

		params, hasParams := raw["params"]
		if hasParams {
			if err := validateJSONStreaming(sessionCtx, params, maxJSONValidationDepth); err != nil {
				if sessionCtx.Err() != nil {
					return shutdown(0)
				}
				if serr := send(rpcResponse{JSONRPC: "2.0", ID: idRaw, Error: &rpcError{Code: -32602, Message: "invalid params: " + err.Error()}}); serr != nil {
					if werr := shutdown(0); werr != nil {
						return werr
					}
					return serr
				}
				continue
			}
		}

		switch method {
		case "initialize":
			if initialized {
				if err := send(rpcResponse{JSONRPC: "2.0", ID: idRaw, Error: &rpcError{Code: -32600, Message: "invalid request: server already initialized"}}); err != nil {
					if werr := shutdown(0); werr != nil {
						return werr
					}
					return err
				}
				continue
			}
			resp, okInit := handleInitialize(idRaw, version, params, hasParams)
			if okInit {
				initialized = true
			}
			if err := send(resp); err != nil {
				if werr := shutdown(0); werr != nil {
					return werr
				}
				return err
			}

		case "ping":
			if hasParams {
				if err := validateEmptyObjectParams(params); err != nil {
					if serr := send(rpcResponse{JSONRPC: "2.0", ID: idRaw, Error: &rpcError{Code: -32602, Message: "invalid ping params: " + err.Error()}}); serr != nil {
						if werr := shutdown(0); werr != nil {
							return werr
						}
						return serr
					}
					continue
				}
			}
			if err := send(rpcResponse{JSONRPC: "2.0", ID: idRaw, Result: map[string]any{}}); err != nil {
				if werr := shutdown(0); werr != nil {
					return werr
				}
				return err
			}

		case "tools/list":
			if !initialized {
				if err := send(rpcResponse{JSONRPC: "2.0", ID: idRaw, Error: &rpcError{Code: -32600, Message: "invalid request: server not initialized"}}); err != nil {
					if werr := shutdown(0); werr != nil {
						return werr
					}
					return err
				}
				continue
			}
			if hasParams {
				if err := validateToolsListParams(params); err != nil {
					if serr := send(rpcResponse{JSONRPC: "2.0", ID: idRaw, Error: &rpcError{Code: -32602, Message: "invalid tools/list params: " + err.Error()}}); serr != nil {
						if werr := shutdown(0); werr != nil {
							return werr
						}
						return serr
					}
					continue
				}
			}
			if err := send(rpcResponse{JSONRPC: "2.0", ID: idRaw, Result: map[string]any{"tools": listTools()}}); err != nil {
				if werr := shutdown(0); werr != nil {
					return werr
				}
				return err
			}

		case "tools/call":
			if !initialized {
				if err := send(rpcResponse{JSONRPC: "2.0", ID: idRaw, Error: &rpcError{Code: -32600, Message: "invalid request: server not initialized"}}); err != nil {
					if werr := shutdown(0); werr != nil {
						return werr
					}
					return err
				}
				continue
			}
			if !hasParams {
				if err := send(rpcResponse{JSONRPC: "2.0", ID: idRaw, Error: &rpcError{Code: -32602, Message: "invalid tools/call params: missing params"}}); err != nil {
					if werr := shutdown(0); werr != nil {
						return werr
					}
					return err
				}
				continue
			}

			reqCtx, cancel := context.WithTimeout(sessionCtx, opts.toolTimeout)
			tok := tokenSeq.Add(1)
			clientCanceled := &atomic.Bool{}

			inflightMu.Lock()
			if _, dup := inflight[idKey]; dup {
				inflightMu.Unlock()
				cancel()
				if err := send(rpcResponse{JSONRPC: "2.0", ID: json.RawMessage("null"), Error: &rpcError{Code: -32600, Message: "invalid request: duplicate in-flight request id"}}); err != nil {
					if werr := shutdown(0); werr != nil {
						return werr
					}
					return err
				}
				continue
			}
			if len(inflight) >= maxInflightToolCalls {
				inflightMu.Unlock()
				cancel()
				if err := send(rpcResponse{JSONRPC: "2.0", ID: idRaw, Error: &rpcError{Code: -32000, Message: "server busy: too many concurrent tool calls"}}); err != nil {
					if werr := shutdown(0); werr != nil {
						return werr
					}
					return err
				}
				continue
			}
			inflight[idKey] = inflightEntry{token: tok, cancel: cancel, clientCanceled: clientCanceled}
			inflightMu.Unlock()

			idCopy := append(json.RawMessage(nil), idRaw...)
			paramsCopy := append(json.RawMessage(nil), params...)

			wg.Add(1)
			go func() {
				defer wg.Done()
				var releaseOnce sync.Once
				releaseID := func() {
					releaseOnce.Do(func() {
						cancel()
						inflightMu.Lock()
						if cur, exists := inflight[idKey]; exists && cur.token == tok {
							delete(inflight, idKey)
						}
						inflightMu.Unlock()
					})
				}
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
						}, true), clientCanceled, releaseID); err == nil {
							handedOff = true
						}
					}
					return
				}

				resp := handleToolCall(reqCtx, client, idCopy, paramsCopy)
				if clientCanceled.Load() || sessionCtx.Err() != nil {
					return
				}
				if errors.Is(reqCtx.Err(), context.DeadlineExceeded) {
					if err := sendWithLifecycle(toolJSONResponse(idCopy, map[string]any{
						"error": map[string]any{
							"code":    "timeout",
							"message": "tool call timed out",
						},
					}, true), clientCanceled, releaseID); err == nil {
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
			if err := send(rpcResponse{JSONRPC: "2.0", ID: idRaw, Error: &rpcError{Code: -32601, Message: fmt.Sprintf("method not found: %s", method)}}); err != nil {
				if werr := shutdown(0); werr != nil {
					return werr
				}
				return err
			}
		}
	}
}

// readFramesBuffered decouples stdin reading from dispatcher backpressure using a strictly
// bounded read-ahead queue (<= maxReadAheadEvents and <= maxReadAheadBytes) so stdin EOF is
// observed promptly even when stdout backpressure temporarily stalls frame dispatch.
func readFramesBuffered(ctx context.Context, r io.Reader, out chan<- readEvent, stdinEOF chan<- struct{}) {
	defer close(out)
	rawCh := make(chan readEvent, maxReadAheadEvents)
	var (
		mu         sync.Mutex
		bufBytes   int
		queue      []readEvent
		readerDone bool
		notify     = make(chan struct{}, 1)
		spaceAvail = make(chan struct{}, 1)
	)
	ping := func(ch chan struct{}) {
		select {
		case ch <- struct{}{}:
		default:
		}
	}

	go func() {
		readFrames(ctx, r, rawCh, stdinEOF)
	}()

	go func() {
		for ev := range rawCh {
			evSize := len(ev.line)
			for {
				mu.Lock()
				if len(queue) == 0 || (len(queue) < maxReadAheadEvents && bufBytes+evSize <= maxReadAheadBytes) {
					queue = append(queue, ev)
					bufBytes += evSize
					mu.Unlock()
					ping(notify)
					break
				}
				mu.Unlock()
				select {
				case <-spaceAvail:
				case <-ctx.Done():
					return
				}
			}
		}
		mu.Lock()
		readerDone = true
		mu.Unlock()
		ping(notify)
	}()

	for {
		mu.Lock()
		if len(queue) > 0 {
			ev := queue[0]
			queue[0] = readEvent{}
			queue = queue[1:]
			bufBytes -= len(ev.line)
			if bufBytes < 0 {
				bufBytes = 0
			}
			mu.Unlock()
			ping(spaceAvail)
			select {
			case out <- ev:
			case <-ctx.Done():
				return
			}
			continue
		}
		if readerDone {
			mu.Unlock()
			return
		}
		mu.Unlock()
		select {
		case <-notify:
		case <-ctx.Done():
			return
		}
	}
}

func readFrames(ctx context.Context, r io.Reader, out chan<- readEvent, stdinEOF chan<- struct{}) {
	defer close(out)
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
						select {
						case out <- readEvent{tooLarge: true}:
						case <-ctx.Done():
						}
					} else if buf.Len() > 0 {
						line := append([]byte(nil), buf.Bytes()...)
						select {
						case out <- readEvent{line: line}:
						case <-ctx.Done():
						}
					}
					return
				}
				select {
				case out <- readEvent{err: err}:
				case <-ctx.Done():
				}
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
			select {
			case out <- ev:
			case <-ctx.Done():
				return
			}
			break
		}
	}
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
			return nil, fmt.Errorf("duplicate key %q", key)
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

type jsonContainerFrame struct {
	kind      byte
	expectKey bool
	seenKeys  map[string]struct{}
}

func validateJSONStreaming(ctx context.Context, raw []byte, maxDepth int) error {
	trimmed := trimJSONWhitespace(raw)
	if len(trimmed) == 0 {
		return errors.New("empty JSON value")
	}
	dec := json.NewDecoder(bytes.NewReader(trimmed))
	dec.UseNumber()

	var stack []jsonContainerFrame
	tokensSeen := 0
	sawRoot := false

	for {
		if ctx != nil && tokensSeen&0xff == 0 {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		tok, err := dec.Token()
		if errors.Is(err, io.EOF) {
			if !sawRoot || len(stack) != 0 {
				return errors.New("unexpected EOF in JSON value")
			}
			return nil
		}
		if err != nil {
			return err
		}
		tokensSeen++

		if delim, ok := tok.(json.Delim); ok {
			switch delim {
			case '{':
				if len(stack) >= maxDepth {
					return errors.New("JSON nesting depth exceeded")
				}
				sawRoot = true
				stack = append(stack, jsonContainerFrame{
					kind:      '{',
					expectKey: true,
					seenKeys:  make(map[string]struct{}),
				})
			case '[':
				if len(stack) >= maxDepth {
					return errors.New("JSON nesting depth exceeded")
				}
				sawRoot = true
				stack = append(stack, jsonContainerFrame{kind: '['})
			case '}':
				if len(stack) == 0 || stack[len(stack)-1].kind != '{' {
					return errors.New("mismatched closing brace")
				}
				stack = stack[:len(stack)-1]
				if len(stack) > 0 && stack[len(stack)-1].kind == '{' {
					stack[len(stack)-1].expectKey = true
				}
			case ']':
				if len(stack) == 0 || stack[len(stack)-1].kind != '[' {
					return errors.New("mismatched closing bracket")
				}
				stack = stack[:len(stack)-1]
				if len(stack) > 0 && stack[len(stack)-1].kind == '{' {
					stack[len(stack)-1].expectKey = true
				}
			default:
				return fmt.Errorf("unexpected JSON delimiter %q", delim)
			}
			continue
		}

		sawRoot = true
		if len(stack) > 0 && stack[len(stack)-1].kind == '{' {
			top := &stack[len(stack)-1]
			if top.expectKey {
				key, ok := tok.(string)
				if !ok {
					return errors.New("expected string key")
				}
				if _, dup := top.seenKeys[key]; dup {
					return fmt.Errorf("duplicate key %q", key)
				}
				top.seenKeys[key] = struct{}{}
				top.expectKey = false
			} else {
				top.expectKey = true
			}
		}
	}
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
			return fmt.Errorf("unexpected parameter %q", k)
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
			return fmt.Errorf("unexpected parameter %q", k)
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
					"group":  map[string]any{"type": "string", "pattern": `^[A-Za-z0-9_-]{1,128}$`, "description": "Optional CNMC thematic group slug (e.g. 'grupo_telco', 'grupo_energia_electrica', 'grupo_gas_natural')."},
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
					"dataset_id": map[string]any{"type": "string", "pattern": `^[A-Za-z0-9_-]{1,128}$`, "description": "CKAN dataset slug or UUID (e.g. 'ds_24495_1', 'ds_24537_1')."},
				},
			},
			Annotations: ro,
		},
		{
			Name:        "cnmcdata_query_resource",
			Description: "Query tabular rows from a datastore-enabled CNMCData CKAN resource via datastore_search. Supports exact flat scalar filters, full-text search, safe sorting, and bounded pagination (1..500 rows).",
			InputSchema: map[string]any{
				"type":                 "object",
				"additionalProperties": false,
				"required":             []string{"resource_id"},
				"properties": map[string]any{
					"resource_id": map[string]any{"type": "string", "pattern": `^[A-Za-z0-9_-]{1,128}$`, "description": "Datastore-active resource UUID or slug (from cnmcdata_get_dataset)."},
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
					"sort":   map[string]any{"type": "string", "pattern": `^[A-Za-z0-9_]+ (asc|desc)$`, "description": "Optional sort expression '<column> asc' or '<column> desc' (e.g. 'mes desc')."},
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
			return nil, fmt.Errorf("unknown argument %q", k)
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
	return rpcResponse{JSONRPC: "2.0", ID: id, Error: &rpcError{Code: -32602, Message: "invalid arguments: " + msg}}
}

// toolJSONResponse encodes tool results as compact JSON inside content[0].text to stay well
// within the 2 MiB per-frame wire cap.
func toolJSONResponse(id json.RawMessage, payload any, isError bool) rpcResponse {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(payload); err != nil {
		return rpcResponse{JSONRPC: "2.0", ID: id, Error: &rpcError{Code: -32603, Message: "failed to encode tool response"}}
	}
	text := strings.TrimSuffix(buf.String(), "\n")
	return rpcResponse{
		JSONRPC: "2.0",
		ID:      id,
		Result: toolCallResult{
			Content: []toolContent{{Type: "text", Text: text}},
			IsError: isError,
		},
	}
}

func mapDomainError(id json.RawMessage, err error) rpcResponse {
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
		}, true)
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
		return toolJSONResponse(id, map[string]any{"error": errObj}, true)
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return toolJSONResponse(id, map[string]any{
			"error": map[string]any{
				"code":    "timeout",
				"message": "request timed out",
			},
		}, true)
	}
	return toolJSONResponse(id, map[string]any{
		"error": map[string]any{
			"code":    "internal_error",
			"message": err.Error(),
		},
	}, true)
}

func handleToolCall(ctx context.Context, client *ckan.Client, id json.RawMessage, rawParams json.RawMessage) rpcResponse {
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
			return rpcResponse{JSONRPC: "2.0", ID: id, Error: &rpcError{Code: -32602, Message: fmt.Sprintf("invalid tools/call params: unknown field %q", k)}}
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
		return callSearchDatasets(ctx, client, id, rawArgs)
	case "cnmcdata_get_dataset":
		return callGetDataset(ctx, client, id, rawArgs)
	case "cnmcdata_query_resource":
		return callQueryResource(ctx, client, id, rawArgs)
	case "cnmcdata_list_groups":
		return callListGroups(ctx, client, id, rawArgs)
	default:
		return rpcResponse{JSONRPC: "2.0", ID: id, Error: &rpcError{Code: -32602, Message: fmt.Sprintf("unknown tool %q", toolName)}}
	}
}

func callSearchDatasets(ctx context.Context, client *ckan.Client, id json.RawMessage, rawArgs json.RawMessage) rpcResponse {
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
			return mapDomainError(id, err)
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
		return mapDomainError(id, err)
	}
	res, err := client.SearchDatasets(ctx, opts)
	if err != nil {
		return mapDomainError(id, err)
	}
	return toolJSONResponse(id, res, false)
}

func callGetDataset(ctx context.Context, client *ckan.Client, id json.RawMessage, rawArgs json.RawMessage) rpcResponse {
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
		return mapDomainError(id, err)
	}
	res, err := client.GetDataset(ctx, dsID)
	if err != nil {
		return mapDomainError(id, err)
	}
	return toolJSONResponse(id, res, false)
}

func callQueryResource(ctx context.Context, client *ckan.Client, id json.RawMessage, rawArgs json.RawMessage) rpcResponse {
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
		return mapDomainError(id, err)
	}
	res, err := client.QueryResource(ctx, opts)
	if err != nil {
		return mapDomainError(id, err)
	}
	return toolJSONResponse(id, res, false)
}

func callListGroups(ctx context.Context, client *ckan.Client, id json.RawMessage, rawArgs json.RawMessage) rpcResponse {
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
		return mapDomainError(id, err)
	}
	res, err := client.ListGroups(ctx, query)
	if err != nil {
		return mapDomainError(id, err)
	}
	return toolJSONResponse(id, res, false)
}

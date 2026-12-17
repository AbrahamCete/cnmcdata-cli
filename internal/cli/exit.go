package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"time"

	"github.com/AbrahamCete/cnmcdata-cli/internal/ckan"
)

const (
	ExitOK       = 0
	ExitUpstream = 1
	ExitUsage    = 2
	ExitNotFound = 3

	writeChunkSize        = 32 * 1024
	stderrDiagnosticLimit = 250 * time.Millisecond
)

type cliErrorEnvelope struct {
	Error cliErrorBody `json:"error"`
}

type cliErrorBody struct {
	Code       string `json:"code"`
	Message    string `json:"message"`
	StatusCode int    `json:"status_code,omitempty"`
	RetryAfter string `json:"retry_after,omitempty"`
}

// WriteError emits a classified error in JSON or human mode and returns the stable exit code.
func WriteError(stderr io.Writer, human bool, err error) int {
	return writeError(context.Background(), stderr, human, err)
}

// WriteErrorContext emits a classified error respecting cancellation and a bounded write deadline.
func WriteErrorContext(ctx context.Context, stderr io.Writer, human bool, err error) int {
	return writeError(ctx, stderr, human, err)
}

type writeDeadliner interface {
	SetWriteDeadline(time.Time) error
}

func writeChunkContext(ctx context.Context, w io.Writer, chunk []byte) (int, error) {
	if ctx == nil || ctx.Done() == nil {
		return w.Write(chunk)
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if wd, ok := w.(writeDeadliner); ok {
		if dl, hasDL := ctx.Deadline(); hasDL {
			if wd.SetWriteDeadline(dl) == nil {
				defer func() { _ = wd.SetWriteDeadline(time.Time{}) }()
			}
		}
	}
	type writeRes struct {
		n   int
		err error
	}
	ch := make(chan writeRes, 1)
	go func() {
		n, err := w.Write(chunk)
		ch <- writeRes{n: n, err: err}
	}()
	select {
	case res := <-ch:
		return res.n, res.err
	case <-ctx.Done():
		if wd, ok := w.(writeDeadliner); ok {
			_ = wd.SetWriteDeadline(time.Now())
		}
		return 0, ctx.Err()
	}
}

func writeBytesContext(ctx context.Context, w io.Writer, data []byte) error {
	for len(data) > 0 {
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		n := len(data)
		if n > writeChunkSize {
			n = writeChunkSize
		}
		written, err := writeChunkContext(ctx, w, data[:n])
		if err != nil {
			return err
		}
		if written <= 0 {
			return io.ErrShortWrite
		}
		data = data[written:]
	}
	return nil
}

func writeError(ctx context.Context, stderr io.Writer, human bool, err error) int {
	code, body := classifyError(err)
	if stderr == nil {
		return code
	}
	var payload []byte
	if human {
		var buf bytes.Buffer
		fmt.Fprintf(&buf, "Error: %s\n", sanitizeText(body.Message))
		payload = buf.Bytes()
	} else {
		var buf bytes.Buffer
		enc := json.NewEncoder(&buf)
		enc.SetEscapeHTML(false)
		enc.SetIndent("", "  ")
		_ = enc.Encode(cliErrorEnvelope{Error: body})
		payload = ckan.EscapeJSONDisplayControls(buf.Bytes())
	}
	// Bound stderr diagnostic writes so a full stderr pipe never hangs or blocks SIGTERM.
	baseCtx := ctx
	if baseCtx == nil || baseCtx.Err() != nil {
		baseCtx = context.Background()
	}
	errCtx, cancel := context.WithTimeout(baseCtx, stderrDiagnosticLimit)
	defer cancel()
	_ = writeBytesContext(errCtx, stderr, payload)
	return code
}

func classifyError(err error) (int, cliErrorBody) {
	if err == nil {
		return ExitOK, cliErrorBody{}
	}
	var valErr *ckan.ValidationError
	if errors.As(err, &valErr) {
		return ExitUsage, cliErrorBody{Code: "invalid_arguments", Message: valErr.Message}
	}
	var nfErr *ckan.NotFoundError
	if errors.As(err, &nfErr) {
		return ExitNotFound, cliErrorBody{Code: "not_found", Message: nfErr.Message}
	}
	var upErr *ckan.UpstreamError
	if errors.As(err, &upErr) {
		errCode := "upstream_error"
		if upErr.Blocked {
			errCode = "rate_limited"
		}
		return ExitUpstream, cliErrorBody{
			Code:       errCode,
			Message:    upErr.Error(),
			StatusCode: upErr.StatusCode,
			RetryAfter: upErr.RetryAfter,
		}
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return ExitUpstream, cliErrorBody{Code: "timeout", Message: "request timed out"}
	}
	if errors.Is(err, context.Canceled) {
		return ExitUpstream, cliErrorBody{Code: "canceled", Message: "request canceled"}
	}
	return ExitUpstream, cliErrorBody{Code: "error", Message: strings.TrimSpace(err.Error())}
}

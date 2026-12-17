package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"

	"github.com/AbrahamCete/cnmcdata-cli/internal/ckan"
)

const (
	ExitOK       = 0
	ExitUpstream = 1
	ExitUsage    = 2
	ExitNotFound = 3

	writeChunkSize = 32 * 1024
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
		written, err := w.Write(data[:n])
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
	// Do not skip stderr emission when the error itself is context cancellation/deadline;
	// use a background check only if ctx is still active, otherwise write once best-effort.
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
	if ctx != nil && ctx.Err() == nil {
		_ = writeBytesContext(ctx, stderr, payload)
	} else {
		_, _ = stderr.Write(payload)
	}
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

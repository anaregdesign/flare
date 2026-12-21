package metrics

import (
	"context"
	"fmt"
	"testing"

	"connectrpc.com/connect"
)

func TestHandlerCodes(t *testing.T) {
	for _, tc := range []struct {
		err  error
		code string
	}{
		{nil, "ok"},
		{connect.NewError(connect.Code(777), context.Canceled), "unknown"},
		{context.Canceled, "canceled"},
		{context.DeadlineExceeded, "deadline_exceeded"},
		{fmt.Errorf("interrupted: %w", context.Canceled), "canceled"},
		{fmt.Errorf("timed out: %w", context.DeadlineExceeded), "deadline_exceeded"},
		{fmt.Errorf("interrupted: %w", connect.NewError(connect.CodeAborted, context.Canceled)), "aborted"},
		{connect.NewError(connect.CodeUnknown, context.DeadlineExceeded), "unknown"},
	} {
		if got := handlerCode(tc.err); got != tc.code {
			t.Errorf("got %s, want %s", got, tc.code)
		}
	}
}

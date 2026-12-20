package metrics

import (
	"context"
	"testing"

	"connectrpc.com/connect"
)

func TestHandlerCodes(t *testing.T) {
	for _, tc := range []struct {
		err  error
		code string
	}{
		{nil, "ok"},
		{context.Canceled, "canceled"},
		{context.DeadlineExceeded, "deadline_exceeded"},
		{connect.NewError(connect.CodeUnknown, context.DeadlineExceeded), "unknown"},
	} {
		if got := handlerCode(tc.err); got != tc.code {
			t.Errorf("got %s, want %s", got, tc.code)
		}
	}
}

package sdk_test

import (
	"github.com/anaregdesign/whistle/sdks/go"
	"math"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestPushProgress(t *testing.T) {
	for _, h := range []http.Header{
		nil, {"Whistle-Progress": {"1", "2"}}, {"Whistle-Progress": {"1"}, "whistle-progress": {"1"}},
		{"Whistle-Progress": {"01"}}, {"Whistle-Progress": {"+1"}}, {"Whistle-Progress": {"1,2"}},
		{"Whistle-Progress": {"18446744073709551616"}},
	} {
		if _, err := sdk.PushProgress(h); err == nil {
			t.Fatalf("accepted %v", h)
		}
	}
	for s, n := range map[string]uint64{"0": 0, "1": 1, "18446744073709551615": math.MaxUint64} {
		got, err := sdk.PushProgress(http.Header{"whistle-progress": {s}})
		if got != n || err != nil {
			t.Fatal(got, err)
		}
		w := httptest.NewRecorder()
		err = sdk.ContinuePush(w, n)
		if n == 0 {
			if err == nil || w.Code != 500 {
				t.Fatal("zero progress must fail closed")
			}
		} else if err != nil || w.Code != 409 || w.Header().Get("Whistle-Continue") != s {
			t.Fatal(w, err)
		}
	}
}

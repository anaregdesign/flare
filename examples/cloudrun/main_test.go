package main

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"

	"cloud.google.com/go/auth"
	sdk "github.com/anaregdesign/whistle/sdks/go"
	"google.golang.org/protobuf/encoding/protojson"
)

type identity struct{}

func (identity) Token(context.Context) (*auth.Token, error) { return &auth.Token{Value: "access"}, nil }

type transport func(*http.Request) (*http.Response, error)

func (f transport) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

func TestDispatch(t *testing.T) {
	const job = "projects/p/locations/asia-northeast1/jobs/report"
	for _, tc := range []struct {
		sub    string
		status int
		body   string
		want   int
	}{
		{"other", 0, "", 400},
		{"reports", 403, `{"error":{"code":403}}`, 503},
		{"reports", 200, `{}`, 503},
		{"reports", 200, `{"name":"op","error":{"code":13}}`, 503},
		{"reports", 200, `{"name":"operations/1"}`, 204},
	} {
		dispatched := false
		pushDeadline := time.Now().Add(3 * time.Second).UnixMilli()
		client := &http.Client{Transport: transport(func(r *http.Request) (*http.Response, error) {
			dispatched = true
			if deadline, ok := r.Context().Deadline(); !ok || deadline.UnixMilli() >= pushDeadline {
				t.Fatal("Jobs API call exceeds the Push budget")
			}
			if r.Method != "POST" || r.URL.String() != "https://run.googleapis.com/v2/"+job+":run" ||
				r.Header.Get("Authorization") != "Bearer access" {
				t.Fatal("unexpected Jobs API request")
			}
			var got, want any
			const expected = `{"overrides":{"containerOverrides":[{"name":"worker","env":[{"name":"WHISTLE_PUBLICATION_ID","value":"pub-a"},{"name":"WHISTLE_SUBSCRIPTION","value":"reports"}]}]}}`
			if json.NewDecoder(r.Body).Decode(&got) != nil || json.Unmarshal([]byte(expected), &want) != nil || !reflect.DeepEqual(got, want) {
				t.Fatalf("unsafe or incomplete override: %v", got)
			}
			return &http.Response{StatusCode: tc.status, Body: io.NopCloser(strings.NewReader(tc.body))}, nil
		})}
		d := dispatcher{topic: "jobs", subscription: "reports", job: job, container: "worker", identity: identity{}, client: client}
		body, err := protojson.Marshal(&sdk.Delivery{Namespace: "flint",
			Subscription: tc.sub, PublicationId: "pub-a", Attempt: 1, DeliveryId: "delivery-a", Lane: sdk.LaneNormal,
			Deadline: time.Now().Add(30 * time.Second).UnixMilli(), PushDeadline: pushDeadline,
			Origin: &sdk.Origin{EventId: make([]byte, 32)}, TransportEventId: make([]byte, 32),
			Message: &sdk.Message{Topic: "jobs", Id: "a", Data: []byte("private"), Attributes: map[string]string{"job": "untrusted"}},
		})
		if err != nil {
			t.Fatal(err)
		}
		w := httptest.NewRecorder()
		d.dispatch(w, httptest.NewRequest("POST", "/dispatch", bytes.NewReader(body)))
		if w.Code != tc.want || dispatched != (tc.status != 0) {
			t.Fatalf("dispatch = %v %v, want %d", dispatched, w.Code, tc.want)
		}
	}
}

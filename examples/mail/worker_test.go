package main

import (
	"bytes"
	"context"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"net/textproto"
	"os"
	"strings"
	"testing"
	"time"

	sdk "github.com/anaregdesign/whistle/sdks/go"
	"google.golang.org/protobuf/encoding/protojson"
)

func testWorker(t *testing.T) *worker {
	t.Helper()
	dir, err := os.OpenRoot(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { dir.Close() })
	return &worker{topic: "jobs", subscription: "mail", dir: dir}
}

func save(t *testing.T, w *worker, j job) {
	t.Helper()
	body, err := json.Marshal(j)
	if err != nil {
		t.Fatal(err)
	}
	if err := w.dir.WriteFile("mail-a.json", body, 0600); err != nil {
		t.Fatal(err)
	}
}

func sample() *sdk.Delivery {
	return &sdk.Delivery{Namespace: "flint", Subscription: "mail", Lane: sdk.LaneNormal, PublicationId: "pub-a", Attempt: 1,
		Origin: &sdk.Origin{EventId: make([]byte, 32)}, TransportEventId: make([]byte, 32),
		DeliveryId: "delivery-a", Deadline: time.Now().Add(30 * time.Second).UnixMilli(),
		Message: &sdk.Message{Topic: "jobs", Type: "mail.send", Id: "mail-a", Data: []byte("mail-a")},
	}
}

func TestPushToSMTP(t *testing.T) {
	w := testWorker(t)
	save(t, w, job{"sender@example.invalid", "user@example.invalid", "Subject", "private text", time.Now().Add(time.Minute)})
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	w.smtp = listener.Addr().String()
	received := make(chan string, 1)
	go func() {
		defer close(received)
		conn, err := listener.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
		c := textproto.NewConn(conn)
		_ = c.PrintfLine("220 local test sink")
		for _, prefix := range []string{"EHLO ", "MAIL FROM:<sender@example.invalid>", "RCPT TO:<user@example.invalid>", "DATA"} {
			line, err := c.ReadLine()
			if err != nil || !strings.HasPrefix(line, prefix) {
				return
			}
			if prefix != "DATA" {
				_ = c.PrintfLine("250 OK")
			}
		}
		_ = c.PrintfLine("354 send data")
		body, err := c.ReadDotBytes()
		if err != nil {
			return
		}
		received <- string(body)
		_ = c.PrintfLine("250 accepted")
	}()
	handler := w.push("testtoken")
	d := sample()
	d.PushDeadline = time.Now().Add(10 * time.Second).UnixMilli()
	post := func(token string) int {
		t.Helper()
		raw, err := protojson.Marshal(d)
		if err != nil {
			t.Fatal(err)
		}
		r := httptest.NewRequest(http.MethodPost, "/mail", bytes.NewReader(raw))
		r.Header.Set("Authorization", "Bearer "+token)
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, r)
		return rec.Code
	}
	if post("wrong") != 401 || post("testtoken") != 204 {
		t.Fatal("expected authenticated SMTP delivery")
	}
	body := <-received
	if !strings.Contains(body, "Message-ID: <mail-a@whistle.invalid>") || !strings.Contains(body, "private text") {
		t.Fatalf("unexpected mail content: %q", body)
	}
	listener.Close()
	d.Attempt++
	d.DeliveryId = "delivery-b"
	if post("testtoken") != 204 {
		t.Fatal("duplicate did not reuse completion marker")
	}
}

func TestEligibility(t *testing.T) {
	w := testWorker(t)
	j := job{"sender@example.invalid", "user@example.invalid", "Subject", "private text", time.Now().Add(time.Minute)}
	save(t, w, j)
	d := sample()
	d.Message.Data = []byte("../mail-a")
	if err := w.deliver(t.Context(), d); err != errInvalid {
		t.Error("accepted arbitrary path")
	}
	d = sample()
	d.Deadline = time.Now().UnixMilli()
	if err := w.deliver(t.Context(), d); err == nil {
		t.Error("accepted stale delivery")
	}
	d = sample()
	d.PushDeadline = time.Now().UnixMilli()
	if err := w.deliver(t.Context(), d); err != context.DeadlineExceeded {
		t.Errorf("ignored Push deadline: %v", err)
	}
	d = sample()
	j.Subject = "hello\r\nBcc: another@example.invalid"
	save(t, w, j)
	if err := w.deliver(t.Context(), d); err != errInvalid {
		t.Error("accepted mail header injection")
	}
	j.Subject = "hello"
	j.ExpiresAt = time.Now().Add(-time.Second)
	save(t, w, j)
	if err := w.deliver(t.Context(), d); err != nil {
		t.Fatalf("expired mail should be skipped: %v", err)
	}
	if _, err := w.dir.Stat("mail-a.done"); err != nil {
		t.Fatal(err)
	}
	for _, addr := range []string{"example.org:25", "192.168.1.2:25", "localhost:25", "127.0.0.1:0"} {
		if local(addr) {
			t.Errorf("accepted %s", addr)
		}
	}
}

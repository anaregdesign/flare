package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"mime"
	"mime/quotedprintable"
	"net"
	"net/mail"
	"net/smtp"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/anaregdesign/whistle/sdks/go"
)

var errInvalid = errors.New("invalid mail job")

type worker struct {
	topic, subscription, smtp string
	dir                       *os.Root
	mu                        sync.Mutex
}

type job struct {
	From, To, Subject, Text string
	ExpiresAt               time.Time
}

func (w *worker) deliver(ctx context.Context, d *sdk.Delivery) error {
	m := d.Message
	id := string(m.Data)
	if d.Subscription != w.subscription || m.Topic != w.topic || m.Type != "mail.send" || !jobID.MatchString(id) {
		return errInvalid
	}
	// This example has one process. Flint should check eligibility and claim
	// the job transactionally in the application's store.
	w.mu.Lock()
	defer w.mu.Unlock()
	if _, err := w.dir.Stat(id + ".done"); err == nil {
		return nil
	} else if !os.IsNotExist(err) {
		return err
	}
	raw, err := w.dir.ReadFile(id + ".json")
	if err != nil {
		return err
	}
	var j job
	if json.Unmarshal(raw, &j) != nil || j.ExpiresAt.IsZero() || !address(j.From) || !address(j.To) || strings.ContainsAny(j.Subject, "\r\n") {
		return errInvalid
	}
	if time.Now().Before(j.ExpiresAt) {
		// Reserve time for a Pull ACK or an HTTP response.
		deadline := time.UnixMilli(d.Deadline).Add(-time.Second)
		if d.PushDeadline != 0 {
			deadline = time.UnixMilli(d.PushDeadline).Add(-100 * time.Millisecond)
		}
		if !time.Now().Before(deadline) {
			return context.DeadlineExceeded
		}
		work, cancel := context.WithDeadline(ctx, deadline)
		defer cancel()
		if err := j.send(work, w.smtp, id); err != nil {
			return err
		}
	}
	// A crash between SMTP acceptance and this marker can repeat an email.
	return w.dir.WriteFile(id+".done", nil, 0600)
}

func address(value string) bool {
	a, err := mail.ParseAddress(value)
	return err == nil && value == a.Address && !strings.ContainsAny(value, "\r\n")
}

// send only talks to a local test sink. Use the application's authenticated
// TLS transport when adapting this example for real mail.
func (j job) send(ctx context.Context, addr, id string) error {
	conn, err := (&net.Dialer{}).DialContext(ctx, "tcp", addr)
	if err != nil {
		return err
	}
	defer conn.Close()
	stop := context.AfterFunc(ctx, func() { _ = conn.Close() })
	defer stop()
	if err := conn.SetDeadline(time.Now().Add(6 * time.Second)); err != nil {
		return err
	}
	c, err := smtp.NewClient(conn, "localhost")
	if err != nil {
		return err
	}
	defer c.Close()
	if err := c.Mail(j.From); err != nil {
		return err
	}
	if err := c.Rcpt(j.To); err != nil {
		return err
	}
	data, err := c.Data()
	if err != nil {
		return err
	}
	_, err = fmt.Fprintf(data, "From: %s\r\nTo: %s\r\nSubject: %s\r\nDate: %s\r\nMessage-ID: <%s@whistle.invalid>\r\nMIME-Version: 1.0\r\nContent-Type: text/plain; charset=utf-8\r\nContent-Transfer-Encoding: quoted-printable\r\n\r\n",
		j.From, j.To, mime.QEncoding.Encode("utf-8", j.Subject), time.Now().UTC().Format(time.RFC1123Z), id)
	if err != nil {
		return err
	}
	text := quotedprintable.NewWriter(data)
	if _, err := text.Write([]byte(j.Text)); err != nil {
		return err
	}
	if err := text.Close(); err != nil {
		return err
	}
	return data.Close()
}

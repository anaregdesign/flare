# Deliver a mail job to a local SMTP sink

This example runs against a Whistle server and a local SMTP test sink such as
Mailpit. It uses a single-partition Topic named `jobs` and a Subscription named
`mail`. Set `WHISTLE_NAMESPACE=flint` for the registered Namespace. Set `WHISTLE_TOPIC` and `WHISTLE_SUBSCRIPTION` to use different names.
Use fictional addresses and test messages. The SMTP client and Push listener
only accept literal loopback addresses. The default Whistle URL is
`https://127.0.0.1:8080`. Set `WHISTLE_URL` to the HTTPS origin matching the Server certificate.

Run the self-contained SMTP test from the repository root with
`go test ./examples/mail -run TestPushToSMTP`. It opens a temporary local
listener and makes no external delivery.

## Try a publication

Create a private work directory in the receiver's terminal. Each immutable
reference identifies one application job. Use a fresh ID for a new job.

```sh
export MAIL_JOB_DIR="$(mktemp -d)"
cat >"$MAIL_JOB_DIR/mail-demo.json" <<'JSON'
{
  "From": "sender@example.invalid",
  "To": "reader@example.invalid",
  "Subject": "Local notification",
  "Text": "Delivered through Whistle.",
  "ExpiresAt": "2099-01-01T00:00:00Z"
}
JSON
```

Start a local test sink at `127.0.0.1:1025` or override `MAIL_SMTP_ADDR`.
Choose one receiver matching the configured Subscription. Set `MAIL_CA_FILE` to the Server CA path in both terminals. Use client certificates with the URI grants configured for each operation.

For Pull, the following worker polls the normal and redrive lanes on partition
zero. It passes back the receipt after processing and sends a Nack on failure.

```sh
MAIL_MODE=pull MAIL_CERT_FILE=/path/to/pull.crt MAIL_KEY_FILE=/path/to/pull.key go run ./examples/mail
```

For Push, configure Whistle with endpoint `http://127.0.0.1:8090/mail` and
the matching Push bearer file. Run Whistle and the receiver in the same network
namespace. To change the loopback listener set `MAIL_PUSH_ADDR`.

```sh
MAIL_MODE=push MAIL_PUSH_TOKEN_FILE=/path/to/push-token go run ./examples/mail
```

In a second terminal, publish the job reference. The publisher needs only
the opaque ID and its own credential.

```sh
MAIL_MODE=publish MAIL_JOB_ID=mail-demo MAIL_CERT_FILE=/path/to/publisher.crt MAIL_KEY_FILE=/path/to/publisher.key go run ./examples/mail
```

Check the test sink for the message and the private directory for
`mail-demo.done`. The receiver skips completed or expired jobs. Repeating the
same Publish within seven days returns the same publication ID. Remove the
private test files when finished.

## Applying the pattern to Flint

Keep the account change and mail outbox entry in one Flint transaction.
Relay the opaque `mail-*` reference after commit. Retry uncertain publishes
with the same producer fields within the deduplication window. Keep the
address, link token, body and SMTP credentials in the application.

The example serializes delivery in a single receiver process and creates a
local marker after SMTP acceptance. For multiple workers use Flint's guarded
lease and recheck account status, link eligibility, history and expiry before
sending. Use the application's authenticated TLS transport. Track completion
by the immutable business job ID across retries, redrives and later publications.
A crash after SMTP acceptance can still duplicate an email. Enforce deduplication
at the sending provider where available.

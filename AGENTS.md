# Working on Whistle

- Track work in a GitHub Issue. Check open Issues and pull requests for overlap before starting and link the Issue from the pull request to `main`.
- Review the [external specification](docs/specification.md), [verification record](docs/verification.md), Lean model and implementation together when changing behavior. Keep tests next to the code they cover.
- Release Go modules independently using GitHub tags under `pb/v`, `sdks/go/v`, `sdks/go/direct/v` and `server/v`. When dependencies change, publish the bindings before the common SDK, then Direct and finally the Server. Only Server tags publish images. Keep the examples in their own local module.
- During `v0.*.*`, update `whistle.v1` in place and remove implementations and documentation kept solely for backward compatibility. Regenerate bindings with `cd pb && buf generate`.
- Read configuration from the environment and mounted files. Keep `server/cmd/whistle` focused on dependency assembly and process lifecycle. Reject application arguments and keep secrets out of logs and history.
- Keep the broker and RPC Handler in `sdks/go/direct`. Keep the common Go client independent of Hitch and the Server. Use the public Hitch Direct SDK. Keep durable publication, retry, settlement, history and dead-letter decisions in Whistle. Reconcile ambiguous outcomes. Never ACK a Hitch range before durable settlement.
- Keep examples for application-specific effects such as email and Cloud Run Jobs outside the broker.
- Before submitting, run `scripts/check-modules.sh` and the relevant Buf and Lean checks from [CI](.github/workflows/ci.yml). Use `scripts/check-hitch.sh` for live integration with three disposable Stores.

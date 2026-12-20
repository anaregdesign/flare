# Trigger a Cloud Run Job from Push

This receiver relies on the [Cloud Run Invoker IAM check](https://docs.cloud.google.com/run/docs/authenticating/service-to-service)
for authentication before the request reaches the container. Deploy it as a
private **service** with that check enabled. Do not expose the handler directly.
The target **Job** is a separate resource.

1. From the repository root, run `go test ./examples/cloudrun` and build the
   receiver with `CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -o receiver ./examples/cloudrun`.
   Use the binary as the entrypoint of a nonroot Linux container with CA roots.
2. Set `WHISTLE_TOPIC=jobs`, `WHISTLE_SUBSCRIPTION=reports`,
   `JOB_NAME=projects/PROJECT/locations/REGION/jobs/JOB` and
   `JOB_CONTAINER=worker` on the service. Replace the Job path and container
   name with those of an existing Job. Cloud Run supplies `PORT` and `K_SERVICE`.
3. Grant only the Whistle sender service account `roles/run.invoker` on the
   receiver. For the Subscription's Push endpoint use the service URL with
   `/dispatch` appended. Set the Google ID token audience to the canonical
   service URL without that path.
4. Give the receiver its own service account with `run.jobs.run` and
   `run.jobs.runWithOverrides` on the one Job. The
   [Jobs Executor With Overrides role](https://docs.cloud.google.com/iam/docs/roles-permissions/run)
   includes both and cancellation. The receiver obtains an OAuth access token
   from Application Default Credentials.

The receiver invokes [jobs.run](https://docs.cloud.google.com/run/docs/reference/rest/v2/projects.locations.jobs/run)
with only `WHISTLE_PUBLICATION_ID` and `WHISTLE_SUBSCRIPTION` as container environment
overrides. The Job should resolve these references against application state
and guard its effect with a durable idempotency record. Neither the message
body nor arbitrary metadata is passed into the Job.

HTTP 204 means that the API accepted an Operation. Monitor Job completion and
handle execution failures separately. A timeout or lost response may trigger
another execution for the same publication. The local test uses a fake Jobs API
and makes no cloud calls.

FROM --platform=$BUILDPLATFORM golang:1.26.11-alpine@sha256:ecb67f987aa1a57794c91d19ade7ae0209f2f0f5496aaef9e6ae85ddf92d02ab AS build
WORKDIR /src
ARG GOWORK=/src/go.work
ENV GOTOOLCHAIN=local GOWORK=$GOWORK CGO_ENABLED=0
COPY go.work go.work.sum ./
COPY examples/go.mod examples/go.sum ./examples/
COPY sdks/go/ ./sdks/go/
COPY pb/ ./pb/
COPY server/ ./server/

WORKDIR /src/server
# Source CI uses the workspace. The release job resolves published modules.
RUN if [ "$GOWORK" = off ]; then \
        go list -mod=readonly -m -f '{{if .Replace}}{{.Path}}{{end}}' all >/tmp/replacements && \
        test ! -s /tmp/replacements; \
    fi

ARG TARGETOS
ARG TARGETARCH
ENV GOOS=$TARGETOS GOARCH=$TARGETARCH
RUN go build -mod=readonly -trimpath -buildvcs=false -o /rootfs/whistle ./cmd/whistle

# Ship notices for Go and the modules linked into the server.
RUN set -eu; \
    licenses=/rootfs/usr/share/licenses; \
    mkdir -p "$licenses/go"; \
    cp "$(go env GOROOT)"/LICENSE "$(go env GOROOT)"/PATENTS "$licenses/go/"; \
    go list -mod=readonly -deps -f '{{with .Module}}{{if not .Main}}{{.Path}} {{.Dir}}{{end}}{{end}}' \
        ./cmd/whistle > /tmp/modules; \
    sort -u /tmp/modules | while read -r module directory; do \
        [ -n "$module" ] || continue; \
        mkdir -p "$licenses/$module"; \
        for notice in "$directory"/LICENSE* "$directory"/NOTICE*; do \
            if [ -f "$notice" ]; then cp "$notice" "$licenses/$module/"; fi; \
        done; \
    done

FROM scratch
COPY --from=build /rootfs/ /
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
USER 65532:65532
EXPOSE 8080
ENTRYPOINT ["/whistle"]

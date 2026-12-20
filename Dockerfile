# syntax=docker/dockerfile:1
FROM --platform=$BUILDPLATFORM golang:1.26-bookworm AS build
ARG TARGETOS=linux TARGETARCH VERSION=dev
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH \
    go build -trimpath -ldflags "-s -w -X main.version=$VERSION" -o /out/rtl-amr ./cmd/rtl-amr

FROM debian:bookworm-slim
# rtl_tcp comes from the librtlsdr tools package.
RUN apt-get update \
 && apt-get install -y --no-install-recommends rtl-sdr ca-certificates \
 && rm -rf /var/lib/apt/lists/* \
 && useradd --system --uid 10001 --gid plugdev --no-create-home --shell /usr/sbin/nologin rtlamr
COPY --from=build /out/rtl-amr /usr/local/bin/rtl-amr
USER rtlamr
EXPOSE 1234
HEALTHCHECK --interval=30s --timeout=5s --start-period=60s --retries=3 \
  CMD ["/usr/local/bin/rtl-amr", "healthcheck"]
ENTRYPOINT ["/usr/local/bin/rtl-amr"]

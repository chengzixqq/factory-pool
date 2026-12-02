FROM golang:1.27 AS build

WORKDIR /src
ENV CGO_ENABLED=0
COPY go.mod go.sum ./
COPY cmd/ ./cmd/
COPY internal/ ./internal/
RUN mkdir -p /rootfs/etc/ssl/certs \
    && mkdir -m 0700 /rootfs/data \
    && cp /etc/ssl/certs/ca-certificates.crt /rootfs/etc/ssl/certs/ \
    && go build -trimpath -ldflags="-s -w" -o /rootfs/factory-pool ./cmd/factory-pool

FROM scratch

# Seed an empty /data with the ownership needed by a fresh named volume.
COPY --from=build --chown=65532:65532 /rootfs/ /
USER 65532:65532
ENV FP_DATA_DIR=/data FP_LISTEN=0.0.0.0:8080
ENTRYPOINT ["/factory-pool"]

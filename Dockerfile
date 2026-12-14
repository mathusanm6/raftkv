# Build stage
FROM --platform=$BUILDPLATFORM golang:1.26-alpine AS builder
ARG TARGETOS=linux
ARG TARGETARCH=amd64
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY cmd/ cmd/
COPY pkg/ pkg/
COPY proto/ proto/
RUN CGO_ENABLED=0 GOOS=${TARGETOS} GOARCH=${TARGETARCH} go build -o /out/raftkv ./cmd/raftkv \
 && CGO_ENABLED=0 GOOS=${TARGETOS} GOARCH=${TARGETARCH} go build -o /out/shardedkv ./cmd/shardedkv \
 && CGO_ENABLED=0 GOOS=${TARGETOS} GOARCH=${TARGETARCH} go build -o /out/loadgen ./cmd/loadgen

# Runtime stage for raftkv
FROM alpine:3.20 AS raftkv
RUN apk add --no-cache ca-certificates tzdata
COPY --from=builder /out/raftkv /usr/local/bin/raftkv
EXPOSE 9000 9001 8080
ENTRYPOINT ["/usr/local/bin/raftkv"]

# Runtime stage for shardedkv
FROM alpine:3.20 AS shardedkv
RUN apk add --no-cache ca-certificates tzdata
COPY --from=builder /out/shardedkv /usr/local/bin/shardedkv
EXPOSE 9000 8080
ENTRYPOINT ["/usr/local/bin/shardedkv"]

# Runtime stage for loadgen
FROM alpine:3.20 AS loadgen
RUN apk add --no-cache ca-certificates tzdata
COPY --from=builder /out/loadgen /usr/local/bin/loadgen
ENTRYPOINT ["/usr/local/bin/loadgen"]

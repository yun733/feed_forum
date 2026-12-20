# ==================== Stage 1: Builder ====================
FROM golang:1.25-alpine AS builder

ARG GOPROXY=https://goproxy.cn,direct
ENV GOPROXY=${GOPROXY} \
    CGO_ENABLED=0 \
    GOOS=linux \
    GOARCH=amd64

WORKDIR /src

COPY . .
RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    if [ -d vendor ]; then \
        go build -mod=vendor -trimpath -ldflags="-s -w" -o /out/manager ./cmd/main.go; \
    else \
        go mod download && go build -trimpath -ldflags="-s -w" -o /out/manager ./cmd/main.go; \
    fi

# ==================== Stage 2: Runtime ====================
FROM alpine:3.22

RUN apk upgrade --no-cache \
    && apk add --no-cache ca-certificates tzdata \
    && addgroup -g 10001 -S appgroup \
    && adduser -u 10001 -S appuser -G appgroup

ENV TZ=Asia/Shanghai

WORKDIR /app
COPY --from=builder /out/manager /usr/local/bin/manager

USER 10001:10001

EXPOSE 8080 8081

ENTRYPOINT ["/usr/local/bin/manager"]

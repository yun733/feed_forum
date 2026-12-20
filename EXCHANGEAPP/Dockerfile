# ==================== Stage 1: Builder ====================
# 使用官方 Go 1.25 Alpine 镜像作为编译环境（仅用于构建，不会进入最终镜像）
FROM golang:1.25-alpine AS builder

# 可通过 --build-arg GOPROXY=... 覆盖，默认使用国内镜像源避免拉依赖超时
ARG GOPROXY=https://goproxy.cn,direct
ENV GOPROXY=${GOPROXY} \
    CGO_ENABLED=0 \
    GOOS=linux \
    GOARCH=amd64

WORKDIR /src

# 拷贝源码（如果本地已执行 `go mod vendor`，优先走 -mod=vendor 离线可复现构建；
# 否则自动执行 `go mod download` 在线拉取依赖）：
# -trimpath 去掉本机路径；-ldflags="-s -w" 剥离符号表和 DWARF 调试信息减小体积
COPY . .
RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    if [ -d vendor ]; then \
        go build -mod=vendor -trimpath -ldflags="-s -w" -o /out/exchangeapp .; \
    else \
        go mod download && go build -trimpath -ldflags="-s -w" -o /out/exchangeapp .; \
    fi

# ==================== Stage 2: Runtime ====================
# 选用 alpine:3.22（约 20MB 含二进制）：保留最小 shell/wget 便于排障探针与 CoreDNS，
# 构建时先执行 apk upgrade 拉齐最新安全补丁，并以非 root 用户运行。
FROM alpine:3.22

# ca-certificates（HTTPS/TLS 校验）+ tzdata（配合 MySQL DSN loc=Local 和日志本地时区）
RUN apk upgrade --no-cache \
    && apk add --no-cache ca-certificates tzdata \
    && addgroup -g 10001 -S appgroup \
    && adduser -u 10001 -S appuser -G appgroup

ENV TZ=Asia/Shanghai

WORKDIR /app
COPY --from=builder /out/exchangeapp /usr/local/bin/exchangeapp
COPY --from=builder /src/config/config.yml /etc/exchangeapp/config.yml

RUN chown -R appuser:appgroup /app /etc/exchangeapp

USER 10001:10001

# 9090: HTTP 业务端口；9091: 内部管理/探针/指标端口（/healthz, /readyz, 后续 /metrics）
EXPOSE 9090 9091

ENTRYPOINT ["/usr/local/bin/exchangeapp"]
CMD ["--role=api", "--config=/etc/exchangeapp/config.yml"]

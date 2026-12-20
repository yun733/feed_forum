# ==================== Stage 1: Builder ====================
# 多阶段构建：Node 编译环境仅用于打包静态产物，不进入最终生产镜像
FROM node:20-alpine AS builder

# 默认官方源（适合 GitHub Actions）；本地构建可通过 --build-arg NPM_REGISTRY=https://registry.npmmirror.com 加速
ARG NPM_REGISTRY=https://registry.npmjs.org

WORKDIR /src

# 先拷贝依赖清单利用 Docker Buildx 层缓存 + npm 缓存挂载，源码改动不重装 node_modules
COPY package.json package-lock.json ./
RUN --mount=type=cache,target=/root/.npm \
    npm config set registry "${NPM_REGISTRY}" && npm ci

# 拷贝业务源码并执行 TypeScript 类型检查 + Vite 生产构建
COPY . .
RUN npm run build

# ==================== Stage 2: Runtime ====================
# 使用官方非 root Nginx 镜像（UID 101，监听 8080 端口，基于受支持的 Alpine 3.22），符合 K8s 最小权限安全基线
FROM nginxinc/nginx-unprivileged:alpine3.22

# 构建期临时切 root 执行 apk upgrade 拉齐 Alpine 安全补丁（修复 OpenSSL CVE-2026-31789 等 OS 漏洞），
# 随后切回数字 UID 101 运行（数字 UID 可直接通过 K8s runAsNonRoot: true 校验）
USER root
RUN apk upgrade --no-cache
USER 101

COPY nginx.conf /etc/nginx/conf.d/default.conf
COPY --from=builder /src/dist /usr/share/nginx/html

EXPOSE 8080

CMD ["nginx", "-g", "daemon off;"]

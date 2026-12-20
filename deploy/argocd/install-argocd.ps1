# 一键在本地 Kind 集群部署 Argo CD 并纳管 Feed Forum 全栈（Infra + Dev App + Monitoring）
param(
    [switch]$RecreateCluster
)

$ErrorActionPreference = "Stop"

$RepoRoot = Resolve-Path (Join-Path $PSScriptRoot "..\..")
$KindConfig = Join-Path $RepoRoot "deploy\kind\kind-config.yaml"
$ClusterName = "feed-forum"

Write-Host "=== 1. 检查 Docker Desktop 运行状态 ===" -ForegroundColor Cyan
docker info > $null 2>&1
if ($LASTEXITCODE -ne 0) {
    throw "Docker Desktop 未启动，请先打开 Docker Desktop 并等待 Engine 就绪后再运行本脚本。"
}

Write-Host "=== 2. 检查 / 创建 Kind 集群 ($ClusterName) ===" -ForegroundColor Cyan
$clusters = kind get clusters 2>$null
if ($RecreateCluster -and ($clusters -contains $ClusterName)) {
    Write-Host "按参数要求重建 Kind 集群（启用 30080 前端与 30443 Argo CD 宿主机端口映射）..." -ForegroundColor Yellow
    kind delete cluster --name $ClusterName
    $clusters = @()
}

if (-not ($clusters -contains $ClusterName)) {
    kind create cluster --config $KindConfig
} else {
    Write-Host "复用已有 Kind 集群: $ClusterName（若早期集群未映射 30080/30443 端口，可加 -RecreateCluster 重建或使用 port-forward）" -ForegroundColor Yellow
}

kubectl config use-context "kind-$ClusterName"

Write-Host "=== 3. 安装 Argo CD（使用 Server-Side Apply 规避大型 CRD 注解超限） ===" -ForegroundColor Cyan
kubectl create namespace argocd --dry-run=client -o yaml | kubectl apply -f -
kubectl apply --server-side --force-conflicts -n argocd -f https://raw.githubusercontent.com/argoproj/argo-cd/stable/manifests/install.yaml

Write-Host "=== 4. 注入自定义配置（30s Git 轮询 + 自研 FeedWorker CRD Lua 健康检查 + NodePort 30443） ===" -ForegroundColor Cyan
kubectl patch configmap argocd-cm -n argocd --type merge --patch-file (Join-Path $PSScriptRoot "argocd-cm-patch.yaml")
kubectl patch service argocd-server -n argocd --type merge --patch-file (Join-Path $PSScriptRoot "argocd-server-nodeport-patch.yaml")
kubectl rollout restart statefulset argocd-application-controller -n argocd

Write-Host "=== 5. 等待 Argo CD 核心组件就绪 ===" -ForegroundColor Cyan
kubectl rollout status deployment/argocd-server -n argocd --timeout=300s
kubectl rollout status deployment/argocd-repo-server -n argocd --timeout=300s
kubectl rollout status statefulset/argocd-application-controller -n argocd --timeout=300s

Write-Host "=== 6. 注册 AppProject 与 GitOps Applications ===" -ForegroundColor Cyan
kubectl apply -f (Join-Path $PSScriptRoot "project-feed-forum.yaml")
kubectl apply -f (Join-Path $PSScriptRoot "app-infra.yaml")

Write-Host "等待 infra 命名空间中 MySQL / Redis / RabbitMQ 就绪（首次拉镜像约 1~2 分钟）..." -ForegroundColor Yellow
for ($i = 0; $i -lt 30; $i++) {
    $nsExists = kubectl get sts mysql -n infra --ignore-not-found 2>$null
    if ($nsExists) { break }
    Start-Sleep -Seconds 5
}
kubectl rollout status statefulset/mysql -n infra --timeout=300s
kubectl rollout status deployment/redis -n infra --timeout=180s
kubectl rollout status deployment/rabbitmq -n infra --timeout=180s

kubectl apply -f (Join-Path $PSScriptRoot "app-dev.yaml")
kubectl apply -f (Join-Path $PSScriptRoot "app-monitoring.yaml")

Write-Host "=== 7. 获取 Argo CD 初始管理员密码 ===" -ForegroundColor Cyan
$b64 = kubectl -n argocd get secret argocd-initial-admin-secret -o jsonpath="{.data.password}"
$adminPwd = [System.Text.Encoding]::UTF8.GetString([System.Convert]::FromBase64String($b64))

Write-Host ""
Write-Host "============================================================" -ForegroundColor Green
Write-Host " Argo CD GitOps 部署完成！" -ForegroundColor Green
Write-Host "------------------------------------------------------------" -ForegroundColor Green
Write-Host " Argo CD UI   : https://localhost:30443  (浏览器自签名证书点高级继续)"
Write-Host "   用户名     : admin"
Write-Host "   初始密码   : $adminPwd"
Write-Host " Feed 前端    : http://localhost:30080"
Write-Host " Feed API     : http://localhost:30090/healthz"
Write-Host " Grafana      : http://localhost:30300"
Write-Host " Prometheus   : http://localhost:30900"
Write-Host " RabbitMQ UI  : http://localhost:31672"
Write-Host "============================================================" -ForegroundColor Green
Write-Host "若复用旧集群导致 30443/30080 未映射，可临时执行：" -ForegroundColor Yellow
Write-Host "  kubectl port-forward svc/argocd-server -n argocd 8443:443"
Write-Host "  kubectl port-forward svc/feed-frontend -n feed-forum 8080:80"

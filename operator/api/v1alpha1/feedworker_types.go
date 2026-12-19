package v1alpha1

import (
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// FeedConfigSpec 直接映射 EXCHANGEAPP 后端的核心 Feed 推拉分层与背压参数。
// 修改任意字段后，Operator 会重新渲染 ConfigMap、计算新的 configHash 并写入
// StatefulSet PodTemplate 注解，驱动 K8s 自动平滑滚动更新 Worker。
type FeedConfigSpec struct {
	// A 类作者粉丝数上限（< 此值走同步写扩散）
	// +kubebuilder:default=5000
	TierAMaxFollowers int `json:"tierAMaxFollowers,omitempty"`

	// C 类大V作者粉丝数下限（>= 此值不推，只写作者 outbox）
	// +kubebuilder:default=500000
	TierCMinFollowers int `json:"tierCMinFollowers,omitempty"`

	// Redis inbox 内存预算（MB），用于反推可物化上限
	// +kubebuilder:default=256
	InboxMemoryBudgetMB int `json:"inboxMemoryBudgetMB,omitempty"`

	// 单用户 timeline 裁剪上限
	// +kubebuilder:default=500
	TimelineMaxItems int `json:"timelineMaxItems,omitempty"`

	// 单批 fanout pipeline 写入的粉丝数
	// +kubebuilder:default=1000
	FanoutBatchSize int `json:"fanoutBatchSize,omitempty"`

	// 单次 fanout 保护超时（毫秒），命中后断点让路避免单条消息饿死同分片
	// +kubebuilder:default=1000
	FanoutTimeoutMs int `json:"fanoutTimeoutMs,omitempty"`

	// RabbitMQ 消费者 Qos prefetch 上限（背压）
	// +kubebuilder:default=32
	ConsumerPrefetch int `json:"consumerPrefetch,omitempty"`

	// 是否只为 7 天内活跃粉丝物化 timeline（nil 时默认 true）
	// +optional
	MaterializeActiveOnly *bool `json:"materializeActiveOnly,omitempty"`

	// 失败重试最大次数
	// +kubebuilder:default=3
	FanoutMaxRetries int `json:"fanoutMaxRetries,omitempty"`

	// 分片重试队列扫描间隔（毫秒）
	// +kubebuilder:default=10000
	FanoutRetryScanMs int `json:"fanoutRetryScanMs,omitempty"`
}

// FeedWorkerSpec 定义 FeedWorker 期望状态（Declared Desired State）。
type FeedWorkerSpec struct {
	// 分片总数：直接决定 StatefulSet 副本数与 config.yml 中的 feed.shard_count，
	// 消除手工维护两处配置导致的分片漂移问题。
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=64
	// +kubebuilder:default=2
	ShardCount int32 `json:"shardCount"`

	// Worker 容器镜像（例如 exchangeapp:v2）
	// +kubebuilder:validation:MinLength=1
	Image string `json:"image"`

	// 镜像拉取策略（默认 IfNotPresent，适配 kind 本地导入镜像）
	// +optional
	ImagePullPolicy corev1.PullPolicy `json:"imagePullPolicy,omitempty"`

	// RabbitMQ 分片队列与路由键前缀（默认 feed.push.shard）
	// +optional
	QueuePrefix string `json:"queuePrefix,omitempty"`

	// 内部管理端口，暴露 /healthz、/readyz、/metrics（默认 9091）
	// +kubebuilder:validation:Minimum=1024
	// +kubebuilder:validation:Maximum=65535
	// +optional
	MetricsPort int32 `json:"metricsPort,omitempty"`

	// Redis 服务地址（默认走 CoreDNS：redis.infra.svc.cluster.local:6379）
	// +optional
	RedisAddr string `json:"redisAddr,omitempty"`

	// 存放 DATABASE_DSN / RABBITMQ_URL / REDIS_PASSWORD 的 Secret 名称（默认 feed-secrets）
	// +optional
	SecretName string `json:"secretName,omitempty"`

	// Feed 推拉分层核心业务参数
	// +optional
	FeedConfig FeedConfigSpec `json:"feedConfig,omitempty"`

	// Worker 容器资源 requests / limits（Operator 会自动按 memory limit 的 80% 推导 GOMEMLIMIT）
	// +optional
	Resources corev1.ResourceRequirements `json:"resources,omitempty"`
}

// FeedWorkerPhase 描述当前分片集群所处的生命周期阶段。
type FeedWorkerPhase string

const (
	PhasePending  FeedWorkerPhase = "Pending"
	PhaseUpdating FeedWorkerPhase = "Updating"
	PhaseRunning  FeedWorkerPhase = "Running"
	PhaseDegraded FeedWorkerPhase = "Degraded"
)

// FeedWorkerStatus 记录控制器观测到的实际运行状态（Status Subresource）。
type FeedWorkerStatus struct {
	// 已调谐处理的最新 Spec Generation
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`

	// 期望分片数
	DesiredShards int32 `json:"desiredShards,omitempty"`

	// 当前 Ready 的分片数
	ReadyShards int32 `json:"readyShards,omitempty"`

	// 当前已创建的分片数
	CurrentShards int32 `json:"currentShards,omitempty"`

	// 已更新到最新配置/镜像的分片数
	UpdatedShards int32 `json:"updatedShards,omitempty"`

	// 综合阶段：Pending | Updating | Running | Degraded
	Phase FeedWorkerPhase `json:"phase,omitempty"`

	// 当前生效 ConfigMap 内容的 SHA-256 摘要（前 16 位）
	ConfigHash string `json:"configHash,omitempty"`

	// 标准 K8s Conditions（ConfigSynced / Ready）
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:shortName=fw
// +kubebuilder:printcolumn:name="Shards",type=integer,JSONPath=`.spec.shardCount`
// +kubebuilder:printcolumn:name="Ready",type=integer,JSONPath=`.status.readyShards`
// +kubebuilder:printcolumn:name="Phase",type=string,JSONPath=`.status.phase`
// +kubebuilder:printcolumn:name="ConfigHash",type=string,JSONPath=`.status.configHash`
// +kubebuilder:printcolumn:name="Image",type=string,JSONPath=`.spec.image`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`

// FeedWorker 是管理 Feed 推拉分层分片消费集群的声明式自定义资源。
type FeedWorker struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   FeedWorkerSpec   `json:"spec,omitempty"`
	Status FeedWorkerStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true

// FeedWorkerList 包含一组 FeedWorker 对象。
type FeedWorkerList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []FeedWorker `json:"items"`
}

func init() {
	SchemeBuilder.Register(&FeedWorker{}, &FeedWorkerList{})
}

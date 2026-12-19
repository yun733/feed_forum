package controller

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strconv"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/log"

	feedv1alpha1 "exchangeapp/operator/api/v1alpha1"
)

const (
	ConfigHashAnnotation = "feed.exchangeapp.io/config-hash"

	ConditionConfigSynced = "ConfigSynced"
	ConditionReady        = "Ready"
)

// FeedWorkerReconciler 负责将集群中的实际子资源（ConfigMap / Headless Service /
// Metrics Service / StatefulSet）持续调谐收敛到 FeedWorker CR 声明的期望状态。
type FeedWorkerReconciler struct {
	client.Client
	Scheme   *runtime.Scheme
	Recorder record.EventRecorder
}

// +kubebuilder:rbac:groups=feed.exchangeapp.io,resources=feedworkers,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=feed.exchangeapp.io,resources=feedworkers/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=apps,resources=statefulsets,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups="",resources=configmaps;services;events,verbs=get;list;watch;create;update;patch;delete

// Reconcile 是电平触发（Level-Triggered）的幂等调谐循环：
// 只依据 req.NamespacedName 拉取最新期望状态，全量对账并收敛所有子资源。
func (r *FeedWorkerReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	logger := log.FromContext(ctx)

	// 1. 从 Informer 本地缓存读取最新 FeedWorker CR
	var fw feedv1alpha1.FeedWorker
	if err := r.Get(ctx, req.NamespacedName, &fw); err != nil {
		if apierrors.IsNotFound(err) {
			// CR 已被删除，所有带 OwnerReference 的子资源将由 K8s GC 自动级联清理
			return ctrl.Result{}, nil
		}
		return ctrl.Result{}, err
	}

	// 2. 调谐专属 ConfigMap（渲染后端 config.yml 并计算内容 SHA-256 configHash）
	configYAML := RenderWorkerConfigYAML(&fw)
	configHash := ComputeConfigHash(configYAML)
	if err := r.reconcileConfigMap(ctx, &fw, configYAML); err != nil {
		return ctrl.Result{}, fmt.Errorf("reconcile configmap: %w", err)
	}

	// 3. 调谐 Headless Service（给 StatefulSet 提供稳定网络标识）和 Metrics Service（暴露探针/指标）
	if err := r.reconcileHeadlessService(ctx, &fw); err != nil {
		return ctrl.Result{}, fmt.Errorf("reconcile headless service: %w", err)
	}
	if err := r.reconcileMetricsService(ctx, &fw); err != nil {
		return ctrl.Result{}, fmt.Errorf("reconcile metrics service: %w", err)
	}

	// 4. 调谐 StatefulSet（replicas = shardCount，注入 POD_NAME、GOMEMLIMIT 与 configHash）
	sts, err := r.reconcileStatefulSet(ctx, &fw, configHash)
	if err != nil {
		return ctrl.Result{}, fmt.Errorf("reconcile statefulset: %w", err)
	}

	// 5. 对比并回写 Status 子资源（仅当状态真正变化时调用 Update，避免无限 Reconcile 循环）
	if err := r.reconcileStatus(ctx, &fw, sts, configHash); err != nil {
		return ctrl.Result{}, fmt.Errorf("reconcile status: %w", err)
	}

	logger.Info("Reconciled FeedWorker",
		"shards", effectiveShardCount(&fw),
		"readyShards", sts.Status.ReadyReplicas,
		"configHash", configHash,
	)
	return ctrl.Result{}, nil
}

func (r *FeedWorkerReconciler) reconcileConfigMap(ctx context.Context, fw *feedv1alpha1.FeedWorker, configYAML string) error {
	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:      configMapName(fw.Name),
			Namespace: fw.Namespace,
		},
	}

	op, err := controllerutil.CreateOrUpdate(ctx, r.Client, cm, func() error {
		cm.Labels = commonLabels(fw.Name)
		cm.Data = map[string]string{
			"config.yml": configYAML,
		}
		return controllerutil.SetControllerReference(fw, cm, r.Scheme)
	})
	if err != nil {
		return err
	}
	if op != controllerutil.OperationResultNone {
		r.emitEvent(fw, corev1.EventTypeNormal, "ConfigSynced",
			fmt.Sprintf("ConfigMap %s %s (hash=%s)", cm.Name, op, ComputeConfigHash(configYAML)))
	}
	return nil
}

func (r *FeedWorkerReconciler) reconcileHeadlessService(ctx context.Context, fw *feedv1alpha1.FeedWorker) error {
	svc := &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{
			Name:      headlessServiceName(fw.Name),
			Namespace: fw.Namespace,
		},
	}
	port := effectiveMetricsPort(fw)

	_, err := controllerutil.CreateOrUpdate(ctx, r.Client, svc, func() error {
		svc.Labels = commonLabels(fw.Name)
		svc.Spec.ClusterIP = corev1.ClusterIPNone
		svc.Spec.Selector = selectorLabels(fw.Name)
		svc.Spec.Ports = []corev1.ServicePort{
			{
				Name:       "admin",
				Port:       port,
				TargetPort: intstr.FromString("admin"),
				Protocol:   corev1.ProtocolTCP,
			},
		}
		return controllerutil.SetControllerReference(fw, svc, r.Scheme)
	})
	return err
}

func (r *FeedWorkerReconciler) reconcileMetricsService(ctx context.Context, fw *feedv1alpha1.FeedWorker) error {
	svc := &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{
			Name:      metricsServiceName(fw.Name),
			Namespace: fw.Namespace,
		},
	}
	port := effectiveMetricsPort(fw)

	_, err := controllerutil.CreateOrUpdate(ctx, r.Client, svc, func() error {
		svc.Labels = commonLabels(fw.Name)
		if svc.Annotations == nil {
			svc.Annotations = map[string]string{}
		}
		// 为 Phase 3 Prometheus 自动发现预埋标准抓取注解
		svc.Annotations["prometheus.io/scrape"] = "true"
		svc.Annotations["prometheus.io/port"] = strconv.Itoa(int(port))
		svc.Annotations["prometheus.io/path"] = "/metrics"

		svc.Spec.Type = corev1.ServiceTypeClusterIP
		svc.Spec.Selector = selectorLabels(fw.Name)
		svc.Spec.Ports = []corev1.ServicePort{
			{
				Name:       "metrics",
				Port:       port,
				TargetPort: intstr.FromString("admin"),
				Protocol:   corev1.ProtocolTCP,
			},
		}
		return controllerutil.SetControllerReference(fw, svc, r.Scheme)
	})
	return err
}

func (r *FeedWorkerReconciler) reconcileStatefulSet(
	ctx context.Context,
	fw *feedv1alpha1.FeedWorker,
	configHash string,
) (*appsv1.StatefulSet, error) {
	sts := &appsv1.StatefulSet{
		ObjectMeta: metav1.ObjectMeta{
			Name:      fw.Name,
			Namespace: fw.Namespace,
		},
	}

	replicas := effectiveShardCount(fw)
	port := effectiveMetricsPort(fw)
	pullPolicy := fw.Spec.ImagePullPolicy
	if pullPolicy == "" {
		pullPolicy = corev1.PullIfNotPresent
	}
	secretName := fw.Spec.SecretName
	if secretName == "" {
		secretName = "feed-secrets"
	}
	resources := effectiveResources(fw.Spec.Resources)
	goMemLimit := DeriveGoMemLimit(resources)
	terminationGrace := int64(30)

	op, err := controllerutil.CreateOrUpdate(ctx, r.Client, sts, func() error {
		sts.Labels = commonLabels(fw.Name)
		sts.Spec.ServiceName = headlessServiceName(fw.Name)
		sts.Spec.Replicas = &replicas
		sts.Spec.PodManagementPolicy = appsv1.ParallelPodManagement
		sts.Spec.UpdateStrategy = appsv1.StatefulSetUpdateStrategy{
			Type: appsv1.RollingUpdateStatefulSetStrategyType,
		}
		sts.Spec.Selector = &metav1.LabelSelector{
			MatchLabels: selectorLabels(fw.Name),
		}

		podAnnotations := map[string]string{
			// 关键机制：ConfigMap 内容变化 -> configHash 变化 -> PodTemplate 变化 -> 自动触发平滑滚动更新
			ConfigHashAnnotation:   configHash,
			"prometheus.io/scrape": "true",
			"prometheus.io/port":   strconv.Itoa(int(port)),
			"prometheus.io/path":   "/metrics",
		}

		sts.Spec.Template = corev1.PodTemplateSpec{
			ObjectMeta: metav1.ObjectMeta{
				Labels:      commonLabels(fw.Name),
				Annotations: podAnnotations,
			},
			Spec: corev1.PodSpec{
				TerminationGracePeriodSeconds: &terminationGrace,
				Containers: []corev1.Container{
					{
						Name:            "feed-worker",
						Image:           fw.Spec.Image,
						ImagePullPolicy: pullPolicy,
						Args: []string{
							"--role=feed-worker",
							"--config=/etc/exchangeapp/config.yml",
						},
						Env: []corev1.EnvVar{
							{
								// Downward API：把稳定 Pod 名称（<name>-0, <name>-1...）注入进程，
								// Worker 自动解析末尾序号独占消费对应分片队列，保证同作者严格保序。
								Name: "POD_NAME",
								ValueFrom: &corev1.EnvVarSource{
									FieldRef: &corev1.ObjectFieldSelector{
										FieldPath: "metadata.name",
									},
								},
							},
							{
								Name:  "GOMEMLIMIT",
								Value: goMemLimit,
							},
						},
						EnvFrom: []corev1.EnvFromSource{
							{
								SecretRef: &corev1.SecretEnvSource{
									LocalObjectReference: corev1.LocalObjectReference{
										Name: secretName,
									},
								},
							},
						},
						Ports: []corev1.ContainerPort{
							{
								Name:          "admin",
								ContainerPort: port,
								Protocol:      corev1.ProtocolTCP,
							},
						},
						Resources: resources,
						StartupProbe: &corev1.Probe{
							ProbeHandler: corev1.ProbeHandler{
								HTTPGet: &corev1.HTTPGetAction{
									Path: "/healthz",
									Port: intstr.FromString("admin"),
								},
							},
							PeriodSeconds:    2,
							FailureThreshold: 15,
						},
						LivenessProbe: &corev1.Probe{
							ProbeHandler: corev1.ProbeHandler{
								HTTPGet: &corev1.HTTPGetAction{
									Path: "/healthz",
									Port: intstr.FromString("admin"),
								},
							},
							PeriodSeconds: 10,
						},
						ReadinessProbe: &corev1.Probe{
							ProbeHandler: corev1.ProbeHandler{
								HTTPGet: &corev1.HTTPGetAction{
									Path: "/readyz",
									Port: intstr.FromString("admin"),
								},
							},
							PeriodSeconds: 5,
						},
						VolumeMounts: []corev1.VolumeMount{
							{
								Name:      "config",
								MountPath: "/etc/exchangeapp/config.yml",
								SubPath:   "config.yml",
								ReadOnly:  true,
							},
						},
					},
				},
				Volumes: []corev1.Volume{
					{
						Name: "config",
						VolumeSource: corev1.VolumeSource{
							ConfigMap: &corev1.ConfigMapVolumeSource{
								LocalObjectReference: corev1.LocalObjectReference{
									Name: configMapName(fw.Name),
								},
							},
						},
					},
				},
			},
		}
		return controllerutil.SetControllerReference(fw, sts, r.Scheme)
	})
	if err != nil {
		return nil, err
	}
	if op != controllerutil.OperationResultNone {
		r.emitEvent(fw, corev1.EventTypeNormal, "StatefulSetReconciled",
			fmt.Sprintf("StatefulSet %s %s (shards=%d, image=%s, configHash=%s)",
				sts.Name, op, replicas, fw.Spec.Image, configHash))
	}
	return sts, nil
}

func (r *FeedWorkerReconciler) reconcileStatus(
	ctx context.Context,
	fw *feedv1alpha1.FeedWorker,
	sts *appsv1.StatefulSet,
	configHash string,
) error {
	oldStatus := fw.Status.DeepCopy()

	desired := effectiveShardCount(fw)
	ready := sts.Status.ReadyReplicas
	current := sts.Status.CurrentReplicas
	updated := sts.Status.UpdatedReplicas

	var phase feedv1alpha1.FeedWorkerPhase
	readyCondStatus := metav1.ConditionFalse
	readyReason := "ShardsNotReady"
	readyMsg := fmt.Sprintf("%d/%d feed worker shards are ready", ready, desired)

	switch {
	case ready == desired && updated == desired && desired > 0:
		phase = feedv1alpha1.PhaseRunning
		readyCondStatus = metav1.ConditionTrue
		readyReason = "AllShardsReady"
		readyMsg = fmt.Sprintf("All %d/%d feed worker shards are ready", ready, desired)
	case updated < desired && (current > 0 || ready > 0):
		phase = feedv1alpha1.PhaseUpdating
		readyReason = "RollingUpdateInProgress"
		readyMsg = fmt.Sprintf("Rolling update in progress (%d/%d updated, %d/%d ready)", updated, desired, ready, desired)
	case ready == 0:
		phase = feedv1alpha1.PhasePending
	default:
		phase = feedv1alpha1.PhaseDegraded
	}

	fw.Status.ObservedGeneration = fw.Generation
	fw.Status.DesiredShards = desired
	fw.Status.ReadyShards = ready
	fw.Status.CurrentShards = current
	fw.Status.UpdatedShards = updated
	fw.Status.Phase = phase
	fw.Status.ConfigHash = configHash

	meta.SetStatusCondition(&fw.Status.Conditions, metav1.Condition{
		Type:               ConditionConfigSynced,
		Status:             metav1.ConditionTrue,
		ObservedGeneration: fw.Generation,
		Reason:             "Reconciled",
		Message:            fmt.Sprintf("ConfigMap synced with hash %s", configHash),
	})
	meta.SetStatusCondition(&fw.Status.Conditions, metav1.Condition{
		Type:               ConditionReady,
		Status:             readyCondStatus,
		ObservedGeneration: fw.Generation,
		Reason:             readyReason,
		Message:            readyMsg,
	})

	// 只有 Status 确实发生语义变化时才写回 APIServer，杜绝无意义更新触发 Reconcile 风暴
	if equality.Semantic.DeepEqual(oldStatus, &fw.Status) {
		return nil
	}
	return r.Status().Update(ctx, fw)
}

// SetupWithManager 注册控制器与 Watch 关系：
//   - For(&FeedWorker{})：主资源变更触发调谐
//   - Owns(&StatefulSet{} / &ConfigMap{} / &Service{})：任一子资源被误删或手工篡改，
//     Informer 立刻触发 Reconcile 实现秒级自愈。
func (r *FeedWorkerReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&feedv1alpha1.FeedWorker{}).
		Owns(&appsv1.StatefulSet{}).
		Owns(&corev1.ConfigMap{}).
		Owns(&corev1.Service{}).
		Complete(r)
}

func (r *FeedWorkerReconciler) emitEvent(fw *feedv1alpha1.FeedWorker, eventType, reason, msg string) {
	if r.Recorder != nil {
		r.Recorder.Event(fw, eventType, reason, msg)
	}
}

// RenderWorkerConfigYAML 将 FeedWorker CR 字段渲染为与 EXCHANGEAPP/config/config.go 100% 对齐的 config.yml。
func RenderWorkerConfigYAML(fw *feedv1alpha1.FeedWorker) string {
	fc := fw.Spec.FeedConfig

	tierA := defaultInt(fc.TierAMaxFollowers, 5000)
	tierC := defaultInt(fc.TierCMinFollowers, 500000)
	memBudget := defaultInt(fc.InboxMemoryBudgetMB, 256)
	timelineMax := defaultInt(fc.TimelineMaxItems, 500)
	batchSize := defaultInt(fc.FanoutBatchSize, 1000)
	timeoutMs := defaultInt(fc.FanoutTimeoutMs, 1000)
	prefetch := defaultInt(fc.ConsumerPrefetch, 32)
	maxRetries := defaultInt(fc.FanoutMaxRetries, 3)
	retryScanMs := defaultInt(fc.FanoutRetryScanMs, 10000)

	materializeActive := true
	if fc.MaterializeActiveOnly != nil {
		materializeActive = *fc.MaterializeActiveOnly
	}

	redisAddr := fw.Spec.RedisAddr
	if redisAddr == "" {
		redisAddr = "redis.infra.svc.cluster.local:6379"
	}
	queuePrefix := fw.Spec.QueuePrefix
	if queuePrefix == "" {
		queuePrefix = "feed.push.shard"
	}

	return fmt.Sprintf(`app:
  name: ZhihuForum
  port: "9090"
  admin_port: "%d"
  shutdown_drain_sec: 2

database:
  MaxIdleConns: 10
  MaxOpenConns: 50

redis:
  addr: "%s"
  db: 0

feed:
  tier_a_max_followers: %d
  tier_c_min_followers: %d
  inbox_memory_budget_mb: %d
  timeline_bytes_per_user: 44558
  dau_estimate: 5000
  timeline_max_items: %d
  timeline_ttl_days: 30
  cold_timeline_ttl_days: 30
  fanout_batch_size: %d
  fanout_timeout_ms: %d
  cursor_page_size: 20
  outbox_ttl_days: 30
  outbox_max_items: 500
  outbox_fetch_limit: 50
  max_tier_c_authors_per_user: 100
  tier_c_set_cache_ttl_seconds: 60
  materialize_active_only: %t
  consumer_prefetch: %d
  fanout_max_retries: %d
  fanout_retry_scan_ms: %d
  shard_count: %d
  shard_id: -1
  queue_prefix: "%s"
`,
		effectiveMetricsPort(fw),
		redisAddr,
		tierA,
		tierC,
		memBudget,
		timelineMax,
		batchSize,
		timeoutMs,
		materializeActive,
		prefetch,
		maxRetries,
		retryScanMs,
		effectiveShardCount(fw),
		queuePrefix,
	)
}

// ComputeConfigHash 计算配置内容的 SHA-256 前 16 位（64 bit），用于触发配置变更滚动更新。
func ComputeConfigHash(configYAML string) string {
	sum := sha256.Sum256([]byte(configYAML))
	return hex.EncodeToString(sum[:8])
}

// DeriveGoMemLimit 根据容器 Memory Limit 自动推导 80% 作为 Go 运行时 GOMEMLIMIT，避免触发 cgroup OOMKill。
func DeriveGoMemLimit(res corev1.ResourceRequirements) string {
	memLimit, ok := res.Limits[corev1.ResourceMemory]
	if !ok || memLimit.Value() <= 0 {
		return "400MiB"
	}
	targetMiB := (memLimit.Value() * 80 / 100) / (1024 * 1024)
	if targetMiB < 64 {
		targetMiB = 64
	}
	return fmt.Sprintf("%dMiB", targetMiB)
}

func effectiveShardCount(fw *feedv1alpha1.FeedWorker) int32 {
	if fw.Spec.ShardCount <= 0 {
		return 1
	}
	return fw.Spec.ShardCount
}

func effectiveMetricsPort(fw *feedv1alpha1.FeedWorker) int32 {
	if fw.Spec.MetricsPort <= 0 {
		return 9091
	}
	return fw.Spec.MetricsPort
}

func effectiveResources(in corev1.ResourceRequirements) corev1.ResourceRequirements {
	out := in.DeepCopy()
	if out.Requests == nil {
		out.Requests = corev1.ResourceList{}
	}
	if out.Limits == nil {
		out.Limits = corev1.ResourceList{}
	}
	if _, ok := out.Requests[corev1.ResourceCPU]; !ok {
		out.Requests[corev1.ResourceCPU] = resource.MustParse("150m")
	}
	if _, ok := out.Requests[corev1.ResourceMemory]; !ok {
		out.Requests[corev1.ResourceMemory] = resource.MustParse("256Mi")
	}
	if _, ok := out.Limits[corev1.ResourceCPU]; !ok {
		out.Limits[corev1.ResourceCPU] = resource.MustParse("1000m")
	}
	if _, ok := out.Limits[corev1.ResourceMemory]; !ok {
		out.Limits[corev1.ResourceMemory] = resource.MustParse("512Mi")
	}
	return *out
}

func defaultInt(val, fallback int) int {
	if val <= 0 {
		return fallback
	}
	return val
}

func configMapName(fwName string) string       { return fwName + "-config" }
func headlessServiceName(fwName string) string { return fwName + "-headless" }
func metricsServiceName(fwName string) string  { return fwName + "-metrics" }

func selectorLabels(fwName string) map[string]string {
	return map[string]string{
		"app.kubernetes.io/name":     "feed-worker",
		"app.kubernetes.io/instance": fwName,
	}
}

func commonLabels(fwName string) map[string]string {
	return map[string]string{
		"app":                          "feed-worker",
		"app.kubernetes.io/name":       "feed-worker",
		"app.kubernetes.io/instance":   fwName,
		"app.kubernetes.io/managed-by": "feedworker-operator",
	}
}

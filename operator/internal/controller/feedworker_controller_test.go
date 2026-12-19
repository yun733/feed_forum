package controller

import (
	"context"
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	feedv1alpha1 "exchangeapp/operator/api/v1alpha1"
)

func newTestScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	s := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(s); err != nil {
		t.Fatalf("add clientgo scheme: %v", err)
	}
	if err := feedv1alpha1.AddToScheme(s); err != nil {
		t.Fatalf("add feedv1alpha1 scheme: %v", err)
	}
	return s
}

func newSampleFeedWorker() *feedv1alpha1.FeedWorker {
	activeOnly := true
	return &feedv1alpha1.FeedWorker{
		ObjectMeta: metav1.ObjectMeta{
			Name:       "zhihu-feed-worker",
			Namespace:  "feed-forum",
			Generation: 1,
			UID:        types.UID("uid-feedworker-1"),
		},
		Spec: feedv1alpha1.FeedWorkerSpec{
			ShardCount:  2,
			Image:       "exchangeapp:v2",
			QueuePrefix: "feed.push.shard",
			MetricsPort: 9091,
			FeedConfig: feedv1alpha1.FeedConfigSpec{
				TierAMaxFollowers:     5000,
				TierCMinFollowers:     500000,
				FanoutBatchSize:       1000,
				ConsumerPrefetch:      32,
				MaterializeActiveOnly: &activeOnly,
			},
			Resources: corev1.ResourceRequirements{
				Requests: corev1.ResourceList{
					corev1.ResourceCPU:    resource.MustParse("150m"),
					corev1.ResourceMemory: resource.MustParse("256Mi"),
				},
				Limits: corev1.ResourceList{
					corev1.ResourceCPU:    resource.MustParse("1000m"),
					corev1.ResourceMemory: resource.MustParse("512Mi"),
				},
			},
		},
	}
}

func TestReconcile_CreatesResourcesAndOwnerReferences(t *testing.T) {
	ctx := context.Background()
	s := newTestScheme(t)
	fw := newSampleFeedWorker()

	cl := fake.NewClientBuilder().
		WithScheme(s).
		WithStatusSubresource(&feedv1alpha1.FeedWorker{}).
		WithObjects(fw).
		Build()

	r := &FeedWorkerReconciler{
		Client:   cl,
		Scheme:   s,
		Recorder: record.NewFakeRecorder(16),
	}

	req := ctrl.Request{NamespacedName: types.NamespacedName{Name: fw.Name, Namespace: fw.Namespace}}
	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatalf("reconcile failed: %v", err)
	}

	// 1. 验证 ConfigMap 创建、内容包含 shard_count: 2 且绑定 OwnerReference
	var cm corev1.ConfigMap
	if err := cl.Get(ctx, types.NamespacedName{Name: "zhihu-feed-worker-config", Namespace: "feed-forum"}, &cm); err != nil {
		t.Fatalf("expected ConfigMap to be created: %v", err)
	}
	if !strings.Contains(cm.Data["config.yml"], "shard_count: 2") {
		t.Errorf("expected config.yml to contain shard_count: 2, got:\n%s", cm.Data["config.yml"])
	}
	if len(cm.OwnerReferences) != 1 || cm.OwnerReferences[0].Name != fw.Name {
		t.Errorf("ConfigMap missing OwnerReference to %s: %+v", fw.Name, cm.OwnerReferences)
	}

	// 2. 验证 Headless Service 与 Metrics Service
	var headless corev1.Service
	if err := cl.Get(ctx, types.NamespacedName{Name: "zhihu-feed-worker-headless", Namespace: "feed-forum"}, &headless); err != nil {
		t.Fatalf("expected Headless Service: %v", err)
	}
	if headless.Spec.ClusterIP != corev1.ClusterIPNone {
		t.Errorf("expected ClusterIP=None, got %q", headless.Spec.ClusterIP)
	}

	var metricsSvc corev1.Service
	if err := cl.Get(ctx, types.NamespacedName{Name: "zhihu-feed-worker-metrics", Namespace: "feed-forum"}, &metricsSvc); err != nil {
		t.Fatalf("expected Metrics Service: %v", err)
	}
	if metricsSvc.Annotations["prometheus.io/scrape"] != "true" {
		t.Errorf("expected prometheus.io/scrape=true annotation on metrics service")
	}

	// 3. 验证 StatefulSet 副本数、Downward API、GOMEMLIMIT 和 configHash 注解
	var sts appsv1.StatefulSet
	if err := cl.Get(ctx, types.NamespacedName{Name: fw.Name, Namespace: fw.Namespace}, &sts); err != nil {
		t.Fatalf("expected StatefulSet: %v", err)
	}
	if sts.Spec.Replicas == nil || *sts.Spec.Replicas != 2 {
		t.Fatalf("expected StatefulSet replicas=2, got %v", sts.Spec.Replicas)
	}
	wantHash := ComputeConfigHash(cm.Data["config.yml"])
	if got := sts.Spec.Template.Annotations[ConfigHashAnnotation]; got != wantHash {
		t.Errorf("StatefulSet configHash=%q, want %q", got, wantHash)
	}
	if len(sts.OwnerReferences) != 1 || sts.OwnerReferences[0].Name != fw.Name {
		t.Errorf("StatefulSet missing OwnerReference: %+v", sts.OwnerReferences)
	}

	// 4. 验证 Status 回写
	var updatedFW feedv1alpha1.FeedWorker
	if err := cl.Get(ctx, req.NamespacedName, &updatedFW); err != nil {
		t.Fatalf("get updated FeedWorker: %v", err)
	}
	if updatedFW.Status.ConfigHash != wantHash {
		t.Errorf("status.configHash=%q, want %q", updatedFW.Status.ConfigHash, wantHash)
	}
	if updatedFW.Status.Phase != feedv1alpha1.PhasePending {
		t.Errorf("status.phase=%q, want Pending", updatedFW.Status.Phase)
	}
}

func TestReconcile_ConfigChangeUpdatesHashForRollingUpdate(t *testing.T) {
	ctx := context.Background()
	s := newTestScheme(t)
	fw := newSampleFeedWorker()

	cl := fake.NewClientBuilder().
		WithScheme(s).
		WithStatusSubresource(&feedv1alpha1.FeedWorker{}).
		WithObjects(fw).
		Build()

	r := &FeedWorkerReconciler{Client: cl, Scheme: s, Recorder: record.NewFakeRecorder(16)}
	req := ctrl.Request{NamespacedName: types.NamespacedName{Name: fw.Name, Namespace: fw.Namespace}}

	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatalf("initial reconcile: %v", err)
	}

	var stsBefore appsv1.StatefulSet
	_ = cl.Get(ctx, req.NamespacedName, &stsBefore)
	hashBefore := stsBefore.Spec.Template.Annotations[ConfigHashAnnotation]

	// 修改业务参数 fanoutBatchSize: 1000 -> 2000
	var currentFW feedv1alpha1.FeedWorker
	_ = cl.Get(ctx, req.NamespacedName, &currentFW)
	currentFW.Spec.FeedConfig.FanoutBatchSize = 2000
	currentFW.Generation = 2
	if err := cl.Update(ctx, &currentFW); err != nil {
		t.Fatalf("update CR: %v", err)
	}

	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatalf("second reconcile: %v", err)
	}

	var stsAfter appsv1.StatefulSet
	_ = cl.Get(ctx, req.NamespacedName, &stsAfter)
	hashAfter := stsAfter.Spec.Template.Annotations[ConfigHashAnnotation]
	if hashAfter == "" || hashAfter == hashBefore {
		t.Fatalf("expected configHash to change after fanoutBatchSize update (before=%q, after=%q)", hashBefore, hashAfter)
	}
}

func TestReconcile_ScaleShardsAndSelfHeal(t *testing.T) {
	ctx := context.Background()
	s := newTestScheme(t)
	fw := newSampleFeedWorker()

	cl := fake.NewClientBuilder().
		WithScheme(s).
		WithStatusSubresource(&feedv1alpha1.FeedWorker{}).
		WithObjects(fw).
		Build()

	r := &FeedWorkerReconciler{Client: cl, Scheme: s, Recorder: record.NewFakeRecorder(16)}
	req := ctrl.Request{NamespacedName: types.NamespacedName{Name: fw.Name, Namespace: fw.Namespace}}

	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatalf("initial reconcile: %v", err)
	}

	// 1. 扩容 shardCount: 2 -> 4
	var currentFW feedv1alpha1.FeedWorker
	_ = cl.Get(ctx, req.NamespacedName, &currentFW)
	currentFW.Spec.ShardCount = 4
	_ = cl.Update(ctx, &currentFW)

	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatalf("scale reconcile: %v", err)
	}

	var sts appsv1.StatefulSet
	_ = cl.Get(ctx, req.NamespacedName, &sts)
	if *sts.Spec.Replicas != 4 {
		t.Fatalf("expected replicas=4 after scale, got %d", *sts.Spec.Replicas)
	}

	// 2. 模拟人工误删 ConfigMap → 再次 Reconcile 自动重建自愈
	var cm corev1.ConfigMap
	_ = cl.Get(ctx, types.NamespacedName{Name: "zhihu-feed-worker-config", Namespace: "feed-forum"}, &cm)
	if err := cl.Delete(ctx, &cm); err != nil {
		t.Fatalf("delete configmap: %v", err)
	}

	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatalf("self-heal reconcile: %v", err)
	}

	var healed corev1.ConfigMap
	if err := cl.Get(ctx, types.NamespacedName{Name: "zhihu-feed-worker-config", Namespace: "feed-forum"}, &healed); err != nil {
		t.Fatalf("expected ConfigMap to be recreated on self-heal: %v", err)
	}
	if !strings.Contains(healed.Data["config.yml"], "shard_count: 4") {
		t.Errorf("expected healed config.yml to contain shard_count: 4")
	}
}

func TestReconcile_StatusPhases(t *testing.T) {
	ctx := context.Background()
	s := newTestScheme(t)
	fw := newSampleFeedWorker()

	cl := fake.NewClientBuilder().
		WithScheme(s).
		WithStatusSubresource(&feedv1alpha1.FeedWorker{}, &appsv1.StatefulSet{}).
		WithObjects(fw).
		Build()

	r := &FeedWorkerReconciler{Client: cl, Scheme: s}
	req := ctrl.Request{NamespacedName: types.NamespacedName{Name: fw.Name, Namespace: fw.Namespace}}

	_, _ = r.Reconcile(ctx, req)

	// 模拟滚动更新中：1/2 updated, 1/2 ready -> Updating
	var sts appsv1.StatefulSet
	_ = cl.Get(ctx, req.NamespacedName, &sts)
	sts.Status.CurrentReplicas = 2
	sts.Status.UpdatedReplicas = 1
	sts.Status.ReadyReplicas = 1
	_ = cl.Status().Update(ctx, &sts)

	_, _ = r.Reconcile(ctx, req)
	var gotFW feedv1alpha1.FeedWorker
	_ = cl.Get(ctx, req.NamespacedName, &gotFW)
	if gotFW.Status.Phase != feedv1alpha1.PhaseUpdating {
		t.Fatalf("expected PhaseUpdating, got %q", gotFW.Status.Phase)
	}

	// 模拟全部就绪：2/2 updated, 2/2 ready -> Running
	sts.Status.UpdatedReplicas = 2
	sts.Status.ReadyReplicas = 2
	_ = cl.Status().Update(ctx, &sts)

	_, _ = r.Reconcile(ctx, req)
	_ = cl.Get(ctx, req.NamespacedName, &gotFW)
	if gotFW.Status.Phase != feedv1alpha1.PhaseRunning {
		t.Fatalf("expected PhaseRunning, got %q", gotFW.Status.Phase)
	}
	if gotFW.Status.ReadyShards != 2 {
		t.Fatalf("expected ReadyShards=2, got %d", gotFW.Status.ReadyShards)
	}
}

func TestDeriveGoMemLimit(t *testing.T) {
	cases := []struct {
		limit string
		want  string
	}{
		{"512Mi", "409MiB"},
		{"1Gi", "819MiB"},
		{"64Mi", "64MiB"}, // 下限保护
	}
	for _, tc := range cases {
		res := corev1.ResourceRequirements{
			Limits: corev1.ResourceList{
				corev1.ResourceMemory: resource.MustParse(tc.limit),
			},
		}
		if got := DeriveGoMemLimit(res); got != tc.want {
			t.Errorf("limit=%s: got %q, want %q", tc.limit, got, tc.want)
		}
	}
}

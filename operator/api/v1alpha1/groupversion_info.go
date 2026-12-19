// Package v1alpha1 contains API Schema definitions for the feed v1alpha1 API group.
// +kubebuilder:object:generate=true
// +groupName=feed.exchangeapp.io
package v1alpha1

import (
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/scheme"
)

var (
	// GroupVersion 是注册 FeedWorker 自定义资源的 API 组与版本。
	GroupVersion = schema.GroupVersion{Group: "feed.exchangeapp.io", Version: "v1alpha1"}

	// SchemeBuilder 用于把本包内的 CRD Go 类型注册到 controller-runtime 的 runtime.Scheme 中。
	SchemeBuilder = &scheme.Builder{GroupVersion: GroupVersion}

	// AddToScheme 将 feed.exchangeapp.io/v1alpha1 下的所有类型加入目标 Scheme。
	AddToScheme = SchemeBuilder.AddToScheme
)

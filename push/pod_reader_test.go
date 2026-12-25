package push

import (
	"context"
	"testing"

	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	k8sfake "k8s.io/client-go/kubernetes/fake"

	"github.com/triageagent-dev/agent/internal/annotationkeys"
	"github.com/triageagent-dev/agent/internal/remotens"
)

// latePusher is a cluster-mode pusher whose manager cache covers only the
// agent's own namespace, as on a first install: nothing was annotated yet.
func latePusher(t *testing.T, pods ...*corev1.Pod) (*Pusher, *k8sfake.Clientset) {
	t.Helper()
	p, _ := exclusionPusher(t)
	p.opts.Tenant, p.opts.Namespaces = "", nil
	p.opts.CacheNamespaces = []string{"agent"}
	p.dynamicScope = newDynamicScopeSet()
	p.vapps.dynamicScope, p.vapps.cacheNamespaces, p.vapps.clusterMode = p.dynamicScope, p.opts.CacheNamespaces, true
	cs := k8sfake.NewClientset()
	for _, pod := range pods {
		if err := cs.Tracker().Add(pod); err != nil {
			t.Fatal(err)
		}
	}
	p.dynInformers = newDynamicInformerManager(cs, nil, 0, logr.Discard(), dynamicWorkloadHandlers{})
	return p, cs
}

func latePod(ns, name string, annotations map[string]string) *corev1.Pod {
	yes := true
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name, Labels: map[string]string{"app": "checkout"}, Annotations: annotations,
			OwnerReferences: []metav1.OwnerReference{{APIVersion: "apps/v1", Kind: "StatefulSet", Name: "checkout", UID: "u1", Controller: &yes}}},
		Spec: corev1.PodSpec{NodeName: "node-1"},
	}
}

func tenantOf(ns string) map[string]string { return map[string]string{annotationkeys.Tenant: ns} }

func podReaders(p *Pusher) int {
	p.dynInformers.mu.Lock()
	defer p.dynInformers.mu.Unlock()
	return len(p.dynInformers.pods)
}

// A namespace annotated after the start has its pods read, with what the USE
// collector names a service from; one that left the scope has not.
func TestReader_NamespaceAnnotatedAfterStart(t *testing.T) {
	p, _ := latePusher(t, latePod("shop", "checkout-0", nil))
	ctx, key := context.Background(), types.NamespacedName{Namespace: "shop", Name: "checkout-0"}
	var pod corev1.Pod
	if err := p.Reader().Get(ctx, key, &pod); err == nil || podReaders(p) != 0 {
		t.Fatalf("a namespace nobody annotated was read: %v, %d informers", err, podReaders(p))
	}
	setNamespace(p, "shop", tenantOf("t1"))
	if err := p.Reader().Get(ctx, key, &pod); err != nil {
		t.Fatalf("pod of a namespace annotated after the start: %v", err)
	}
	if o := metav1.GetControllerOf(&pod); o == nil || o.Name != "checkout" || pod.Labels["app"] != "checkout" {
		t.Fatalf("owner or labels lost: %+v", pod.ObjectMeta)
	}
	if pod.Spec.NodeName != "" {
		t.Error("the informer keeps the pod's spec in memory")
	}
	if err := p.Reader().Get(ctx, types.NamespacedName{Namespace: "shop", Name: "gone"}, &pod); err == nil {
		t.Error("a pod that is not there was found")
	}
	setNamespace(p, "shop", nil)
	if err := p.Reader().Get(ctx, key, &pod); err == nil || podReaders(p) != 0 {
		t.Fatalf("read after the namespace left the scope: %v, %d informers", err, podReaders(p))
	}
}

// A remote sender's namespace is in scope and is not a namespace of this
// cluster, and a covered one is the manager cache's: neither gets an informer.
func TestReader_NoInformerForRemoteOrCoveredNamespace(t *testing.T) {
	p, _ := latePusher(t)
	for _, ns := range []string{"agent", remotens.Qualify("remote", "shop"), ""} {
		var pod corev1.Pod
		if err := p.Reader().Get(context.Background(), types.NamespacedName{Namespace: ns, Name: "x"}, &pod); err == nil {
			t.Errorf("%q: a pod was found", ns)
		}
	}
	if n := podReaders(p); n != 0 {
		t.Errorf("%d informers started", n)
	}
}

// The exclusion of a pod by its own annotation holds in such a namespace too.
func TestPodExcluded_NamespaceAnnotatedAfterStart(t *testing.T) {
	p, _ := latePusher(t, latePod("shop", "checkout-0", map[string]string{annotationkeys.Triage: "false"}), latePod("shop", "checkout-1", nil))
	setNamespace(p, "shop", tenantOf("t1"))
	if !p.PodExcluded(context.Background(), "shop", "checkout-0") {
		t.Error("an excluded pod was taken")
	}
	if p.PodExcluded(context.Background(), "shop", "checkout-1") {
		t.Error("a pod that is not excluded was left out")
	}
}

package push

import (
	"context"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/client-go/informers"
	corelisters "k8s.io/client-go/listers/core/v1"
	toolscache "k8s.io/client-go/tools/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// podSyncWait bounds how long reads wait for a namespace's pod informer,
// counted from its start. After that a read of an informer that never synced
// fails at once, so missing rights on pods cost one wait and not one per pod.
const podSyncWait = 10 * time.Second

// namespacePods is one namespace's pod informer (dynamicInformerManager.pods).
type namespacePods struct {
	lister corelisters.PodLister
	synced toolscache.InformerSynced
	// giveUp is when reads stop waiting for the first sync.
	giveUp time.Time
	stopCh chan struct{}
}

// podMetaOnly keeps of a pod what its readers use: its name, labels,
// annotations and owner references. Spec and status are most of its size.
func podMetaOnly(obj any) (any, error) {
	pod, ok := obj.(*corev1.Pod)
	if !ok {
		return obj, nil
	}
	slim := &corev1.Pod{TypeMeta: pod.TypeMeta, ObjectMeta: pod.ObjectMeta}
	slim.ManagedFields = nil
	return slim, nil
}

// podsFor returns namespace's pod informer and starts it on the first call.
// inScope is asked under the lock that stop takes: a namespace that left the
// scope before its informers were stopped cannot get a new one here.
func (m *dynamicInformerManager) podsFor(namespace string, inScope func(string) bool) *namespacePods {
	m.mu.Lock()
	defer m.mu.Unlock()
	if np, ok := m.pods[namespace]; ok {
		return np
	}
	if m.clientset == nil || !inScope(namespace) {
		return nil
	}
	pods := informers.NewSharedInformerFactoryWithOptions(m.clientset, m.resync,
		informers.WithNamespace(namespace), informers.WithTransform(podMetaOnly)).Core().V1().Pods()
	inf := pods.Informer()
	np := &namespacePods{lister: pods.Lister(), synced: inf.HasSynced, giveUp: time.Now().Add(podSyncWait), stopCh: make(chan struct{})}
	go inf.Run(np.stopCh)
	if m.pods == nil {
		m.pods = make(map[string]*namespacePods)
	}
	m.pods[namespace] = np
	m.log.Info("started pod informer for out-of-cache namespace", "namespace", namespace)
	return np
}

// getPod reads one pod of a namespace the manager cache does not cover.
func (m *dynamicInformerManager) getPod(ctx context.Context, namespace, name string, inScope func(string) bool) (*corev1.Pod, error) {
	np := m.podsFor(namespace, inScope)
	if np == nil {
		return nil, apierrors.NewNotFound(corev1.Resource("pods"), name)
	}
	if !np.synced() {
		wait, cancel := context.WithDeadline(ctx, np.giveUp)
		defer cancel()
		if !toolscache.WaitForCacheSync(wait.Done(), np.synced) {
			return nil, apierrors.NewServiceUnavailable("pods of namespace " + namespace + " are not read yet")
		}
	}
	return np.lister.Pods(namespace).Get(name)
}

// Reader reads what the manager's client reads, and also the pods of a
// namespace that came into scope after the start. The manager cache is limited
// to the namespaces it was started with and fails every pod read outside them;
// those come from an informer of that namespace instead. Other kinds are read
// as unstructured by their readers, which goes to the API server and is not
// limited.
func (p *Pusher) Reader() client.Reader { return pusherReader{p} }

// dynamicallyScoped reports whether an annotation brought ns into scope. Not
// inScope: that also answers for a remote sender's namespace, which is not one
// of this cluster's.
func (p *Pusher) dynamicallyScoped(ns string) bool {
	return p.dynamicScope != nil && p.dynamicScope.has(ns)
}

type pusherReader struct{ p *Pusher }

func (r pusherReader) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	pod, ok := obj.(*corev1.Pod)
	if !ok || r.p.dynInformers == nil || cacheCovers(key.Namespace, r.p.opts.CacheNamespaces) {
		if r.p.client == nil {
			return errNoReader
		}
		return r.p.client.Get(ctx, key, obj, opts...)
	}
	found, err := r.p.dynInformers.getPod(ctx, key.Namespace, key.Name, r.p.dynamicallyScoped)
	if err != nil {
		return err
	}
	found.DeepCopyInto(pod)
	return nil
}

func (r pusherReader) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	if r.p.client == nil {
		return errNoReader
	}
	return r.p.client.List(ctx, list, opts...)
}

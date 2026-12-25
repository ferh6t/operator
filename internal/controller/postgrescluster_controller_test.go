/*
Copyright 2026.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package controller

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"sync"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	appsv1 "k8s.io/api/apps/v1"
	autoscalingv1 "k8s.io/api/autoscaling/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	webappv1 "github.com/ferh6t/operator/api/v1"
	"github.com/ferh6t/operator/internal/patroni"
)

// fakePatroni records switchovers instead of calling Patroni.
type fakePatroni struct {
	mu       sync.Mutex
	live     map[string]patroni.Instance
	restarts []string
	limit    int32
	calls    []string
	err      error
}

func (f *fakePatroni) Inspect(_ context.Context, host string) (patroni.Instance, error) {
	return f.live[host], f.err
}

func (f *fakePatroni) RestartPending(_ context.Context, host, _, role string) error {
	f.restarts = append(f.restarts, host+" "+role)
	return f.err
}

func (f *fakePatroni) EnsureMaxConnections(_ context.Context, _, _ string, limit int32) error {
	f.limit = limit
	return f.err
}

func (f *fakePatroni) Switchover(_ context.Context, host, password, leader, candidate string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, fmt.Sprintf("%t via %s: %s -> %s", password != "", host, leader, candidate))
	return f.err
}

var _ = Describe("PostgresCluster Controller", func() {
	const namespace = "default"

	newCluster := func(name string) *webappv1.PostgresCluster {
		return &webappv1.PostgresCluster{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: namespace}}
	}
	key := func(name string) types.NamespacedName {
		return types.NamespacedName{Name: name, Namespace: namespace}
	}

	newReconciler := func() (*PostgresClusterReconciler, *fakePatroni) {
		fp := &fakePatroni{}
		return &PostgresClusterReconciler{Client: k8sClient, Scheme: k8sClient.Scheme(), Patroni: fp}, fp
	}

	reconcileOnce := func(r *PostgresClusterReconciler, name string) *webappv1.PostgresCluster {
		_, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: key(name)})
		Expect(err).NotTo(HaveOccurred())
		pg := &webappv1.PostgresCluster{}
		Expect(k8sClient.Get(ctx, key(name), pg)).To(Succeed())
		return pg
	}

	instances := func(name string) []webappv1.PostgresInstance {
		list := &webappv1.PostgresInstanceList{}
		Expect(k8sClient.List(ctx, list, client.InNamespace(namespace), client.MatchingLabels{webappv1.PostgresClusterLabel: name})).To(Succeed())
		slices.SortFunc(list.Items, func(a, b webappv1.PostgresInstance) int { return cmp.Compare(a.Name, b.Name) })
		return list.Items
	}
	names := map[string][]string{}
	memberName := func(name string, index int) string {
		for _, i := range instances(name) {
			if !slices.Contains(names[name], i.Name) {
				names[name] = append(names[name], i.Name)
			}
		}
		return names[name][index]
	}
	reconcileInstance := func(name string) *corev1.Pod {
		r := &PostgresInstanceReconciler{Client: k8sClient, Scheme: k8sClient.Scheme()}
		_, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: key(name)})
		Expect(err).NotTo(HaveOccurred())
		p := &corev1.Pod{}
		Expect(k8sClient.Get(ctx, key(name), p)).To(Succeed())
		return p
	}
	pod := func(cluster string, i int, role string, xlog int64, ready bool) {
		p := reconcileInstance(memberName(cluster, i))
		state := `"state":"running"`
		if role == webappv1.RoleReplica && xlog > 0 {
			state += `,"replication_state":"streaming"`
		}
		p.Labels[webappv1.RoleLabel] = role
		p.Annotations[patroni.StatusAnnotation] = fmt.Sprintf(`{"role":%q,%s,"timeline":2,"xlog_location":%d}`, role, state, xlog)
		Expect(k8sClient.Update(ctx, p)).To(Succeed())

		status := corev1.ConditionFalse
		if ready {
			status = corev1.ConditionTrue
		}
		p.Status.PodIP = fmt.Sprintf("10.42.0.%d", i+1)
		p.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: status}}
		Expect(k8sClient.Status().Update(ctx, p)).To(Succeed())
	}

	cleanup := func(name string) {
		pg := &webappv1.PostgresCluster{}
		if err := k8sClient.Get(ctx, key(name), pg); err == nil {
			// No controller runs here, so drop the finalizer by hand.
			if controllerutil.RemoveFinalizer(pg, pgFinalizer) {
				Expect(k8sClient.Update(ctx, pg)).To(Succeed())
			}
			Expect(client.IgnoreNotFound(k8sClient.Delete(ctx, pg))).To(Succeed())
		}
		// envtest has no garbage collector, so delete what the cluster owns.
		items := instances(name)
		objs := make([]client.Object, 0, 12+len(items))
		objs = append(objs,
			&appsv1.StatefulSet{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: namespace}},
			&corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: name + "-credentials", Namespace: namespace}},
			&corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: name + "-patroni", Namespace: namespace}},
			&appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: name + "-pooler", Namespace: namespace}},
			&corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: name + "-pooler", Namespace: namespace}},
			&corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: namespace}},
			&rbacv1.Role{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: namespace}},
			&rbacv1.RoleBinding{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: namespace}},
		)
		for _, s := range []string{"-primary", "-replicas", "-pods", "-pooler"} {
			objs = append(objs, &corev1.Service{ObjectMeta: metav1.ObjectMeta{Name: name + s, Namespace: namespace}})
		}
		for _, i := range items {
			objs = append(objs, &i)
		}
		delete(names, name)
		for _, obj := range []client.Object{&corev1.Pod{}, &corev1.PersistentVolumeClaim{}} {
			Expect(k8sClient.DeleteAllOf(ctx, obj, client.InNamespace(namespace), client.MatchingLabels{webappv1.PostgresClusterLabel: name}, client.GracePeriodSeconds(0))).To(Succeed())
		}
		for _, o := range objs {
			Expect(client.IgnoreNotFound(k8sClient.Delete(ctx, o, client.GracePeriodSeconds(0)))).To(Succeed())
		}
	}

	// runningCluster creates a cluster with 3 ready members, pg-0 primary.
	runningCluster := func(name string) (*PostgresClusterReconciler, *fakePatroni) {
		Expect(k8sClient.Create(ctx, newCluster(name))).To(Succeed())
		r, fp := newReconciler()
		reconcileOnce(r, name)
		pod(name, 0, webappv1.RolePrimary, 5000, true)
		pod(name, 1, webappv1.RoleReplica, 5000, true)
		pod(name, 2, webappv1.RoleReplica, 4000, true)
		pg := reconcileOnce(r, name)
		Expect(pg.Status.Phase).To(Equal(webappv1.PostgresPhaseRunning))
		return r, fp
	}

	setReplicas := func(name string, n int32) {
		pg := &webappv1.PostgresCluster{}
		Expect(k8sClient.Get(ctx, key(name), pg)).To(Succeed())
		pg.Spec.Replicas = n
		Expect(k8sClient.Update(ctx, pg)).To(Succeed())
	}

	It("blocks parallel bootstrap alongside a legacy StatefulSet", func() {
		const name = "pg-legacy"
		DeferCleanup(cleanup, name)
		pg := newCluster(name)
		Expect(k8sClient.Create(ctx, pg)).To(Succeed())
		legacy := &appsv1.StatefulSet{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: namespace}, Spec: appsv1.StatefulSetSpec{
			ServiceName: name, Selector: &metav1.LabelSelector{MatchLabels: podLabels(pg)}, Template: corev1.PodTemplateSpec{ObjectMeta: metav1.ObjectMeta{Labels: podLabels(pg)}, Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "postgres", Image: "postgres:16"}}}},
		}}
		Expect(controllerutil.SetControllerReference(pg, legacy, k8sClient.Scheme())).To(Succeed())
		Expect(k8sClient.Create(ctx, legacy)).To(Succeed())
		r, _ := newReconciler()
		pg = reconcileOnce(r, name)
		Expect(meta.FindStatusCondition(pg.Status.Conditions, "Degraded").Reason).To(Equal("MigrationRequired"))
		Expect(instances(name)).To(BeEmpty())
		Expect(k8sClient.Get(ctx, key(name), legacy)).To(Succeed())
	})

	It("creates instances, Services, Secret, config and RBAC for Patroni", func() {
		const name = "pg-create"
		DeferCleanup(cleanup, name)
		Expect(k8sClient.Create(ctx, newCluster(name))).To(Succeed())
		r, _ := newReconciler()
		pg := reconcileOnce(r, name)

		By("defaulting the spec")
		Expect(pg.Spec.Replicas).To(Equal(int32(3)))
		Expect(pg.Spec.PostgresVersion).To(Equal("16"))
		Expect(pg.Spec.Storage.Size.String()).To(Equal("1Gi"))
		Expect(controllerutil.ContainsFinalizer(pg, pgFinalizer)).To(BeTrue())

		By("generating the passwords and connection details")
		creds := &corev1.Secret{}
		Expect(k8sClient.Get(ctx, key(name+"-credentials"), creds)).To(Succeed())
		for _, k := range []string{credPasswordKey, credReplicationKey, credPatroniKey} {
			Expect(creds.Data[k]).NotTo(BeEmpty(), k)
		}
		Expect(string(creds.Data[credHostKey])).To(Equal(name + "-primary.default.svc"))

		By("rendering Patroni's config")
		cm := &corev1.ConfigMap{}
		Expect(k8sClient.Get(ctx, key(name+"-patroni"), cm)).To(Succeed())
		Expect(cm.Data[patroni.ConfigFile]).To(ContainSubstring("scope: " + name))
		Expect(cm.Data[patroni.ConfigFile]).To(ContainSubstring("host all all 0.0.0.0/0 scram-sha-256"))

		By("letting Patroni use ConfigMaps and label pods")
		role := &rbacv1.Role{}
		Expect(k8sClient.Get(ctx, key(name), role)).To(Succeed())
		Expect(role.Rules).To(Equal(patroniRules()))
		Expect(k8sClient.Get(ctx, key(name), &corev1.ServiceAccount{})).To(Succeed())
		Expect(k8sClient.Get(ctx, key(name), &rbacv1.RoleBinding{})).To(Succeed())

		By("pointing the primary Service at the pod Patroni labels primary")
		svc := &corev1.Service{}
		Expect(k8sClient.Get(ctx, key(name+"-primary"), svc)).To(Succeed())
		Expect(svc.Spec.Selector).To(HaveKeyWithValue(webappv1.RoleLabel, webappv1.RolePrimary))
		Expect(k8sClient.Get(ctx, key(name+"-replicas"), svc)).To(Succeed())
		Expect(svc.Spec.Selector).To(HaveKeyWithValue(webappv1.RoleLabel, webappv1.RoleReplica))
		Expect(k8sClient.Get(ctx, key(name+"-pods"), svc)).To(Succeed())
		Expect(svc.Spec.ClusterIP).To(Equal(corev1.ClusterIPNone))

		By("running 3 Patroni pods with their own volume")
		items := instances(name)
		Expect(items).To(HaveLen(3))
		for _, i := range items {
			Expect(metav1.IsControlledBy(&i, pg)).To(BeTrue())
			Expect(i.GenerateName).To(Equal(name + "-"))
			p := reconcileInstance(i.Name)
			Expect(metav1.IsControlledBy(p, &i)).To(BeTrue())
			Expect(p.Spec.Subdomain).To(Equal(name + "-pods"))
			Expect(p.Spec.ServiceAccountName).To(Equal(name))
			Expect(p.Spec.Containers[0].Image).To(Equal("operator-postgres:16"))
			Expect(p.Spec.Containers[0].Command[2]).To(HaveSuffix("exec patroni /etc/patroni/patroni.yml"))
			Expect(p.Annotations).To(HaveKey(configHashAnnotation))
			verifyPodRecovery(i, p, reconcileInstance)
		}
		By("reporting Creating while no pod is the primary")
		Expect(pg.Status.Phase).To(Equal(webappv1.PostgresPhaseCreating))
		Expect(pg.Status.Selector).To(ContainSubstring(webappv1.PostgresClusterLabel + "=" + name))
		Expect(pg.Status.PrimaryService).To(Equal(name + "-primary"))

		By("keeping the passwords and instances on the next reconcile")
		version := instances(name)[0].ResourceVersion
		reconcileOnce(r, name)
		again := &corev1.Secret{}
		Expect(k8sClient.Get(ctx, key(name+"-credentials"), again)).To(Succeed())
		Expect(again.Data[credPasswordKey]).To(Equal(creds.Data[credPasswordKey]))
		Expect(instances(name)[0].ResourceVersion).To(Equal(version), "an unchanged spec must not update instances")
	})

	It("reports Running with Patroni's view of every pod", func() {
		const name = "pg-run"
		DeferCleanup(cleanup, name)
		r, _ := runningCluster(name)

		pg := reconcileOnce(r, name)
		Expect(pg.Status.Primary).To(Equal(memberName(name, 0)))
		Expect(pg.Status.ReadyMembers).To(Equal(int32(3)))
		Expect(meta.IsStatusConditionTrue(pg.Status.Conditions, "Available")).To(BeTrue())
		Expect(meta.IsStatusConditionTrue(pg.Status.Conditions, "Initialized")).To(BeTrue())
		Expect(pg.Status.Members).To(HaveLen(3))
		Expect(pg.Status.Members[0].Role).To(Equal(webappv1.RolePrimary))
		Expect(pg.Status.Members[0].LagBytes).To(BeNil())
		Expect(pg.Status.Members[1].State).To(Equal("streaming"))
		Expect(pg.Status.Members[2].LagBytes).To(HaveValue(Equal(int64(1000))))
		Expect(pg.Status.Members[2].PodIP).To(Equal("10.42.0.3"))
	})

	It("is not Running while a replica runs without streaming", func() {
		const name = "pg-notstreaming"
		DeferCleanup(cleanup, name)
		Expect(k8sClient.Create(ctx, newCluster(name))).To(Succeed())
		r, _ := newReconciler()
		reconcileOnce(r, name)
		pod(name, 0, webappv1.RolePrimary, 5000, true)
		pod(name, 1, webappv1.RoleReplica, 5000, true)
		pod(name, 2, webappv1.RoleReplica, 0, true) // ready, but no replication yet

		pg := reconcileOnce(r, name)
		Expect(pg.Status.Phase).To(Equal(webappv1.PostgresPhaseCreating))
		Expect(pg.Status.ReadyMembers).To(Equal(int32(2)))
		Expect(pg.Status.Members[2].State).To(Equal("running"))

		pod(name, 2, webappv1.RoleReplica, 5000, true)
		Expect(reconcileOnce(r, name).Status.Phase).To(Equal(webappv1.PostgresPhaseRunning))
	})

	It("follows a failover and reports a down member as Degraded", func() {
		const name = "pg-failover"
		DeferCleanup(cleanup, name)
		r, _ := runningCluster(name)

		By("Patroni promoting pg-2 after pg-0 failed")
		pod(name, 0, webappv1.RoleReplica, 0, false)
		pod(name, 2, webappv1.RolePrimary, 6000, true)
		pg := reconcileOnce(r, name)
		Expect(pg.Status.Primary).To(Equal(memberName(name, 2)))
		Expect(pg.Status.Phase).To(Equal(webappv1.PostgresPhaseDegraded))
		Expect(meta.IsStatusConditionTrue(pg.Status.Conditions, "Available")).To(BeTrue(), "the new primary serves")

		By("running again once pg-0 is back as a replica")
		pod(name, 0, webappv1.RoleReplica, 6000, true)
		pg = reconcileOnce(r, name)
		Expect(pg.Status.Phase).To(Equal(webappv1.PostgresPhaseRunning))
		Expect(pg.Status.Members[0].LagBytes).To(HaveValue(Equal(int64(0))))
	})

	It("scales through the scale subresource, like kubectl scale", func() {
		const name = "pg-up"
		DeferCleanup(cleanup, name)
		r, _ := runningCluster(name)

		pg := &webappv1.PostgresCluster{}
		Expect(k8sClient.Get(ctx, key(name), pg)).To(Succeed())
		scale := &autoscalingv1.Scale{Spec: autoscalingv1.ScaleSpec{Replicas: 5}}
		Expect(k8sClient.SubResource("scale").Update(ctx, pg, client.WithSubResourceBody(scale))).To(Succeed())

		pg = reconcileOnce(r, name)
		Expect(pg.Spec.Replicas).To(Equal(int32(5)))
		Expect(instances(name)).To(HaveLen(5))
		Expect(pg.Status.Phase).To(Equal(webappv1.PostgresPhaseScaling))
		Expect(meta.IsStatusConditionTrue(pg.Status.Conditions, "Available")).To(BeTrue(), "the database keeps serving")

		By("staying Scaling while the new pods start")
		pod(name, 3, webappv1.RoleReplica, 0, false)
		pod(name, 4, webappv1.RoleReplica, 0, false)
		pg = reconcileOnce(r, name)
		Expect(pg.Status.Phase).To(Equal(webappv1.PostgresPhaseScaling))

		pod(name, 3, webappv1.RoleReplica, 5000, true)
		pod(name, 4, webappv1.RoleReplica, 5000, true)
		pg = reconcileOnce(r, name)
		Expect(pg.Status.Phase).To(Equal(webappv1.PostgresPhaseRunning))
		Expect(pg.Status.ReadyMembers).To(Equal(int32(5)))
		Expect(pg.Status.RunningReplicas).To(Equal(int32(5)))
	})

	It("scales down right away when the primary stays", func() {
		const name = "pg-down"
		DeferCleanup(cleanup, name)
		r, fp := runningCluster(name)

		setReplicas(name, 1)
		pg := reconcileOnce(r, name)
		Expect(instances(name)).To(HaveLen(2))
		Expect(fp.calls).To(BeEmpty())
		Expect(pg.Status.Phase).To(Equal(webappv1.PostgresPhaseScaling))
	})
	It("keeps the elected primary regardless of its name", func() {
		const name = "pg-keep"
		DeferCleanup(cleanup, name)
		r, fp := runningCluster(name)
		pod(name, 0, webappv1.RoleReplica, 5000, true)
		pod(name, 2, webappv1.RolePrimary, 5000, true)
		setReplicas(name, 2)
		reconcileOnce(r, name)
		Expect(instances(name)).To(HaveLen(2))
		Expect(instances(name)[1].Name).To(Equal(memberName(name, 2)))
		Expect(fp.calls).To(BeEmpty())
	})
	It("waits for primary election before removing a replica", func() {
		const name = "pg-wait"
		DeferCleanup(cleanup, name)
		r, _ := runningCluster(name)
		pod(name, 0, webappv1.RoleReplica, 5000, true)
		setReplicas(name, 2)
		reconcileOnce(r, name)
		Expect(instances(name)).To(HaveLen(3))
	})
	DescribeTable("restarts one healthy member at a time for max_connections", func(old string, order []int) {
		const name = "pg-roll"
		DeferCleanup(cleanup, name)
		pg := newCluster(name)
		limit := int32(200)
		pg.Spec.MaxConnections = &limit
		Expect(k8sClient.Create(ctx, pg)).To(Succeed())
		r, fp := newReconciler()
		reconcileOnce(r, name)
		fp.live = map[string]patroni.Instance{}
		for i, role := range []string{"replica", "primary", "replica"} {
			pod(name, i, role, 5000, true)
			live := patroni.Instance{State: "running", Role: role, ReplicationState: "streaming", LastSeen: time.Now().Unix(), Pending: true,
				Reasons: map[string]patroni.Change{"max_connections": {Old: old, New: "200"}}}
			live.Patroni.Name = memberName(name, i)
			live.Patroni.Scope = name
			fp.live[fmt.Sprintf("10.42.0.%d", i+1)] = live
		}
		for step, i := range order {
			host := fmt.Sprintf("10.42.0.%d", i+1)
			live := fp.live[host]
			pg = reconcileOnce(r, name)
			Expect(fp.restarts).To(HaveLen(step))
			condition := meta.FindStatusCondition(pg.Status.Conditions, restartCondition)
			Expect(condition).NotTo(BeNil())
			condition.LastTransitionTime = metav1.NewTime(time.Now().Add(-time.Minute))
			Expect(k8sClient.Status().Update(ctx, pg)).To(Succeed())
			reconcileOnce(r, name)
			Expect(fp.restarts).To(HaveLen(step + 1))
			Expect(fp.restarts[step]).To(Equal(host + " " + live.Role))
			live.State = "starting"
			fp.live[host] = live
			pg = reconcileOnce(r, name)
			Expect(meta.FindStatusCondition(pg.Status.Conditions, restartCondition)).To(BeNil())
			live.State = "running"
			live.Reasons = map[string]patroni.Change{"shared_buffers": {}}
			fp.live[host] = live
		}
		pg = reconcileOnce(r, name)
		Expect(meta.FindStatusCondition(pg.Status.Conditions, restartCondition)).To(BeNil())
		Expect(fp.restarts).To(HaveLen(3))
	}, Entry("increase", "100", []int{0, 2, 1}), Entry("decrease", "500", []int{1, 0, 2}))

	It("validates and reconciles maxConnections without rolling instances", func() {
		const name = "pg-limit"
		DeferCleanup(cleanup, name)
		pg := newCluster(name)
		limit := int32(24)
		pg.Spec.MaxConnections = &limit
		Expect(apierrors.IsInvalid(k8sClient.Create(ctx, pg))).To(BeTrue())
		limit = 200
		Expect(k8sClient.Create(ctx, pg)).To(Succeed())
		r, fp := newReconciler()
		pg = reconcileOnce(r, name)
		cm := &corev1.ConfigMap{}
		Expect(k8sClient.Get(ctx, key(name+"-patroni"), cm)).To(Succeed())
		Expect(cm.Data[patroni.ConfigFile]).To(ContainSubstring("max_connections: 200"))
		before := instances(name)[0].Spec.ConfigHash
		pod(name, 0, webappv1.RolePrimary, 5000, true)
		*pg.Spec.MaxConnections = 150
		Expect(k8sClient.Update(ctx, pg)).To(Succeed())
		reconcileOnce(r, name)
		Expect(fp.limit).To(Equal(int32(150)))
		Expect(instances(name)[0].Spec.ConfigHash).To(Equal(before))
	})

	It("restarts the pods when the config changes", func() {
		const name = "pg-config"
		DeferCleanup(cleanup, name)
		r, _ := runningCluster(name)
		before := instances(name)[1].Spec.ConfigHash

		pg := &webappv1.PostgresCluster{}
		Expect(k8sClient.Get(ctx, key(name), pg)).To(Succeed())
		pg.Spec.AllowedSourceRanges = []string{"10.0.0.0/8"}
		Expect(k8sClient.Update(ctx, pg)).To(Succeed())
		reconcileOnce(r, name)

		Expect(instances(name)[1].Spec.ConfigHash).NotTo(Equal(before))
		reconcileOnce(r, name)
		Expect(instances(name)[0].Spec.ConfigHash).To(Equal(before))
		Expect(instances(name)[2].Spec.ConfigHash).To(Equal(before))
		ir := &PostgresInstanceReconciler{Client: k8sClient, Scheme: k8sClient.Scheme()}
		_, err := ir.Reconcile(ctx, reconcile.Request{NamespacedName: key(memberName(name, 1))})
		Expect(err).NotTo(HaveOccurred())
		pod(name, 1, webappv1.RoleReplica, 5000, true)
		reconcileOnce(r, name)
		Expect(instances(name)[2].Spec.ConfigHash).NotTo(Equal(before))
		cm := &corev1.ConfigMap{}
		Expect(k8sClient.Get(ctx, key(name+"-patroni"), cm)).To(Succeed())
		Expect(cm.Data[patroni.ConfigFile]).To(ContainSubstring("host all all 10.0.0.0/8 scram-sha-256"))
		Expect(cm.Data[patroni.ConfigFile]).NotTo(ContainSubstring("0.0.0.0/0"))
	})

	It("deletes Patroni's ConfigMaps after the pods stop, then lets the cluster go", func() {
		const name = "pg-delete"
		DeferCleanup(cleanup, name)
		r, _ := runningCluster(name)

		By("Patroni having created its leader ConfigMap")
		leader := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: name + "-leader", Namespace: namespace,
			Labels: map[string]string{webappv1.PostgresClusterLabel: name, patroniNameLabel: patroniNameValue}}}
		Expect(k8sClient.Create(ctx, leader)).To(Succeed())

		pg := &webappv1.PostgresCluster{}
		Expect(k8sClient.Get(ctx, key(name), pg)).To(Succeed())
		Expect(k8sClient.Delete(ctx, pg)).To(Succeed())

		By("stopping instances and waiting while pods run")
		res, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: key(name)})
		Expect(err).NotTo(HaveOccurred())
		Expect(res.RequeueAfter).To(Equal(pgDeleteInterval))
		Expect(instances(name)).To(BeEmpty())
		Expect(k8sClient.Get(ctx, key(name+"-leader"), &corev1.ConfigMap{})).To(Succeed())

		By("cleaning up once the pods are gone")
		for i := range 3 {
			p := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: memberName(name, i), Namespace: namespace}}
			Expect(k8sClient.Delete(ctx, p, client.GracePeriodSeconds(0))).To(Succeed())
		}
		_, err = r.Reconcile(ctx, reconcile.Request{NamespacedName: key(name)})
		Expect(err).NotTo(HaveOccurred())
		Expect(apierrors.IsNotFound(k8sClient.Get(ctx, key(name+"-leader"), &corev1.ConfigMap{}))).To(BeTrue())
		Expect(apierrors.IsNotFound(k8sClient.Get(ctx, key(name), pg))).To(BeTrue())
	})

	It("runs PgBouncer in front of the primary and removes it again", func() {
		const name = "pg-pooler"
		DeferCleanup(cleanup, name)
		r, _ := runningCluster(name)
		update := func(change func(*webappv1.PostgresCluster)) *webappv1.PostgresCluster {
			pg := &webappv1.PostgresCluster{}
			Expect(k8sClient.Get(ctx, key(name), pg)).To(Succeed())
			change(pg)
			Expect(k8sClient.Update(ctx, pg)).To(Succeed())
			return reconcileOnce(r, name)
		}
		instanceVersion := instances(name)[0].ResourceVersion

		By("creating the Deployment, Service and config with defaults")
		pg := update(func(pg *webappv1.PostgresCluster) { pg.Spec.Pooler = &webappv1.PostgresPooler{} })
		Expect(pg.Status.PoolerService).To(Equal(name + "-pooler"))
		Expect(meta.IsStatusConditionFalse(pg.Status.Conditions, poolerCondition)).To(BeTrue())
		Expect(pg.Status.Phase).To(Equal(webappv1.PostgresPhaseRunning), "the database runs without its pooler")
		deploy := &appsv1.Deployment{}
		Expect(k8sClient.Get(ctx, key(name+"-pooler"), deploy)).To(Succeed())
		Expect(*deploy.Spec.Replicas).To(Equal(int32(2)))
		Expect(deploy.Spec.Template.Spec.Containers[0].Image).To(Equal("operator-postgres:16"))
		Expect(deploy.Spec.Template.Labels).NotTo(HaveKeyWithValue(patroniNameLabel, patroniNameValue), "must not count as a member")
		svc := &corev1.Service{}
		Expect(k8sClient.Get(ctx, key(name+"-pooler"), svc)).To(Succeed())
		Expect(svc.Spec.Selector).To(Equal(deploy.Spec.Selector.MatchLabels))
		cfg, creds := &corev1.Secret{}, &corev1.Secret{}
		Expect(k8sClient.Get(ctx, key(name+"-pooler"), cfg)).To(Succeed())
		Expect(k8sClient.Get(ctx, key(name+"-credentials"), creds)).To(Succeed())
		ini := string(cfg.Data["pgbouncer.ini"])
		Expect(ini).To(ContainSubstring("host=" + name + "-primary.default.svc port=5432"))
		Expect(ini).To(ContainSubstring("pool_mode = transaction\ndefault_pool_size = 20\nmax_client_conn = 1000\n"))
		Expect(ini).NotTo(ContainSubstring("%!"))
		Expect(string(cfg.Data["userlist.txt"])).To(Equal(fmt.Sprintf("\"postgres\" %q\n", creds.Data[credPasswordKey])))

		By("leaving everything alone when nothing changed")
		version := deploy.ResourceVersion
		reconcileOnce(r, name)
		Expect(k8sClient.Get(ctx, key(name+"-pooler"), deploy)).To(Succeed())
		Expect(deploy.ResourceVersion).To(Equal(version))
		Expect(instances(name)[0].ResourceVersion).To(Equal(instanceVersion), "the pooler must not restart PostgreSQL")

		By("reporting ready pods")
		deploy.Status = appsv1.DeploymentStatus{ObservedGeneration: deploy.Generation, Replicas: 2, UpdatedReplicas: 2, ReadyReplicas: 2, AvailableReplicas: 2}
		Expect(k8sClient.Status().Update(ctx, deploy)).To(Succeed())
		pg = reconcileOnce(r, name)
		Expect(meta.IsStatusConditionTrue(pg.Status.Conditions, poolerCondition)).To(BeTrue())

		By("replacing the pods when a setting changes")
		before := deploy.Spec.Template.Annotations[configHashAnnotation]
		update(func(pg *webappv1.PostgresCluster) { pg.Spec.Pooler.PoolMode = "session" })
		Expect(k8sClient.Get(ctx, key(name+"-pooler"), deploy)).To(Succeed())
		Expect(deploy.Spec.Template.Annotations[configHashAnnotation]).NotTo(Equal(before))

		By("removing it with the field")
		pg = update(func(pg *webappv1.PostgresCluster) { pg.Spec.Pooler = nil })
		Expect(pg.Status.PoolerService).To(BeEmpty())
		Expect(meta.FindStatusCondition(pg.Status.Conditions, poolerCondition)).To(BeNil())
		for _, o := range []client.Object{&appsv1.Deployment{}, &corev1.Service{}, &corev1.Secret{}} {
			Expect(apierrors.IsNotFound(k8sClient.Get(ctx, key(name+"-pooler"), o))).To(BeTrue())
		}
	})

	It("applies allowedSourceRanges in PgBouncer and reports a pooler they exclude", func() {
		const name = "pg-poolcidr"
		DeferCleanup(cleanup, name)
		pg := newCluster(name)
		pg.Spec.Pooler = &webappv1.PostgresPooler{}
		pg.Spec.AllowedSourceRanges = []string{"192.168.0.0/16"}
		Expect(k8sClient.Create(ctx, pg)).To(Succeed())
		p := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: name + "-bouncer", Namespace: namespace, Labels: poolerLabels(pg)},
			Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "pgbouncer", Image: "operator-postgres:16"}}},
		}
		Expect(k8sClient.Create(ctx, p)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, p, client.GracePeriodSeconds(0)) })
		p.Status.PodIP = "10.42.0.9"
		Expect(k8sClient.Status().Update(ctx, p)).To(Succeed())

		r, _ := newReconciler()
		pg = reconcileOnce(r, name)
		Expect(meta.FindStatusCondition(pg.Status.Conditions, poolerCondition).Reason).To(Equal("SourceRangeExcluded"))
		Expect(pg.Status.Members).To(BeEmpty(), "a PgBouncer pod is not a member")
		cfg := &corev1.Secret{}
		Expect(k8sClient.Get(ctx, key(name+"-pooler"), cfg)).To(Succeed())
		Expect(string(cfg.Data["hba.conf"])).To(Equal("local all all trust\nhost all all 192.168.0.0/16 scram-sha-256\n"))

		pg.Spec.AllowedSourceRanges = []string{"192.168.0.0/16", "10.42.0.0/16"}
		Expect(k8sClient.Update(ctx, pg)).To(Succeed())
		pg = reconcileOnce(r, name)
		Expect(meta.FindStatusCondition(pg.Status.Conditions, poolerCondition).Reason).To(Equal("PodsNotReady"))
	})

	It("rejects a source range that is not a CIDR", func() {
		pg := newCluster("pg-cidr")
		pg.Spec.AllowedSourceRanges = []string{"0.0.0.0/0 trust"}
		Expect(k8sClient.Create(ctx, pg)).NotTo(Succeed())
	})

	It("rejects changing the PostgreSQL version", func() {
		const name = "pg-version"
		DeferCleanup(cleanup, name)
		Expect(k8sClient.Create(ctx, newCluster(name))).To(Succeed())
		pg := &webappv1.PostgresCluster{}
		Expect(k8sClient.Get(ctx, key(name), pg)).To(Succeed())
		pg.Spec.PostgresVersion = "17"
		Expect(k8sClient.Update(ctx, pg)).NotTo(Succeed())
	})
})

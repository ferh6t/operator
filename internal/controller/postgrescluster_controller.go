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
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net"
	"slices"
	"strconv"
	"strings"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/retry"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	webappv1 "github.com/ferh6t/operator/api/v1"
	"github.com/ferh6t/operator/internal/patroni"
	"github.com/ferh6t/operator/internal/ui"
)

// How long to wait before checking a PostgresCluster again. Pod changes
// trigger a reconcile right away; these are a safety net.
const (
	// pgWaitInterval is used while the cluster is not Running.
	pgWaitInterval = 10 * time.Second
	// pgHealthInterval is used to refresh the status of a running cluster.
	pgHealthInterval = 30 * time.Second
	// pgDeleteInterval is used while waiting for pods to stop on deletion.
	pgDeleteInterval = 5 * time.Second
)

// Keys of the credentials Secret.
const (
	credUsernameKey    = "username"
	credPasswordKey    = "password"
	credReplicationKey = "replication-password"
	credPatroniKey     = "patroni-password"
	credHostKey        = "host"
	credPortKey        = "port"
)

// pgFinalizer stops Kubernetes from removing a PostgresCluster until the
// pods are gone and the ConfigMaps Patroni created are deleted, so a new
// cluster with the same name starts clean.
const pgFinalizer = "webapp.ferh6t.github.io/postgrescluster-cleanup"

// PostgresClusterReconciler runs Patroni and PostgreSQL in a StatefulSet.
type PostgresClusterReconciler struct {
	client.Client
	Scheme *runtime.Scheme

	// DefaultImage is used when spec.image is empty, with postgresVersion as
	// the tag.
	DefaultImage string

	// Patroni calls Patroni's REST API. Tests replace it with a fake. Nil
	// means patroni.HTTPClient.
	Patroni patroni.Client

	// Tracker records each reconcile for the dashboard. It may be nil.
	Tracker *ui.Tracker
}

// +kubebuilder:rbac:groups=webapp.ferh6t.github.io,resources=postgresclusters,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=webapp.ferh6t.github.io,resources=postgresclusters/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=webapp.ferh6t.github.io,resources=postgresclusters/finalizers,verbs=update
// +kubebuilder:rbac:groups=apps,resources=statefulsets;deployments,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups="",resources=services,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups="",resources=secrets,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups="",resources=serviceaccounts,verbs=get;list;watch;create;update;patch
// +kubebuilder:rbac:groups=rbac.authorization.k8s.io,resources=roles;rolebindings,verbs=get;list;watch;create;update;patch
// The two rules below are also what the Role for Patroni grants, and
// Kubernetes only lets the operator grant what it holds itself.
// +kubebuilder:rbac:groups="",resources=configmaps,verbs=get;list;watch;create;update;patch;delete;deletecollection
// +kubebuilder:rbac:groups="",resources=pods,verbs=get;list;watch;update;patch

// Reconcile moves a PostgresCluster closer to its spec and reports its status.
func (r *PostgresClusterReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	start := time.Now()
	result, err := r.reconcile(ctx, req)
	if r.Tracker != nil {
		e := ui.Event{Time: time.Now(), Kind: ui.KindPostgresCluster, Namespace: req.Namespace, Name: req.Name,
			Duration: time.Since(start), RequeueIn: result.RequeueAfter}
		if err != nil {
			e.Error = err.Error()
		}
		pg := &webappv1.PostgresCluster{}
		if r.Get(ctx, req.NamespacedName, pg) == nil {
			e.Generation = pg.Generation
			// A Degraded condition is a failure even when no error was returned.
			if c := meta.FindStatusCondition(pg.Status.Conditions, "Degraded"); e.Error == "" && c != nil && c.Status == metav1.ConditionTrue {
				e.Error = c.Message
			}
		}
		r.Tracker.Record(e)
	}
	return result, err
}

// reconcile does the work for one PostgresCluster.
func (r *PostgresClusterReconciler) reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	l := logf.FromContext(ctx)

	pg := &webappv1.PostgresCluster{}
	if err := r.Get(ctx, req.NamespacedName, pg); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if !pg.DeletionTimestamp.IsZero() {
		return r.finalize(ctx, pg)
	}
	if controllerutil.AddFinalizer(pg, pgFinalizer) {
		if err := r.Update(ctx, pg); err != nil {
			l.Error(err, "Failed to add finalizer to PostgresCluster")
			return ctrl.Result{}, err
		}
	}

	if err := validateSourceRanges(pg.Spec.AllowedSourceRanges); err != nil {
		return r.degraded(ctx, pg, "InvalidSpec", err)
	}

	creds, err := r.ensureCredentials(ctx, pg)
	if err != nil {
		l.Error(err, "Failed to reconcile credentials Secret")
		return r.degraded(ctx, pg, "CredentialsError", err)
	}
	configHash, err := r.ensureConfig(ctx, pg)
	if err != nil {
		l.Error(err, "Failed to reconcile Patroni ConfigMap")
		return r.degraded(ctx, pg, "ConfigError", err)
	}
	if err := r.ensureRBAC(ctx, pg); err != nil {
		l.Error(err, "Failed to reconcile Patroni RBAC")
		return r.degraded(ctx, pg, "RBACError", err)
	}
	if err := r.ensureServices(ctx, pg); err != nil {
		l.Error(err, "Failed to reconcile Services")
		return r.degraded(ctx, pg, "ServiceError", err)
	}

	pods, err := r.listPods(ctx, pg)
	if err != nil {
		return ctrl.Result{}, err
	}
	applyMembers(pg, pods)

	sts := &appsv1.StatefulSet{}
	if err := r.Get(ctx, client.ObjectKeyFromObject(pg), sts); client.IgnoreNotFound(err) != nil {
		return ctrl.Result{}, err
	}
	current := pg.Spec.Replicas
	if sts.Spec.Replicas != nil {
		current = *sts.Spec.Replicas
	}
	replicas, waiting := r.replicasToRun(ctx, pg, pods, current, creds[credPatroniKey])

	if err := r.ensureStatefulSet(ctx, pg, replicas, configHash); err != nil {
		l.Error(err, "Failed to reconcile StatefulSet")
		return r.degraded(ctx, pg, "StatefulSetError", err)
	}
	r.reconcilePooler(ctx, pg, creds[credPasswordKey])
	if pg.Spec.MaxConnections != nil && waiting == "" {
		waiting, err = r.reconcileConnections(ctx, pg, sts, creds[credPatroniKey])
		if err != nil {
			meta.RemoveStatusCondition(&pg.Status.Conditions, restartCondition)
			return r.degraded(ctx, pg, "ConnectionLimitError", err)
		}
	}
	if waiting == "" || pg.Spec.MaxConnections == nil {
		meta.RemoveStatusCondition(&pg.Status.Conditions, restartCondition)
	}
	return r.report(ctx, pg, len(pods), replicas, waiting)
}

// replicasToRun returns the StatefulSet size to set now. Scaling down removes
// the highest-numbered pods, so if the primary is among them, it first moves
// to the most caught-up remaining replica and the size stays until it has.
// waiting says why the size is held back.
func (r *PostgresClusterReconciler) replicasToRun(ctx context.Context, pg *webappv1.PostgresCluster, pods []corev1.Pod, current int32, password string) (int32, string) {
	want := pg.Spec.Replicas
	primary := pg.Status.Primary
	if want >= current || primary == "" || podOrdinal(pg.Name, primary) < int(want) {
		return want, ""
	}

	candidate := switchoverCandidate(pg, int(want))
	if candidate == "" {
		return current, fmt.Sprintf("Waiting for a caught-up replica below %s-%d to take over from primary %s before scaling down", pg.Name, want, primary)
	}
	host := ""
	for _, p := range pods {
		if p.Name == primary {
			host = p.Status.PodIP
		}
	}
	if host == "" {
		return current, fmt.Sprintf("Waiting for the address of primary %s before scaling down", primary)
	}
	if err := r.patroniClient().Switchover(ctx, host, password, primary, candidate); err != nil {
		logf.FromContext(ctx).Error(err, "Could not move the primary before scaling down", "from", primary, "to", candidate)
		return current, err.Error()
	}
	logf.FromContext(ctx).Info("Moved the primary before scaling down", "from", primary, "to", candidate)
	return current, fmt.Sprintf("Moved the primary from %s to %s before scaling down", primary, candidate)
}

// switchoverCandidate picks the ready, streaming replica below index limit
// with the least lag, or "" when there is none.
func switchoverCandidate(pg *webappv1.PostgresCluster, limit int) string {
	best, bestLag := "", int64(0)
	for _, m := range pg.Status.Members {
		if m.Name == pg.Status.Primary || !memberHealthy(&m, pg.Status.Primary) || podOrdinal(pg.Name, m.Name) >= limit {
			continue
		}
		lag := int64(1 << 62)
		if m.LagBytes != nil {
			lag = *m.LagBytes
		}
		if best == "" || lag < bestLag {
			best, bestLag = m.Name, lag
		}
	}
	return best
}

// report sets phase and conditions from the members, saves status and says
// when to check again.
func (r *PostgresClusterReconciler) report(ctx context.Context, pg *webappv1.PostgresCluster, pods int, replicas int32, waiting string) (ctrl.Result, error) {
	want := int(pg.Spec.Replicas)
	ready := int(pg.Status.ReadyMembers)
	primary := pg.Status.Primary
	msg := fmt.Sprintf("%d of %d members ready (replicas streaming), primary %q", ready, want, primary)
	if waiting != "" {
		msg = waiting
	}
	after := pgWaitInterval
	// Members still joining or leaving after a change of spec.replicas are
	// expected, not an outage.
	scaling := wasRunning(pg) &&
		(pods != want || int(replicas) != want || pg.Status.RunningReplicas != pg.Spec.Replicas)

	switch {
	case primary == "" && !wasRunning(pg):
		pg.Status.Phase = webappv1.PostgresPhaseCreating
		setPGCondition(pg, "Available", metav1.ConditionFalse, "Creating", "Waiting for Patroni to elect a primary: "+msg)
		setPGCondition(pg, "Progressing", metav1.ConditionTrue, "Creating", msg)
		meta.RemoveStatusCondition(&pg.Status.Conditions, "Degraded")
	case primary == "":
		pg.Status.Phase = webappv1.PostgresPhaseDegraded
		setPGCondition(pg, "Available", metav1.ConditionFalse, "NoPrimary", "No member is the primary: "+msg)
		setPGCondition(pg, "Degraded", metav1.ConditionTrue, "NoPrimary", "No member is the primary: "+msg)
	case ready == want && pods == want && int(replicas) == want:
		pg.Status.Phase = webappv1.PostgresPhaseRunning
		pg.Status.RunningReplicas = pg.Spec.Replicas
		setPGCondition(pg, "Available", metav1.ConditionTrue, "Running", msg)
		setPGCondition(pg, "Progressing", metav1.ConditionFalse, "Running", msg)
		setPGCondition(pg, "Initialized", metav1.ConditionTrue, "Running", "Every member has been running at least once")
		meta.RemoveStatusCondition(&pg.Status.Conditions, "Degraded")
		after = pgHealthInterval
		if waiting != "" {
			setPGCondition(pg, "Progressing", metav1.ConditionTrue, "UpdatingConnections", waiting)
			after = pgWaitInterval
		}
	case scaling:
		// Adding or removing members: the database keeps serving.
		pg.Status.Phase = webappv1.PostgresPhaseScaling
		setPGCondition(pg, "Available", metav1.ConditionTrue, "Scaling", msg)
		setPGCondition(pg, "Progressing", metav1.ConditionTrue, "Scaling", msg)
		meta.RemoveStatusCondition(&pg.Status.Conditions, "Degraded")
	case !wasRunning(pg):
		// The primary is up and the replicas are still being cloned.
		pg.Status.Phase = webappv1.PostgresPhaseCreating
		setPGCondition(pg, "Available", metav1.ConditionTrue, "Creating", msg)
		setPGCondition(pg, "Progressing", metav1.ConditionTrue, "Creating", msg)
	default:
		// The primary serves, but a member is down.
		pg.Status.Phase = webappv1.PostgresPhaseDegraded
		setPGCondition(pg, "Available", metav1.ConditionTrue, "MembersNotReady", msg)
		setPGCondition(pg, "Degraded", metav1.ConditionTrue, "MembersNotReady", msg)
	}
	return ctrl.Result{RequeueAfter: after}, r.writeStatus(ctx, pg)
}

// wasRunning reports whether every member has been running before, so a
// problem now is a degradation rather than part of creating the cluster.
func wasRunning(pg *webappv1.PostgresCluster) bool {
	return meta.IsStatusConditionTrue(pg.Status.Conditions, "Initialized")
}

// listPods returns the cluster's pods, lowest index first.
func (r *PostgresClusterReconciler) listPods(ctx context.Context, pg *webappv1.PostgresCluster) ([]corev1.Pod, error) {
	list := &corev1.PodList{}
	if err := r.List(ctx, list, client.InNamespace(pg.Namespace), client.MatchingLabels(podLabels(pg))); err != nil {
		return nil, err
	}
	pods := list.Items
	slices.SortFunc(pods, func(a, b corev1.Pod) int {
		return cmp.Or(podOrdinal(pg.Name, a.Name)-podOrdinal(pg.Name, b.Name), cmp.Compare(a.Name, b.Name))
	})
	return pods, nil
}

// applyMembers writes the pods, as Patroni describes them, into status.
// The primary is the pod Patroni labelled primary: that is where the primary
// Service sends clients.
func applyMembers(pg *webappv1.PostgresCluster, pods []corev1.Pod) {
	members := make([]webappv1.PostgresMember, 0, len(pods))
	positions := make([]*int64, 0, len(pods))
	var primaryPos *int64
	primary, ready := "", 0
	for i := range pods {
		p := &pods[i]
		m := webappv1.PostgresMember{Name: p.Name, PodIP: p.Status.PodIP, Node: p.Spec.NodeName, Ready: podReady(p)}
		pm, ok := patroni.ParseMember(p.Annotations)
		if ok {
			m.Role, m.State, m.Timeline = pm.Role, pm.DisplayState(), pm.Timeline
			if patroni.IsPrimary(pm.Role) {
				m.Role = webappv1.RolePrimary
			}
		}
		if p.Labels[webappv1.RoleLabel] == webappv1.RolePrimary && p.DeletionTimestamp.IsZero() {
			primary = p.Name
			primaryPos = pm.XLogLocation
		}
		members = append(members, m)
		positions = append(positions, pm.XLogLocation)
	}
	for i := range members {
		if memberHealthy(&members[i], primary) {
			ready++
		}
		if members[i].Name == primary || primaryPos == nil || positions[i] == nil {
			continue
		}
		lag := max(*primaryPos-*positions[i], 0)
		members[i].LagBytes = &lag
	}
	pg.Status.Members = members
	pg.Status.Primary = primary
	pg.Status.ReadyMembers = int32(ready)
	pg.Status.Selector = labels.SelectorFromSet(podLabels(pg)).String()
}

// memberHealthy reports whether a member is the ready primary, or a ready
// replica that streams from it. Right after starting, a replica runs before
// it streams; until then a write on the primary would be lost if it failed.
func memberHealthy(m *webappv1.PostgresMember, primary string) bool {
	return m.Ready && (m.Name == primary || m.State == "streaming")
}

// podReady reports whether the pod's Ready condition is True.
func podReady(p *corev1.Pod) bool {
	for _, c := range p.Status.Conditions {
		if c.Type == corev1.PodReady {
			return c.Status == corev1.ConditionTrue
		}
	}
	return false
}

// podOrdinal returns the index in a pod name like pg-2. A name that is not
// <cluster>-<index> gets a high index.
func podOrdinal(cluster, name string) int {
	rest, found := strings.CutPrefix(name, cluster+"-")
	i, err := strconv.Atoi(rest)
	if !found || err != nil || i < 0 {
		return 1 << 20
	}
	return i
}

// ensureCredentials returns the passwords, generating any that are missing.
// Existing passwords are never changed.
func (r *PostgresClusterReconciler) ensureCredentials(ctx context.Context, pg *webappv1.PostgresCluster) (map[string]string, error) {
	name := credentialsName(pg)
	secret := &corev1.Secret{}
	err := r.Get(ctx, types.NamespacedName{Namespace: pg.Namespace, Name: name}, secret)
	create := apierrors.IsNotFound(err)
	if err != nil && !create {
		return nil, err
	}
	if create {
		secret = &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: pg.Namespace, Labels: ownedLabels(pg)},
			Type:       corev1.SecretTypeOpaque,
		}
		if err := controllerutil.SetControllerReference(pg, secret, r.Scheme); err != nil {
			return nil, err
		}
	}
	if secret.Data == nil {
		secret.Data = map[string][]byte{}
	}

	changed := false
	fixed := map[string]string{
		credUsernameKey: patroni.SuperUser,
		credHostKey:     fmt.Sprintf("%s.%s.svc", primaryServiceName(pg), pg.Namespace),
		credPortKey:     strconv.Itoa(patroni.PostgresPort),
	}
	for k, v := range fixed {
		if string(secret.Data[k]) != v {
			secret.Data[k], changed = []byte(v), true
		}
	}
	for _, k := range []string{credPasswordKey, credReplicationKey, credPatroniKey} {
		if len(secret.Data[k]) == 0 {
			secret.Data[k], changed = []byte(generatePassword()), true
		}
	}

	switch {
	case create:
		if err := r.Create(ctx, secret); err != nil {
			return nil, err
		}
		logf.FromContext(ctx).Info("Created credentials Secret", "name", name)
	case changed:
		if err := r.Update(ctx, secret); err != nil {
			return nil, err
		}
		logf.FromContext(ctx).Info("Updated credentials Secret", "name", name)
	}
	pg.Status.CredentialsSecret = name

	creds := map[string]string{}
	for k, v := range secret.Data {
		creds[k] = string(v)
	}
	return creds, nil
}

// ensureConfig writes Patroni's config file into a ConfigMap and returns its
// hash, which goes on the pod template so a change restarts the pods.
func (r *PostgresClusterReconciler) ensureConfig(ctx context.Context, pg *webappv1.PostgresCluster) (string, error) {
	cfg := patroni.Config{
		Scope:               pg.Name,
		Labels:              map[string]string{patroniNameLabel: patroniNameValue},
		ScopeLabel:          webappv1.PostgresClusterLabel,
		RoleLabel:           webappv1.RoleLabel,
		PrimaryValue:        webappv1.RolePrimary,
		ReplicaValue:        webappv1.RoleReplica,
		AllowedSourceRanges: pg.Spec.AllowedSourceRanges,
	}
	// Bootstrap-only changes must not trigger an unordered StatefulSet restart.
	data, err := patroni.Render(cfg)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(data)
	if pg.Spec.MaxConnections != nil {
		cfg.MaxConnections = pg.Spec.MaxConnections
		data, err = patroni.Render(cfg)
	}
	if err != nil {
		return "", err
	}
	cm := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: configName(pg), Namespace: pg.Namespace}}
	if err := r.createOrUpdate(ctx, pg, cm, func() error {
		cm.Labels = ownedLabels(pg)
		cm.Data = map[string]string{patroni.ConfigFile: string(data)}
		return nil
	}); err != nil {
		return "", err
	}
	return hex.EncodeToString(sum[:8]), nil
}

// ensureRBAC gives Patroni the ServiceAccount and Role it needs to keep the
// leader lock in ConfigMaps and label the pods with their role.
func (r *PostgresClusterReconciler) ensureRBAC(ctx context.Context, pg *webappv1.PostgresCluster) error {
	sa := &corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Name: pg.Name, Namespace: pg.Namespace}}
	if err := r.createOrUpdate(ctx, pg, sa, func() error {
		sa.Labels = ownedLabels(pg)
		return nil
	}); err != nil {
		return err
	}
	role := &rbacv1.Role{ObjectMeta: metav1.ObjectMeta{Name: pg.Name, Namespace: pg.Namespace}}
	if err := r.createOrUpdate(ctx, pg, role, func() error {
		role.Labels = ownedLabels(pg)
		role.Rules = patroniRules()
		return nil
	}); err != nil {
		return err
	}
	rb := &rbacv1.RoleBinding{ObjectMeta: metav1.ObjectMeta{Name: pg.Name, Namespace: pg.Namespace}}
	return r.createOrUpdate(ctx, pg, rb, func() error {
		rb.Labels = ownedLabels(pg)
		rb.RoleRef = rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "Role", Name: pg.Name}
		rb.Subjects = []rbacv1.Subject{{Kind: rbacv1.ServiceAccountKind, Name: pg.Name, Namespace: pg.Namespace}}
		return nil
	})
}

// ensureServices creates the primary, replicas and headless Services.
func (r *PostgresClusterReconciler) ensureServices(ctx context.Context, pg *webappv1.PostgresCluster) error {
	for _, want := range desiredServices(pg) {
		svc := &corev1.Service{ObjectMeta: metav1.ObjectMeta{Name: want.Name, Namespace: pg.Namespace}}
		if err := r.createOrUpdate(ctx, pg, svc, func() error {
			svc.Labels = ownedLabels(pg)
			svc.Spec.Selector = want.Spec.Selector
			svc.Spec.Ports = want.Spec.Ports
			svc.Spec.PublishNotReadyAddresses = want.Spec.PublishNotReadyAddresses
			if svc.CreationTimestamp.IsZero() {
				svc.Spec.ClusterIP = want.Spec.ClusterIP
			}
			return nil
		}); err != nil {
			return err
		}
	}
	pg.Status.PrimaryService = primaryServiceName(pg)
	pg.Status.ReplicasService = replicasServiceName(pg)
	return nil
}

// ensureStatefulSet creates or updates the StatefulSet with the given size.
func (r *PostgresClusterReconciler) ensureStatefulSet(ctx context.Context, pg *webappv1.PostgresCluster, replicas int32, configHash string) error {
	sts := &appsv1.StatefulSet{ObjectMeta: metav1.ObjectMeta{Name: pg.Name, Namespace: pg.Namespace}}
	return r.createOrUpdate(ctx, pg, sts, func() error {
		mutateStatefulSet(sts, pg, r.image(pg), replicas, configHash)
		return nil
	})
}

// createOrUpdate creates or updates an object the cluster owns.
func (r *PostgresClusterReconciler) createOrUpdate(ctx context.Context, pg *webappv1.PostgresCluster, obj client.Object, mutate func() error) error {
	op, err := controllerutil.CreateOrUpdate(ctx, r.Client, obj, func() error {
		if err := mutate(); err != nil {
			return err
		}
		return controllerutil.SetControllerReference(pg, obj, r.Scheme)
	})
	if err != nil {
		return err
	}
	if op != controllerutil.OperationResultNone {
		logf.FromContext(ctx).Info("Reconciled object", "kind", fmt.Sprintf("%T", obj), "name", obj.GetName(), "operation", op)
	}
	return nil
}

// finalize stops the pods, deletes the ConfigMaps Patroni created (they are
// not owned by the cluster), then removes the finalizer. Everything else is
// owned by the cluster and deleted by Kubernetes.
func (r *PostgresClusterReconciler) finalize(ctx context.Context, pg *webappv1.PostgresCluster) (ctrl.Result, error) {
	l := logf.FromContext(ctx)
	if !controllerutil.ContainsFinalizer(pg, pgFinalizer) {
		return ctrl.Result{}, nil
	}

	// Patroni recreates its ConfigMaps while it runs, so stop it first.
	sts := &appsv1.StatefulSet{ObjectMeta: metav1.ObjectMeta{Name: pg.Name, Namespace: pg.Namespace}}
	if err := r.Delete(ctx, sts, client.PropagationPolicy(metav1.DeletePropagationBackground)); client.IgnoreNotFound(err) != nil {
		return ctrl.Result{}, err
	}
	pods, err := r.listPods(ctx, pg)
	if err != nil {
		return ctrl.Result{}, err
	}
	if len(pods) > 0 {
		l.Info("Waiting for pods to stop before deleting Patroni's ConfigMaps", "left", len(pods))
		return ctrl.Result{RequeueAfter: pgDeleteInterval}, nil
	}

	if err := r.DeleteAllOf(ctx, &corev1.ConfigMap{}, client.InNamespace(pg.Namespace), client.MatchingLabels(podLabels(pg))); err != nil {
		l.Error(err, "Failed to delete Patroni ConfigMaps")
		return ctrl.Result{}, err
	}
	l.Info("Deleted Patroni ConfigMaps")

	controllerutil.RemoveFinalizer(pg, pgFinalizer)
	if err := r.Update(ctx, pg); err != nil {
		l.Error(err, "Failed to remove finalizer from PostgresCluster")
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	return ctrl.Result{}, nil
}

// image returns spec.image, or the default image tagged with the version.
func (r *PostgresClusterReconciler) image(pg *webappv1.PostgresCluster) string {
	if pg.Spec.Image != "" {
		return pg.Spec.Image
	}
	repo := r.DefaultImage
	if repo == "" {
		repo = "operator-postgres"
	}
	return repo + ":" + pg.Spec.PostgresVersion
}

// patroniClient returns what calls Patroni's REST API.
func (r *PostgresClusterReconciler) patroniClient() patroni.Client {
	if r.Patroni != nil {
		return r.Patroni
	}
	return &patroni.HTTPClient{}
}

// degraded records an error that needs attention and checks again later.
func (r *PostgresClusterReconciler) degraded(ctx context.Context, pg *webappv1.PostgresCluster, reason string, err error) (ctrl.Result, error) {
	pg.Status.Phase = webappv1.PostgresPhaseDegraded
	setPGCondition(pg, "Degraded", metav1.ConditionTrue, reason, err.Error())
	setPGCondition(pg, "Available", metav1.ConditionFalse, reason, err.Error())
	return ctrl.Result{RequeueAfter: pgWaitInterval}, r.writeStatus(ctx, pg)
}

// writeStatus saves status on top of the latest version of the object.
func (r *PostgresClusterReconciler) writeStatus(ctx context.Context, pg *webappv1.PostgresCluster) error {
	pg.Status.ObservedGeneration = pg.Generation
	// Another write may land between reading and updating; status is all
	// this reconcile's own view, so read again and retry.
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		latest := &webappv1.PostgresCluster{}
		if err := r.Get(ctx, client.ObjectKeyFromObject(pg), latest); err != nil {
			return err
		}
		latest.Status = pg.Status
		return r.Status().Update(ctx, latest)
	})
	if client.IgnoreNotFound(err) != nil {
		logf.FromContext(ctx).Error(err, "Failed to update PostgresCluster status")
		return err
	}
	return nil
}

// validateSourceRanges checks that every entry is a CIDR, since each one
// becomes a pg_hba.conf line.
func validateSourceRanges(ranges []string) error {
	for _, r := range ranges {
		if _, _, err := net.ParseCIDR(r); err != nil {
			return fmt.Errorf("allowedSourceRanges: %q is not a CIDR", r)
		}
	}
	return nil
}

// setPGCondition adds or updates one status condition.
func setPGCondition(pg *webappv1.PostgresCluster, condType string, status metav1.ConditionStatus, reason, message string) {
	meta.SetStatusCondition(&pg.Status.Conditions, metav1.Condition{
		Type:               condType,
		Status:             status,
		Reason:             reason,
		Message:            message,
		ObservedGeneration: pg.Generation,
	})
}

// generatePassword returns a random password of about 52 characters.
func generatePassword() string {
	return rand.Text() + rand.Text()
}

// SetupWithManager sets up the controller with the Manager. Pods are owned
// by the StatefulSet, not the cluster, so they are watched by label: Patroni
// changing a pod's role or status annotation updates the cluster status
// right away.
func (r *PostgresClusterReconciler) SetupWithManager(mgr ctrl.Manager) error {
	toCluster := handler.EnqueueRequestsFromMapFunc(func(_ context.Context, o client.Object) []reconcile.Request {
		name := o.GetLabels()[webappv1.PostgresClusterLabel]
		if name == "" {
			return nil
		}
		return []reconcile.Request{{NamespacedName: types.NamespacedName{Namespace: o.GetNamespace(), Name: name}}}
	})
	isMember := predicate.NewPredicateFuncs(func(o client.Object) bool {
		l := o.GetLabels()
		return l[webappv1.PostgresClusterLabel] != "" && l[patroniNameLabel] == patroniNameValue
	})
	return ctrl.NewControllerManagedBy(mgr).
		For(&webappv1.PostgresCluster{}).
		Owns(&appsv1.StatefulSet{}).
		Owns(&appsv1.Deployment{}).
		Owns(&corev1.Service{}).
		Owns(&corev1.Secret{}).
		Owns(&corev1.ConfigMap{}).
		Owns(&corev1.ServiceAccount{}).
		Owns(&rbacv1.Role{}).
		Owns(&rbacv1.RoleBinding{}).
		Watches(&corev1.Pod{}, toCluster, builder.WithPredicates(isMember)).
		Named("postgrescluster").
		Complete(r)
}

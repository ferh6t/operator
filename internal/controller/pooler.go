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
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net/netip"
	"strings"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	webappv1 "github.com/ferh6t/operator/api/v1"
	"github.com/ferh6t/operator/internal/patroni"
)

const (
	poolerPort      = 6432
	poolerNameValue = "pgbouncer"
	poolerConfigDir = "/etc/pgbouncer"
	poolerCondition = "PoolerReady"
)

func poolerName(pg *webappv1.PostgresCluster) string { return pg.Name + "-pooler" }

// poolerLabels select the PgBouncer pods. They must not match podLabels,
// which select the members.
func poolerLabels(pg *webappv1.PostgresCluster) map[string]string {
	return map[string]string{webappv1.PostgresClusterLabel: pg.Name, patroniNameLabel: poolerNameValue}
}

// reconcilePooler creates, updates or removes PgBouncer and reports it in the
// PoolerReady condition. A pooler problem does not make the database itself
// unavailable, so it does not stop the reconcile.
func (r *PostgresClusterReconciler) reconcilePooler(ctx context.Context, pg *webappv1.PostgresCluster, password string) {
	if pg.Spec.Pooler == nil {
		if err := r.deletePooler(ctx, pg); err != nil {
			logf.FromContext(ctx).Error(err, "Failed to delete pooler")
			setPGCondition(pg, poolerCondition, metav1.ConditionFalse, "DeleteFailed", err.Error())
			return
		}
		pg.Status.PoolerService = ""
		meta.RemoveStatusCondition(&pg.Status.Conditions, poolerCondition)
		return
	}
	pg.Status.PoolerService = poolerName(pg)
	deploy, err := r.ensurePooler(ctx, pg, password)
	if err != nil {
		logf.FromContext(ctx).Error(err, "Failed to reconcile pooler")
		setPGCondition(pg, poolerCondition, metav1.ConditionFalse, "PoolerError", err.Error())
		return
	}
	excluded, err := r.excludedPoolerPod(ctx, pg)
	if err != nil {
		logf.FromContext(ctx).Error(err, "Failed to list pooler Pods")
		setPGCondition(pg, poolerCondition, metav1.ConditionFalse, "PoolerError", err.Error())
		return
	}

	want, st := pg.Spec.Pooler.Replicas, deploy.Status
	msg := fmt.Sprintf("%d of %d PgBouncer pods ready", st.ReadyReplicas, want)
	switch {
	case excluded != "":
		setPGCondition(pg, poolerCondition, metav1.ConditionFalse, "SourceRangeExcluded",
			fmt.Sprintf("PostgreSQL rejects PgBouncer pod IP %s: add the cluster's pod CIDR to allowedSourceRanges", excluded))
	case st.ObservedGeneration == deploy.Generation && st.UpdatedReplicas == want && st.ReadyReplicas == want && st.Replicas == want:
		setPGCondition(pg, poolerCondition, metav1.ConditionTrue, "Ready", msg)
	default:
		setPGCondition(pg, poolerCondition, metav1.ConditionFalse, "PodsNotReady", msg)
	}
}

// ensurePooler creates or updates PgBouncer's config, Service and Deployment.
func (r *PostgresClusterReconciler) ensurePooler(ctx context.Context, pg *webappv1.PostgresCluster, password string) (*appsv1.Deployment, error) {
	files := poolerFiles(pg, password)
	secret := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: poolerName(pg), Namespace: pg.Namespace}}
	if err := r.createOrUpdate(ctx, pg, secret, func() error {
		secret.Labels = ownedLabels(pg)
		secret.Data = files
		return nil
	}); err != nil {
		return nil, err
	}
	svc := &corev1.Service{ObjectMeta: metav1.ObjectMeta{Name: poolerName(pg), Namespace: pg.Namespace}}
	if err := r.createOrUpdate(ctx, pg, svc, func() error {
		svc.Labels = ownedLabels(pg)
		svc.Spec.Selector = poolerLabels(pg)
		svc.Spec.Ports = []corev1.ServicePort{{
			Name: poolerNameValue, Port: poolerPort, Protocol: corev1.ProtocolTCP,
			TargetPort: intstr.FromString(poolerNameValue),
		}}
		return nil
	}); err != nil {
		return nil, err
	}
	deploy := &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: poolerName(pg), Namespace: pg.Namespace}}
	return deploy, r.createOrUpdate(ctx, pg, deploy, func() error {
		mutatePoolerDeployment(deploy, pg, r.image(pg), poolerHash(files))
		return nil
	})
}

// deletePooler removes what ensurePooler created, and nothing the cluster does
// not own.
func (r *PostgresClusterReconciler) deletePooler(ctx context.Context, pg *webappv1.PostgresCluster) error {
	om := metav1.ObjectMeta{Name: poolerName(pg), Namespace: pg.Namespace}
	for _, obj := range []client.Object{
		&appsv1.Deployment{ObjectMeta: om}, &corev1.Service{ObjectMeta: om}, &corev1.Secret{ObjectMeta: om},
	} {
		if err := r.Get(ctx, client.ObjectKeyFromObject(obj), obj); err != nil {
			if client.IgnoreNotFound(err) != nil {
				return err
			}
			continue
		}
		if !metav1.IsControlledBy(obj, pg) || !obj.GetDeletionTimestamp().IsZero() {
			continue
		}
		if err := r.Delete(ctx, obj, client.PropagationPolicy(metav1.DeletePropagationBackground)); client.IgnoreNotFound(err) != nil {
			return err
		}
		logf.FromContext(ctx).Info("Deleted pooler object", "kind", fmt.Sprintf("%T", obj), "name", obj.GetName())
	}
	return nil
}

// excludedPoolerPod returns the IP of a PgBouncer pod that allowedSourceRanges
// keeps out of PostgreSQL, or "".
func (r *PostgresClusterReconciler) excludedPoolerPod(ctx context.Context, pg *webappv1.PostgresCluster) (string, error) {
	if len(pg.Spec.AllowedSourceRanges) == 0 {
		return "", nil
	}
	pods := &corev1.PodList{}
	if err := r.List(ctx, pods, client.InNamespace(pg.Namespace), client.MatchingLabels(poolerLabels(pg))); err != nil {
		return "", err
	}
	for _, p := range pods.Items {
		if ip, err := netip.ParseAddr(p.Status.PodIP); err == nil && !inRanges(ip, pg.Spec.AllowedSourceRanges) {
			return p.Status.PodIP, nil
		}
	}
	return "", nil
}

func inRanges(ip netip.Addr, ranges []string) bool {
	for _, r := range ranges {
		if prefix, err := netip.ParsePrefix(r); err == nil && prefix.Contains(ip) {
			return true
		}
	}
	return false
}

// poolerFiles renders PgBouncer's config. It holds the superuser password,
// with which PgBouncer looks up the password of any other role, so it belongs
// in a Secret.
func poolerFiles(pg *webappv1.PostgresCluster, password string) map[string][]byte {
	p := pg.Spec.Pooler
	// Right after a failover the Service can still lead to the old primary.
	// A connection that lands on a replica closes itself, so the pool never
	// keeps a read-only connection.
	const connectQuery = "SELECT pg_catalog.pg_terminate_backend(pg_catalog.pg_backend_pid()) WHERE pg_catalog.pg_is_in_recovery()"
	ini := fmt.Sprintf(`[databases]
* = host=%[1]s.%[2]s.svc port=%[3]d connect_query='%[4]s'

[pgbouncer]
listen_addr = *
listen_port = %[5]d
unix_socket_dir = /tmp
auth_type = hba
auth_hba_file = %[7]s/hba.conf
auth_file = %[7]s/userlist.txt
auth_user = %[6]s
auth_dbname = postgres
admin_users = %[6]s
pool_mode = %[8]s
default_pool_size = %[9]d
max_client_conn = %[10]d
max_prepared_statements = 200
ignore_startup_parameters = extra_float_digits
server_login_retry = 1
tcp_keepalive = 1
tcp_keepidle = 10
tcp_keepintvl = 5
tcp_keepcnt = 3
tcp_user_timeout = 15000
log_connections = 0
log_disconnections = 0
`, primaryServiceName(pg), pg.Namespace, patroni.PostgresPort, connectQuery,
		poolerPort, patroni.SuperUser, poolerConfigDir, p.PoolMode, p.DefaultPoolSize, p.MaxClientConnections)

	// PostgreSQL only sees PgBouncer's address, so PgBouncer has to check the
	// client's.
	ranges := pg.Spec.AllowedSourceRanges
	if len(ranges) == 0 {
		ranges = []string{"0.0.0.0/0", "::/0"}
	}
	hba := []byte("local all all trust\n")
	for _, r := range ranges {
		hba = fmt.Appendf(hba, "host all all %s scram-sha-256\n", r)
	}
	return map[string][]byte{
		"pgbouncer.ini": []byte(ini),
		"hba.conf":      hba,
		"userlist.txt":  fmt.Appendf(nil, "\"%s\" \"%s\"\n", patroni.SuperUser, strings.ReplaceAll(password, `"`, `""`)),
	}
}

// poolerHash goes on the pod template, so a config change replaces the pods.
func poolerHash(files map[string][]byte) string {
	h := sha256.New()
	for _, name := range []string{"pgbouncer.ini", "hba.conf", "userlist.txt"} {
		_, _ = h.Write(files[name])
	}
	return hex.EncodeToString(h.Sum(nil)[:8])
}

// mutatePoolerDeployment sets the Deployment's spec, keeping fields Kubernetes
// defaulted so an unchanged spec does not cause an update.
func mutatePoolerDeployment(d *appsv1.Deployment, pg *webappv1.PostgresCluster, image, configHash string) {
	d.Labels = ownedLabels(pg)
	if d.CreationTimestamp.IsZero() {
		d.Spec.Selector = &metav1.LabelSelector{MatchLabels: poolerLabels(pg)}
	}
	d.Spec.Replicas = ptr.To(pg.Spec.Pooler.Replicas)
	// Start a new pod before stopping an old one.
	d.Spec.Strategy = appsv1.DeploymentStrategy{
		Type: appsv1.RollingUpdateDeploymentStrategyType,
		RollingUpdate: &appsv1.RollingUpdateDeployment{
			MaxUnavailable: ptr.To(intstr.FromInt32(0)), MaxSurge: ptr.To(intstr.FromInt32(1)),
		},
	}
	d.Spec.Template.Labels = poolerLabels(pg)
	if d.Spec.Template.Annotations == nil {
		d.Spec.Template.Annotations = map[string]string{}
	}
	d.Spec.Template.Annotations[configHashAnnotation] = configHash

	spec := &d.Spec.Template.Spec
	spec.AutomountServiceAccountToken = ptr.To(false)
	spec.EnableServiceLinks = ptr.To(false)
	// On SIGTERM PgBouncer refuses new clients and waits for the others to
	// leave. Whoever is left after this is disconnected.
	spec.TerminationGracePeriodSeconds = ptr.To[int64](60)
	spec.SecurityContext = &corev1.PodSecurityContext{
		RunAsUser:    ptr.To[int64](postgresUID),
		RunAsGroup:   ptr.To[int64](postgresUID),
		FSGroup:      ptr.To[int64](postgresUID),
		RunAsNonRoot: ptr.To(true),
	}
	spec.Affinity = spreadOverNodes(poolerLabels(pg))
	spec.Volumes = []corev1.Volume{{
		Name: "config",
		VolumeSource: corev1.VolumeSource{Secret: &corev1.SecretVolumeSource{
			SecretName: poolerName(pg), DefaultMode: ptr.To[int32](0o440),
		}},
	}}

	c := corev1.Container{}
	if len(spec.Containers) > 0 {
		c = spec.Containers[0]
	}
	c.Name = poolerNameValue
	c.Image = image
	c.Command = []string{"pgbouncer", poolerConfigDir + "/pgbouncer.ini"}
	c.Ports = []corev1.ContainerPort{{Name: poolerNameValue, ContainerPort: poolerPort, Protocol: corev1.ProtocolTCP}}
	c.Resources = pg.Spec.Pooler.Resources
	c.VolumeMounts = []corev1.VolumeMount{{Name: "config", MountPath: poolerConfigDir, ReadOnly: true}}
	c.ReadinessProbe = mergeProbe(c.ReadinessProbe, &corev1.Probe{
		ProbeHandler:     corev1.ProbeHandler{TCPSocket: &corev1.TCPSocketAction{Port: intstr.FromString(poolerNameValue)}},
		PeriodSeconds:    5,
		TimeoutSeconds:   3,
		FailureThreshold: 3,
	})
	// Give the Service time to stop sending clients here before PgBouncer
	// refuses them.
	c.Lifecycle = &corev1.Lifecycle{PreStop: &corev1.LifecycleHandler{
		Exec: &corev1.ExecAction{Command: []string{"sleep", "5"}},
	}}
	c.SecurityContext = &corev1.SecurityContext{
		AllowPrivilegeEscalation: ptr.To(false),
		Capabilities:             &corev1.Capabilities{Drop: []corev1.Capability{"ALL"}},
	}
	spec.Containers = []corev1.Container{c}
}

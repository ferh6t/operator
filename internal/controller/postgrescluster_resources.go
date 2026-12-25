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
	"fmt"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/utils/ptr"

	webappv1 "github.com/ferh6t/operator/api/v1"
	"github.com/ferh6t/operator/internal/patroni"
)

// patroniNameLabel marks the pods, and the ConfigMaps Patroni creates for
// them. Together with the cluster label it selects one cluster's members.
const (
	patroniNameLabel = "app.kubernetes.io/name"
	patroniNameValue = "postgrescluster"
)

// configHashAnnotation on the pod template restarts the pods when Patroni's
// config changes.
const configHashAnnotation = "webapp.ferh6t.github.io/config-hash"

// postgresUID is the postgres user in the official PostgreSQL images.
const postgresUID = 999

// Volume names in the pod.
const (
	dataVolume   = "data"
	configVolume = "patroni-config"
)

func credentialsName(pg *webappv1.PostgresCluster) string     { return pg.Name + "-credentials" }
func configName(pg *webappv1.PostgresCluster) string          { return pg.Name + "-patroni" }
func primaryServiceName(pg *webappv1.PostgresCluster) string  { return pg.Name + "-primary" }
func replicasServiceName(pg *webappv1.PostgresCluster) string { return pg.Name + "-replicas" }
func headlessServiceName(pg *webappv1.PostgresCluster) string { return pg.Name + "-pods" }

// ownedLabels go on every object the operator creates for a cluster.
func ownedLabels(pg *webappv1.PostgresCluster) map[string]string {
	return map[string]string{webappv1.PostgresClusterLabel: pg.Name}
}

// podLabels select the cluster's pods. Patroni puts the same labels on the
// ConfigMaps it creates.
func podLabels(pg *webappv1.PostgresCluster) map[string]string {
	return map[string]string{webappv1.PostgresClusterLabel: pg.Name, patroniNameLabel: patroniNameValue}
}

// roleSelector selects the cluster's pods with the given Patroni role.
func roleSelector(pg *webappv1.PostgresCluster, role string) map[string]string {
	s := podLabels(pg)
	s[webappv1.RoleLabel] = role
	return s
}

// patroniRules let Patroni keep its leader lock and config in ConfigMaps and
// label the pods with their role.
func patroniRules() []rbacv1.PolicyRule {
	return []rbacv1.PolicyRule{
		{
			APIGroups: []string{""},
			Resources: []string{"configmaps"},
			Verbs:     []string{"get", "list", "watch", "create", "update", "patch", "delete", "deletecollection"},
		},
		{
			APIGroups: []string{""},
			Resources: []string{"pods"},
			Verbs:     []string{"get", "list", "watch", "update", "patch"},
		},
	}
}

// desiredServices returns the Services of a cluster: one that follows the
// primary, one for the replicas, and a headless one that gives each pod a
// stable DNS name.
func desiredServices(pg *webappv1.PostgresCluster) []corev1.Service {
	pgPort := corev1.ServicePort{
		Name: "postgresql", Port: patroni.PostgresPort, Protocol: corev1.ProtocolTCP,
		TargetPort: intstr.FromString("postgresql"),
	}
	apiPort := corev1.ServicePort{
		Name: "patroni", Port: patroni.APIPort, Protocol: corev1.ProtocolTCP,
		TargetPort: intstr.FromString("patroni"),
	}
	return []corev1.Service{
		{
			ObjectMeta: metav1.ObjectMeta{Name: primaryServiceName(pg)},
			Spec: corev1.ServiceSpec{
				Selector: roleSelector(pg, webappv1.RolePrimary),
				Ports:    []corev1.ServicePort{pgPort},
			},
		},
		{
			ObjectMeta: metav1.ObjectMeta{Name: replicasServiceName(pg)},
			Spec: corev1.ServiceSpec{
				Selector: roleSelector(pg, webappv1.RoleReplica),
				Ports:    []corev1.ServicePort{pgPort},
			},
		},
		{
			ObjectMeta: metav1.ObjectMeta{Name: headlessServiceName(pg)},
			Spec: corev1.ServiceSpec{
				ClusterIP:                corev1.ClusterIPNone,
				Selector:                 podLabels(pg),
				Ports:                    []corev1.ServicePort{pgPort, apiPort},
				PublishNotReadyAddresses: true,
			},
		},
	}
}

// mutateStatefulSet sets the StatefulSet's spec. Fields Kubernetes does not
// allow to change are only set when it is created.
func mutateStatefulSet(sts *appsv1.StatefulSet, pg *webappv1.PostgresCluster, image string, replicas int32, configHash string) {
	sts.Labels = ownedLabels(pg)
	if sts.CreationTimestamp.IsZero() {
		sts.Spec.Selector = &metav1.LabelSelector{MatchLabels: podLabels(pg)}
		sts.Spec.ServiceName = headlessServiceName(pg)
		// Patroni decides who initializes the cluster, so the pods can start
		// together, and a stuck pod does not block scaling.
		sts.Spec.PodManagementPolicy = appsv1.ParallelPodManagement
		sts.Spec.VolumeClaimTemplates = []corev1.PersistentVolumeClaim{dataClaim(pg)}
	}
	sts.Spec.Replicas = ptr.To(replicas)
	// A removed member's volume goes with it; a new member is cloned from the
	// primary.
	sts.Spec.PersistentVolumeClaimRetentionPolicy = &appsv1.StatefulSetPersistentVolumeClaimRetentionPolicy{
		WhenDeleted: appsv1.DeletePersistentVolumeClaimRetentionPolicyType,
		WhenScaled:  appsv1.DeletePersistentVolumeClaimRetentionPolicyType,
	}
	sts.Spec.Template.Labels = podLabels(pg)
	if sts.Spec.Template.Annotations == nil {
		sts.Spec.Template.Annotations = map[string]string{}
	}
	sts.Spec.Template.Annotations[configHashAnnotation] = configHash
	sts.Spec.Template.Spec = podSpec(pg, image, sts.Spec.Template.Spec)
}

// dataClaim is the volume claim template of every member.
func dataClaim(pg *webappv1.PostgresCluster) corev1.PersistentVolumeClaim {
	return corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: dataVolume, Labels: podLabels(pg)},
		Spec: corev1.PersistentVolumeClaimSpec{
			AccessModes:      []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
			StorageClassName: pg.Spec.Storage.StorageClassName,
			Resources: corev1.VolumeResourceRequirements{
				Requests: corev1.ResourceList{corev1.ResourceStorage: storageSize(pg)},
			},
		},
	}
}

// storageSize is spec.storage.size, or 1Gi when the API server did not
// default it.
func storageSize(pg *webappv1.PostgresCluster) resource.Quantity {
	if s := pg.Spec.Storage.Size; s != nil && !s.IsZero() {
		return *s
	}
	return resource.MustParse("1Gi")
}

// podSpec returns the pod spec, keeping fields Kubernetes defaulted on the
// existing one so an unchanged spec does not cause an update.
func podSpec(pg *webappv1.PostgresCluster, image string, existing corev1.PodSpec) corev1.PodSpec {
	spec := existing
	spec.ServiceAccountName = pg.Name
	spec.EnableServiceLinks = ptr.To(false)
	spec.TerminationGracePeriodSeconds = ptr.To[int64](30)
	// FSGroup makes a fresh volume writable for postgres. Changing it only
	// when the volume root is wrong keeps Kubernetes from adding group
	// permissions to the data directory on every restart, which PostgreSQL
	// refuses.
	spec.SecurityContext = &corev1.PodSecurityContext{
		RunAsUser:           ptr.To[int64](postgresUID),
		RunAsGroup:          ptr.To[int64](postgresUID),
		FSGroup:             ptr.To[int64](postgresUID),
		FSGroupChangePolicy: ptr.To(corev1.FSGroupChangeOnRootMismatch),
		RunAsNonRoot:        ptr.To(true),
	}
	// Spread the members over nodes when there are enough.
	spec.Affinity = spreadOverNodes(podLabels(pg))
	spec.Volumes = []corev1.Volume{{
		Name: configVolume,
		VolumeSource: corev1.VolumeSource{ConfigMap: &corev1.ConfigMapVolumeSource{
			LocalObjectReference: corev1.LocalObjectReference{Name: configName(pg)},
		}},
	}}

	var old *corev1.Container
	if len(existing.Containers) > 0 {
		old = &existing.Containers[0]
	}
	spec.Containers = []corev1.Container{postgresContainer(pg, image, old)}
	return spec
}

// spreadOverNodes prefers a different node for each pod with these labels.
func spreadOverNodes(podLabels map[string]string) *corev1.Affinity {
	return &corev1.Affinity{PodAntiAffinity: &corev1.PodAntiAffinity{
		PreferredDuringSchedulingIgnoredDuringExecution: []corev1.WeightedPodAffinityTerm{{
			Weight: 100,
			PodAffinityTerm: corev1.PodAffinityTerm{
				TopologyKey:   corev1.LabelHostname,
				LabelSelector: &metav1.LabelSelector{MatchLabels: podLabels},
			},
		}},
	}}
}

// postgresContainer runs Patroni, which runs PostgreSQL.
func postgresContainer(pg *webappv1.PostgresCluster, image string, existing *corev1.Container) corev1.Container {
	c := corev1.Container{}
	if existing != nil {
		c = *existing
	}
	c.Name = "postgres"
	c.Image = image
	// PostgreSQL only starts on a data directory no one else can write to,
	// whatever the volume plugin did to it. exec keeps Patroni as PID 1, where
	// it forwards signals to PostgreSQL and reaps processes.
	c.Command = []string{"/bin/sh", "-c", fmt.Sprintf("[ ! -d %[1]s ] || chmod 0700 %[1]s; exec patroni %[2]s/%[3]s",
		patroni.DataDir, patroni.ConfigDir, patroni.ConfigFile)}
	c.Ports = []corev1.ContainerPort{
		{Name: "postgresql", ContainerPort: patroni.PostgresPort, Protocol: corev1.ProtocolTCP},
		{Name: "patroni", ContainerPort: patroni.APIPort, Protocol: corev1.ProtocolTCP},
	}
	c.Env = patroniEnv(pg)
	c.Resources = pg.Spec.Resources
	c.VolumeMounts = []corev1.VolumeMount{
		{Name: dataVolume, MountPath: patroni.DataMount},
		{Name: configVolume, MountPath: patroni.ConfigDir, ReadOnly: true},
	}
	// Ready means PostgreSQL runs: as the primary, or as a replica.
	c.ReadinessProbe = mergeProbe(c.ReadinessProbe, &corev1.Probe{
		ProbeHandler:     corev1.ProbeHandler{HTTPGet: &corev1.HTTPGetAction{Path: "/readiness", Port: intstr.FromString("patroni")}},
		PeriodSeconds:    5,
		TimeoutSeconds:   3,
		FailureThreshold: 3,
	})
	// Live means Patroni's loop runs. It restarts PostgreSQL itself.
	c.LivenessProbe = mergeProbe(c.LivenessProbe, &corev1.Probe{
		ProbeHandler:        corev1.ProbeHandler{HTTPGet: &corev1.HTTPGetAction{Path: "/liveness", Port: intstr.FromString("patroni")}},
		InitialDelaySeconds: 30,
		PeriodSeconds:       10,
		TimeoutSeconds:      5,
		FailureThreshold:    6,
	})
	c.SecurityContext = &corev1.SecurityContext{AllowPrivilegeEscalation: ptr.To(false)}
	return c
}

// mergeProbe returns want, keeping SuccessThreshold and the HTTP scheme that
// Kubernetes defaults on an existing probe.
func mergeProbe(existing, want *corev1.Probe) *corev1.Probe {
	if existing != nil {
		want.SuccessThreshold = existing.SuccessThreshold
		if existing.HTTPGet != nil && want.HTTPGet != nil {
			want.HTTPGet.Scheme = existing.HTTPGet.Scheme
		}
	}
	return want
}

// patroniEnv holds what differs per pod, and the passwords. Patroni reads
// PATRONI_* variables on top of its config file.
func patroniEnv(pg *webappv1.PostgresCluster) []corev1.EnvVar {
	field := func(name, path string) corev1.EnvVar {
		return corev1.EnvVar{Name: name, ValueFrom: &corev1.EnvVarSource{FieldRef: &corev1.ObjectFieldSelector{FieldPath: path}}}
	}
	secret := func(name, key string) corev1.EnvVar {
		return corev1.EnvVar{Name: name, ValueFrom: &corev1.EnvVarSource{SecretKeyRef: &corev1.SecretKeySelector{
			LocalObjectReference: corev1.LocalObjectReference{Name: credentialsName(pg)}, Key: key,
		}}}
	}
	env := []corev1.EnvVar{
		field("PATRONI_NAME", "metadata.name"),
		field("PATRONI_KUBERNETES_NAMESPACE", "metadata.namespace"),
		field("PATRONI_KUBERNETES_POD_IP", "status.podIP"),
		{Name: "PATRONI_POSTGRESQL_CONNECT_ADDRESS", Value: fmt.Sprintf("$(PATRONI_KUBERNETES_POD_IP):%d", patroni.PostgresPort)},
		{Name: "PATRONI_RESTAPI_CONNECT_ADDRESS", Value: fmt.Sprintf("$(PATRONI_KUBERNETES_POD_IP):%d", patroni.APIPort)},
		{Name: "PATRONI_SUPERUSER_USERNAME", Value: patroni.SuperUser},
		secret("PATRONI_SUPERUSER_PASSWORD", credPasswordKey),
		{Name: "PATRONI_REPLICATION_USERNAME", Value: patroni.ReplicationUser},
		secret("PATRONI_REPLICATION_PASSWORD", credReplicationKey),
		{Name: "PATRONI_RESTAPI_USERNAME", Value: patroni.APIUser},
		secret("PATRONI_RESTAPI_PASSWORD", credPatroniKey),
	}
	return env
}

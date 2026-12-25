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

package v1

import (
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

// Labels the operator and Patroni put on a cluster's pods and objects.
const (
	// PostgresClusterLabel holds the PostgresCluster name. Patroni uses it as
	// its scope label to find the members of one cluster.
	PostgresClusterLabel = "webapp.ferh6t.github.io/postgrescluster"
	// RoleLabel is set by Patroni on every pod: RolePrimary or RoleReplica.
	RoleLabel = "webapp.ferh6t.github.io/role"
	// RolePrimary marks the pod that accepts writes.
	RolePrimary = "primary"
	// RoleReplica marks a pod that streams from the primary.
	RoleReplica = "replica"
)

// Phases reported in PostgresCluster status.phase.
const (
	PostgresPhaseCreating = "Creating"
	PostgresPhaseRunning  = "Running"
	PostgresPhaseScaling  = "Scaling"
	PostgresPhaseDegraded = "Degraded"
)

// PostgresStorage describes the volume of every member.
type PostgresStorage struct {
	// size of each member's volume.
	// +optional
	// +kubebuilder:default="1Gi"
	Size *resource.Quantity `json:"size,omitempty"`

	// storageClassName of the volumes. Uses the cluster default when empty.
	// +optional
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="storageClassName is immutable"
	StorageClassName *string `json:"storageClassName,omitempty"`
}

// PostgresPooler configures PgBouncer in front of the primary.
type PostgresPooler struct {
	// replicas is the number of PgBouncer pods.
	// +optional
	// +kubebuilder:default=2
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=16
	Replicas int32 `json:"replicas,omitempty"`

	// poolMode says when a PostgreSQL connection goes back to the pool: after
	// every transaction, or when the client disconnects (session). Transaction
	// pooling does not support session features such as SET, LISTEN, temporary
	// tables and session advisory locks.
	// +optional
	// +kubebuilder:default=transaction
	// +kubebuilder:validation:Enum=transaction;session
	PoolMode string `json:"poolMode,omitempty"`

	// defaultPoolSize is the number of PostgreSQL connections each PgBouncer
	// pod may open per user and database. Keep the total over all pods, users
	// and databases below max_connections.
	// +optional
	// +kubebuilder:default=20
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=10000
	DefaultPoolSize int32 `json:"defaultPoolSize,omitempty"`

	// maxClientConnections is the number of clients each PgBouncer pod accepts.
	// +optional
	// +kubebuilder:default=1000
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=50000
	MaxClientConnections int32 `json:"maxClientConnections,omitempty"`

	// resources of the PgBouncer container.
	// +optional
	Resources corev1.ResourceRequirements `json:"resources,omitempty"`
}

// PostgresClusterSpec defines a highly available PostgreSQL cluster running
// in pods. Every pod runs Patroni and PostgreSQL; Patroni uses the
// Kubernetes API to elect the primary, and the others stream from it.
type PostgresClusterSpec struct {
	// replicas is the number of pods (cluster members). Scale with
	// `kubectl scale postgrescluster <name> --replicas=N`. When scaling down
	// would remove the primary, the primary moves to a remaining member first.
	// +optional
	// +kubebuilder:default=3
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=16
	Replicas int32 `json:"replicas,omitempty"`

	// maxConnections sets PostgreSQL max_connections per member. Changes require
	// a PostgreSQL restart. Omit to leave the Patroni setting unmanaged.
	// +optional
	// +kubebuilder:validation:Minimum=25
	// +kubebuilder:validation:Maximum=10000
	MaxConnections *int32 `json:"maxConnections,omitempty"`

	// postgresVersion is the PostgreSQL major version.
	// +optional
	// +kubebuilder:default="16"
	// +kubebuilder:validation:Enum="14";"15";"16";"17"
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="postgresVersion is immutable"
	PostgresVersion string `json:"postgresVersion,omitempty"`

	// image runs Patroni and PostgreSQL. Defaults to the operator's
	// --postgres-image flag with postgresVersion as the tag, e.g.
	// operator-postgres:16. Build it with `make db-image`.
	// +optional
	Image string `json:"image,omitempty"`

	// storage of each member.
	// +optional
	// +kubebuilder:default={}
	Storage PostgresStorage `json:"storage,omitempty"`

	// resources of the PostgreSQL container.
	// +optional
	Resources corev1.ResourceRequirements `json:"resources,omitempty"`

	// allowedSourceRanges are the CIDRs allowed to connect to PostgreSQL with
	// a password. Defaults to everywhere, since PostgreSQL is only reachable
	// inside the Kubernetes cluster unless you expose it.
	// +optional
	// +listType=set
	// +kubebuilder:validation:MaxItems=32
	// +kubebuilder:validation:items:MaxLength=43
	// +kubebuilder:validation:items:XValidation:rule="isCIDR(self)",message="must be a CIDR, e.g. 10.0.0.0/8"
	AllowedSourceRanges []string `json:"allowedSourceRanges,omitempty"`

	// pooler runs PgBouncer in front of the primary, reachable through the
	// Service <name>-pooler on port 6432. Omit it to run without a pooler. The
	// pods use the cluster's image, which must contain pgbouncer. With
	// allowedSourceRanges set, the ranges must include the pooler's pods.
	// +optional
	Pooler *PostgresPooler `json:"pooler,omitempty"`
}

// PostgresMember is one pod of the cluster, as reported by Patroni.
type PostgresMember struct {
	// name of the pod.
	// +required
	Name string `json:"name"`

	// role reported by Patroni: primary or replica.
	// +optional
	Role string `json:"role,omitempty"`

	// state reported by Patroni: running, streaming, starting, stopped, ...
	// +optional
	State string `json:"state,omitempty"`

	// ready is whether the pod passes its readiness probe.
	// +optional
	Ready bool `json:"ready"`

	// podIP of the pod.
	// +optional
	PodIP string `json:"podIP,omitempty"`

	// node the pod runs on.
	// +optional
	Node string `json:"node,omitempty"`

	// lagBytes is how far the member's WAL position is behind the primary's.
	// Empty for the primary and while unknown.
	// +optional
	LagBytes *int64 `json:"lagBytes,omitempty"`

	// timeline is the PostgreSQL timeline. It goes up by one on every failover.
	// +optional
	Timeline int64 `json:"timeline,omitempty"`
}

// PostgresClusterStatus defines the observed state of PostgresCluster.
type PostgresClusterStatus struct {
	// phase is a short summary: Creating, Running, Scaling or Degraded.
	// +optional
	Phase string `json:"phase,omitempty"`

	// primary is the name of the pod that currently accepts writes.
	// +optional
	Primary string `json:"primary,omitempty"`

	// readyMembers is the number of healthy members: the primary, and the
	// replicas streaming from it. A replica that runs but does not stream yet
	// is not counted, since it would miss writes if it took over.
	// +optional
	ReadyMembers int32 `json:"readyMembers"`

	// runningReplicas is spec.replicas the last time every member was ready.
	// While it differs from spec.replicas the cluster is scaling.
	// +optional
	RunningReplicas int32 `json:"runningReplicas,omitempty"`

	// selector is the label selector of the pods, for the scale subresource.
	// +optional
	Selector string `json:"selector,omitempty"`

	// members of the cluster.
	// +optional
	// +listType=map
	// +listMapKey=name
	Members []PostgresMember `json:"members,omitempty"`

	// credentialsSecret is the Secret holding the passwords (keys: username,
	// password, replication-password, patroni-password).
	// +optional
	CredentialsSecret string `json:"credentialsSecret,omitempty"`

	// primaryService is the Service that always points at the primary.
	// +optional
	PrimaryService string `json:"primaryService,omitempty"`

	// replicasService is the Service that points at the ready replicas.
	// +optional
	ReplicasService string `json:"replicasService,omitempty"`

	// poolerService is the Service of PgBouncer. Empty without a pooler.
	// +optional
	PoolerService string `json:"poolerService,omitempty"`

	// observedGeneration is the most recent generation the controller acted on.
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`

	// conditions represent the current state of the PostgresCluster.
	// Types: "Available", "Progressing", "Degraded", "Initialized"
	// (True once every member has been running), and "PoolerReady" (only with
	// spec.pooler).
	// +listType=map
	// +listMapKey=type
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:subresource:scale:specpath=.spec.replicas,statuspath=.status.readyMembers,selectorpath=.status.selector
// +kubebuilder:resource:scope=Namespaced,shortName=pgc
// +kubebuilder:printcolumn:name="Members",type=integer,JSONPath=`.spec.replicas`
// +kubebuilder:printcolumn:name="Ready",type=integer,JSONPath=`.status.readyMembers`
// +kubebuilder:printcolumn:name="Primary",type=string,JSONPath=`.status.primary`
// +kubebuilder:printcolumn:name="Version",type=string,JSONPath=`.spec.postgresVersion`
// +kubebuilder:printcolumn:name="Phase",type=string,JSONPath=`.status.phase`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`

// PostgresCluster runs a Patroni-managed PostgreSQL cluster in pods.
type PostgresCluster struct {
	metav1.TypeMeta `json:",inline"`

	// metadata is a standard object metadata
	// +optional
	metav1.ObjectMeta `json:"metadata,omitzero"`

	// spec defines the desired state of PostgresCluster
	// +required
	Spec PostgresClusterSpec `json:"spec"`

	// status defines the observed state of PostgresCluster
	// +optional
	Status PostgresClusterStatus `json:"status,omitzero"`
}

// +kubebuilder:object:root=true

// PostgresClusterList contains a list of PostgresCluster
type PostgresClusterList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitzero"`
	Items           []PostgresCluster `json:"items"`
}

func init() {
	SchemeBuilder.Register(func(s *runtime.Scheme) error {
		s.AddKnownTypes(SchemeGroupVersion, &PostgresCluster{}, &PostgresClusterList{})
		return nil
	})
}

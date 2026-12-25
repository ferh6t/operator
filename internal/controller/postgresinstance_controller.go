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
	"fmt"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	webappv1 "github.com/ferh6t/operator/api/v1"
)

// PostgresInstanceReconciler reconciles a PostgresInstance object
type PostgresInstanceReconciler struct {
	client.Client
	Scheme *runtime.Scheme
}

// +kubebuilder:rbac:groups=webapp.ferh6t.github.io,resources=postgresinstances,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=webapp.ferh6t.github.io,resources=postgresinstances/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=webapp.ferh6t.github.io,resources=postgresinstances/finalizers,verbs=update

// +kubebuilder:rbac:groups="",resources=pods,verbs=get;list;watch;create;delete;update;patch
// +kubebuilder:rbac:groups="",resources=persistentvolumeclaims,verbs=get;list;watch;create;delete

// Reconcile keeps the same Pod identity and data claim across restarts.
func (r *PostgresInstanceReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	i := &webappv1.PostgresInstance{}
	if err := r.Get(ctx, req.NamespacedName, i); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if !i.DeletionTimestamp.IsZero() {
		return ctrl.Result{}, nil
	}
	pg := &webappv1.PostgresCluster{}
	if err := r.Get(ctx, client.ObjectKey{Namespace: i.Namespace, Name: i.Spec.ClusterName}, pg); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if !metav1.IsControlledBy(i, pg) || !pg.DeletionTimestamp.IsZero() {
		return ctrl.Result{}, nil
	}
	before := i.DeepCopy()
	i.Status.Member = nil
	err := r.ensureMember(ctx, pg, i)
	cond := metav1.Condition{Type: "Ready", Status: metav1.ConditionFalse, Reason: "WaitingForPod", Message: "Waiting for a healthy PostgreSQL member", ObservedGeneration: i.Generation}
	if err != nil {
		cond.Reason = "ReconcileError"
		cond.Message = err.Error()
	} else if i.Status.Member != nil && memberHealthy(i.Status.Member, pg.Status.Primary) {
		cond.Status = metav1.ConditionTrue
		cond.Reason = "MemberReady"
		cond.Message = "PostgreSQL member is ready"
	}
	meta.SetStatusCondition(&i.Status.Conditions, cond)
	if !equality.Semantic.DeepEqual(before.Status, i.Status) {
		if updateErr := r.Status().Update(ctx, i); updateErr != nil {
			return ctrl.Result{}, client.IgnoreNotFound(updateErr)
		}
	}
	return ctrl.Result{}, err
}

func (r *PostgresInstanceReconciler) ensureMember(ctx context.Context, pg *webappv1.PostgresCluster, i *webappv1.PostgresInstance) error {
	claim := dataClaim(pg)
	claim.Namespace = i.Namespace
	claim.Name = dataVolume + "-" + i.Name
	key := client.ObjectKeyFromObject(i)
	pod := &corev1.Pod{}
	err := r.Get(ctx, key, pod)
	missing := apierrors.IsNotFound(err)
	if err != nil && !missing {
		return err
	}
	if !missing && !metav1.IsControlledBy(pod, i) {
		return fmt.Errorf("pod %s belongs to another owner", i.Name)
	}
	if err := r.Get(ctx, client.ObjectKeyFromObject(&claim), &claim); apierrors.IsNotFound(err) {
		if !missing {
			return fmt.Errorf("missing data claim for existing Pod %s", i.Name)
		}
		if err := controllerutil.SetControllerReference(i, &claim, r.Scheme); err != nil {
			return err
		}
		if err := r.Create(ctx, &claim); err != nil {
			return err
		}
	} else if err != nil {
		return err
	}
	if !metav1.IsControlledBy(&claim, i) || !claim.DeletionTimestamp.IsZero() {
		return fmt.Errorf("data claim %s is unavailable or belongs to another owner", claim.Name)
	}
	if missing {
		pod.ObjectMeta = metav1.ObjectMeta{Name: i.Name, Namespace: i.Namespace, Labels: podLabels(pg), Annotations: map[string]string{configHashAnnotation: i.Spec.ConfigHash}}
		pod.Spec = podSpec(pg, i.Spec.Image)
		pod.Spec.Hostname = i.Name
		pod.Spec.Subdomain = headlessServiceName(pg)
		pod.Spec.Volumes = append(pod.Spec.Volumes, corev1.Volume{Name: dataVolume, VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: claim.Name}}})
		if err := controllerutil.SetControllerReference(i, pod, r.Scheme); err != nil {
			return err
		}
		return r.Create(ctx, pod)
	}
	if !pod.DeletionTimestamp.IsZero() {
		return nil
	}
	if pod.Status.Phase == corev1.PodFailed || pod.Status.Phase == corev1.PodSucceeded || !matchesInstance(pod, i.Spec) {
		return client.IgnoreNotFound(r.Delete(ctx, pod, client.Preconditions{UID: &pod.UID}))
	}
	pods, err := listPods(ctx, r.Client, pg)
	if err != nil {
		return err
	}
	applyMembers(pg, pods)
	for j := range pg.Status.Members {
		if pg.Status.Members[j].Name == i.Name {
			i.Status.Member = &pg.Status.Members[j]
			break
		}
	}
	return nil
}

func matchesInstance(pod *corev1.Pod, spec webappv1.PostgresInstanceSpec) bool {
	for _, container := range pod.Spec.Containers {
		if container.Name == "postgres" {
			return pod.Annotations[configHashAnnotation] == spec.ConfigHash && container.Image == spec.Image
		}
	}
	return false
}

// SetupWithManager sets up the controller with the Manager.
func (r *PostgresInstanceReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&webappv1.PostgresInstance{}).
		Owns(&corev1.Pod{}).
		Owns(&corev1.PersistentVolumeClaim{}).
		Named("postgresinstance").
		Complete(r)
}

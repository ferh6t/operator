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
	webappv1 "github.com/ferh6t/operator/api/v1"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

func verifyPodRecovery(i webappv1.PostgresInstance, p *corev1.Pod, reconcileInstance func(string) *corev1.Pod) {
	claim := &corev1.PersistentVolumeClaim{}
	key := client.ObjectKey{Namespace: i.Namespace, Name: "data-" + i.Name}
	Expect(k8sClient.Get(ctx, key, claim)).To(Succeed())
	Expect(metav1.IsControlledBy(claim, &i)).To(BeTrue())
	Expect(claim.Spec.Resources.Requests.Storage().String()).To(Equal("1Gi"))
	uid := claim.UID
	Expect(reconcileInstance(i.Name).UID).To(Equal(p.UID))
	Expect(k8sClient.Delete(ctx, p, client.GracePeriodSeconds(0))).To(Succeed())
	replacement := reconcileInstance(i.Name)
	Expect(replacement.UID).NotTo(Equal(p.UID))
	Expect(replacement.Spec.Volumes[1].PersistentVolumeClaim.ClaimName).To(Equal(key.Name))
	Expect(k8sClient.Get(ctx, key, claim)).To(Succeed())
	Expect(claim.UID).To(Equal(uid))
}

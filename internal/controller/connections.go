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
	"strconv"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	webappv1 "github.com/ferh6t/operator/api/v1"
	"github.com/ferh6t/operator/internal/patroni"
)

const restartCondition = "ConnectionRestartPending"

func (r *PostgresClusterReconciler) reconcileConnections(ctx context.Context, pg *webappv1.PostgresCluster, sts *appsv1.StatefulSet, password string) (string, error) {
	pc := r.patroniClient()
	for _, m := range pg.Status.Members {
		if m.Name == pg.Status.Primary && m.Ready && m.PodIP != "" {
			if err := pc.EnsureMaxConnections(ctx, m.PodIP, password, *pg.Spec.MaxConnections); err != nil {
				return "", err
			}
		}
	}
	if pg.Status.Primary == "" || len(pg.Status.Members) != int(pg.Spec.Replicas) ||
		pg.Status.ReadyMembers != pg.Spec.Replicas || sts.Status.ReadyReplicas != pg.Spec.Replicas ||
		sts.Status.ObservedGeneration != sts.Generation || sts.Status.CurrentRevision != sts.Status.UpdateRevision {
		return "", nil
	}
	target, err := nextRestart(ctx, pc, pg)
	if err != nil || target == nil {
		return "", err
	}
	return r.restartWhenStable(ctx, pg, target, password)
}

// A standby must support at least the primary's max_connections. Raise
// standbys first, then change the primary, then lower remaining standbys.
func nextRestart(ctx context.Context, pc patroni.Client, pg *webappv1.PostgresCluster) (*webappv1.PostgresMember, error) {
	var next *webappv1.PostgresMember
	best := 3
	for i := range pg.Status.Members {
		m := &pg.Status.Members[i]
		if m.PodIP == "" || !memberHealthy(m, pg.Status.Primary) {
			return nil, nil
		}
		live, err := pc.Inspect(ctx, m.PodIP)
		if err != nil {
			return nil, fmt.Errorf("inspect %s: %w", m.Name, err)
		}
		primary := m.Name == pg.Status.Primary
		if live.Patroni.Scope != pg.Name || live.Patroni.Name != m.Name || live.State != "running" || live.Paused ||
			time.Since(time.Unix(live.LastSeen, 0)) > 30*time.Second ||
			(primary && live.Role != webappv1.RolePrimary) ||
			(!primary && (live.Role != webappv1.RoleReplica || live.ReplicationState != "streaming")) {
			return nil, nil
		}
		change, ok := live.Reasons["max_connections"]
		if !ok {
			continue
		}
		old, err := strconv.Atoi(change.Old)
		limit := int(*pg.Spec.MaxConnections)
		if !live.Pending || err != nil || old <= 0 || old == limit || change.New != strconv.Itoa(limit) {
			return nil, nil
		}
		rank := 2
		if primary {
			rank = 1
		} else if old < limit {
			rank = 0
		}
		if rank < best {
			next, best = m, rank
		}
	}
	return next, nil
}

// Require the same candidate across two Patroni polling intervals. Persist
// the observation so repeated watch events cannot accelerate the rollout.
func (r *PostgresClusterReconciler) restartWhenStable(ctx context.Context, pg *webappv1.PostgresCluster, m *webappv1.PostgresMember, password string) (string, error) {
	role := webappv1.RoleReplica
	if m.Name == pg.Status.Primary {
		role = webappv1.RolePrimary
	}
	msg := fmt.Sprintf("Waiting to restart %s (%s) for max_connections=%d", m.Name, role, *pg.Spec.MaxConnections)
	prev := meta.FindStatusCondition(pg.Status.Conditions, restartCondition)
	if prev == nil || prev.ObservedGeneration != pg.Generation || prev.Message != msg {
		meta.RemoveStatusCondition(&pg.Status.Conditions, restartCondition)
		setPGCondition(pg, restartCondition, metav1.ConditionTrue, "WaitingForPatroni", msg)
		return msg, nil
	}
	if time.Since(prev.LastTransitionTime.Time) < 20*time.Second {
		return msg, nil
	}
	latest := &webappv1.PostgresCluster{}
	if err := r.Get(ctx, client.ObjectKeyFromObject(pg), latest); err != nil {
		return "", err
	}
	if latest.UID != pg.UID || latest.Generation != pg.Generation || !latest.DeletionTimestamp.IsZero() {
		return "", nil
	}
	if err := r.patroniClient().RestartPending(ctx, m.PodIP, password, role); err != nil {
		return "", fmt.Errorf("restart %s: %w", m.Name, err)
	}
	logf.FromContext(ctx).Info("Restarted PostgreSQL for connection limit", "pod", m.Name, "maxConnections", *pg.Spec.MaxConnections)
	meta.RemoveStatusCondition(&pg.Status.Conditions, restartCondition)
	return "Waiting for " + m.Name + " to recover", nil
}

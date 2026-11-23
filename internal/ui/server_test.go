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

package ui

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	webappv1 "github.com/ferh6t/operator/api/v1"
)

func TestHandleState(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := webappv1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(
		&webappv1.PostgresCluster{
			ObjectMeta: metav1.ObjectMeta{Name: "pg", Namespace: "default"},
			Spec:       webappv1.PostgresClusterSpec{Replicas: 3, PostgresVersion: "16", Storage: webappv1.PostgresStorage{Size: ptr.To(resource.MustParse("2Gi"))}},
			Status: webappv1.PostgresClusterStatus{Phase: "Running", Primary: "pg-0", ReadyMembers: 3,
				Members: []webappv1.PostgresMember{{Name: "pg-0", PodIP: "10.42.0.7", Role: "primary", State: "running", Ready: true}}},
		},
		&webappv1.PostgresCluster{ObjectMeta: metav1.ObjectMeta{Name: "a", Namespace: "default"}},
	).Build()

	tr := NewTracker()
	tr.Record(Event{Time: time.Now(), Kind: KindPostgresCluster, Namespace: "default", Name: "pg", Duration: time.Millisecond})
	tr.Record(Event{Time: time.Now(), Kind: KindPostgresCluster, Namespace: "default", Name: "pg", Error: "boom"})
	tr.Record(Event{Time: time.Now(), Kind: KindPostgresCluster, Namespace: "default", Name: "a"})

	s := &Server{Reader: c, Tracker: tr}
	rec := httptest.NewRecorder()
	s.handleState(rec, httptest.NewRequest(http.MethodGet, "/api/state", nil))

	var got stateResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	if len(got.Postgres) != 2 || got.Postgres[0].Name != "a" || got.Postgres[1].Name != "pg" {
		t.Fatalf("postgres clusters not listed in order: %+v", got.Postgres)
	}
	pg := got.Postgres[1]
	if pg.Status.Primary != "pg-0" || pg.Status.Members[0].PodIP != "10.42.0.7" || pg.Storage != "2Gi" ||
		pg.LastReconcile == nil || pg.LastReconcile.Error != "boom" {
		t.Fatalf("postgres cluster missing status or last reconcile: %+v", pg)
	}
	if got.Total != 3 || got.Errors != 1 || len(got.Events) != 3 || got.Events[1].Error != "boom" {
		t.Fatalf("wrong totals or event order: total=%d errors=%d events=%+v", got.Total, got.Errors, got.Events)
	}
}

func TestTrackerKeepsRecentEvents(t *testing.T) {
	tr := NewTracker()
	for i := 0; i < maxEvents+50; i++ {
		tr.Record(Event{Name: "x"})
	}
	events, _, total, _ := tr.snapshot()
	if len(events) != maxEvents || total != int64(maxEvents+50) {
		t.Fatalf("got %d events, total %d", len(events), total)
	}
	var nilTracker *Tracker
	nilTracker.Record(Event{}) // must not panic
}

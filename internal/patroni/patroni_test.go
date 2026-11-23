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

package patroni

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"testing"

	"sigs.k8s.io/yaml"
)

func TestRender(t *testing.T) {
	out, err := Render(Config{
		Scope:               "pg",
		Labels:              map[string]string{"app.kubernetes.io/name": "postgrescluster"},
		ScopeLabel:          "example.com/cluster",
		RoleLabel:           "example.com/role",
		PrimaryValue:        "primary",
		ReplicaValue:        "replica",
		AllowedSourceRanges: []string{"10.0.0.0/8"},
	})
	if err != nil {
		t.Fatal(err)
	}
	var cfg struct {
		Scope      string         `json:"scope"`
		Kubernetes map[string]any `json:"kubernetes"`
		Postgresql struct {
			DataDir string   `json:"data_dir"`
			PgHba   []string `json:"pg_hba"`
		} `json:"postgresql"`
	}
	if err := yaml.Unmarshal(out, &cfg); err != nil {
		t.Fatal(err)
	}
	if cfg.Scope != "pg" || cfg.Kubernetes["use_endpoints"] != false || cfg.Kubernetes["leader_label_value"] != "primary" ||
		cfg.Kubernetes["scope_label"] != "example.com/cluster" {
		t.Fatalf("wrong config:\n%s", out)
	}
	if cfg.Postgresql.DataDir != DataDir {
		t.Fatalf("data_dir = %q", cfg.Postgresql.DataDir)
	}
	hba := strings.Join(cfg.Postgresql.PgHba, "\n")
	for _, want := range []string{"host replication replicator all scram-sha-256", "host all all 10.0.0.0/8 scram-sha-256"} {
		if !strings.Contains(hba, want) {
			t.Fatalf("pg_hba misses %q:\n%s", want, hba)
		}
	}
	if strings.Contains(hba, "0.0.0.0/0") {
		t.Fatalf("pg_hba allows everywhere although ranges are set:\n%s", hba)
	}
}

func TestParseMember(t *testing.T) {
	m, ok := ParseMember(map[string]string{StatusAnnotation: `{"conn_url":"postgres://10.42.0.5:5432/postgres",
		"role":"replica","state":"running","replication_state":"streaming","timeline":3,"xlog_location":1234}`})
	if !ok || m.Role != "replica" || m.DisplayState() != "streaming" || m.Timeline != 3 || *m.XLogLocation != 1234 {
		t.Fatalf("got %+v, ok=%v", m, ok)
	}
	if _, ok := ParseMember(nil); ok {
		t.Fatal("no annotation must not parse")
	}
	if !IsPrimary("master") || !IsPrimary("primary") || IsPrimary("replica") {
		t.Fatal("IsPrimary is wrong")
	}
}

func TestSwitchover(t *testing.T) {
	var got map[string]string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		user, pass, ok := r.BasicAuth()
		if r.Method != http.MethodPost || r.URL.Path != "/switchover" || !ok || user != APIUser || pass != "secret" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		_ = json.NewDecoder(r.Body).Decode(&got)
		if got["candidate"] == "pg-9" {
			w.WriteHeader(http.StatusPreconditionFailed)
			_, _ = w.Write([]byte("candidate name does not match with sync_standby"))
			return
		}
		_, _ = w.Write([]byte("Successfully switched over"))
	}))
	defer srv.Close()

	// The client always uses the Patroni port, so point it at the test server.
	u, _ := url.Parse(srv.URL)
	host, port, _ := net.SplitHostPort(u.Host)
	if p, _ := strconv.Atoi(port); p != APIPort {
		dialer := &net.Dialer{}
		transport := &http.Transport{DialContext: func(ctx context.Context, network, _ string) (net.Conn, error) {
			return dialer.DialContext(ctx, network, u.Host)
		}}
		c := &HTTPClient{HTTP: &http.Client{Transport: transport}}

		if err := c.Switchover(context.Background(), host, "secret", "pg-2", "pg-0"); err != nil {
			t.Fatal(err)
		}
		if got["leader"] != "pg-2" || got["candidate"] != "pg-0" {
			t.Fatalf("sent %v", got)
		}
		err := c.Switchover(context.Background(), host, "secret", "pg-2", "pg-9")
		if err == nil || !strings.Contains(err.Error(), "HTTP 412") {
			t.Fatalf("want a refusal, got %v", err)
		}
	}
}

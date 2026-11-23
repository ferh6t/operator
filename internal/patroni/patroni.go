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

// Package patroni renders Patroni's configuration, reads the member status
// Patroni writes onto each pod, and calls Patroni's REST API.
package patroni

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"sigs.k8s.io/yaml"
)

// Paths and ports inside the PostgreSQL container.
const (
	// DataMount is where the member's volume is mounted.
	DataMount = "/var/lib/postgresql/data"
	// DataDir is PostgreSQL's data directory, a subdirectory of the volume so
	// a lost+found directory does not get in the way of initdb.
	DataDir = DataMount + "/pgdata"
	// ConfigDir is where the Patroni config file is mounted.
	ConfigDir = "/etc/patroni"
	// ConfigFile is the Patroni config file name.
	ConfigFile = "patroni.yml"

	PostgresPort = 5432
	APIPort      = 8008

	// SuperUser and ReplicationUser are the PostgreSQL roles Patroni creates.
	SuperUser       = "postgres"
	ReplicationUser = "replicator"
	// APIUser is the user for Patroni's REST API write endpoints.
	APIUser = "patroni"
)

// StatusAnnotation is the pod annotation Patroni keeps its member state in.
const StatusAnnotation = "status"

// Config is what differs between clusters in Patroni's config file.
// Per-pod values and passwords come from environment variables.
type Config struct {
	// Scope is the Patroni cluster name: the PostgresCluster name.
	Scope string
	// Labels are put on Patroni's ConfigMaps and used, with ScopeLabel, to
	// find the cluster's pods.
	Labels map[string]string
	// ScopeLabel is the label whose value is Scope.
	ScopeLabel string
	// RoleLabel is the label Patroni sets on every pod.
	RoleLabel string
	// PrimaryValue and ReplicaValue are the values of RoleLabel.
	PrimaryValue, ReplicaValue string
	// AllowedSourceRanges may log in with a password. Empty means everywhere.
	AllowedSourceRanges []string
}

// Render returns Patroni's YAML config file.
func Render(c Config) ([]byte, error) {
	ranges := c.AllowedSourceRanges
	if len(ranges) == 0 {
		ranges = []string{"0.0.0.0/0", "::/0"}
	}
	hba := []string{
		// Patroni and `kubectl exec` use the local socket as the superuser.
		"local all all trust",
		"host all all 127.0.0.1/32 scram-sha-256",
		"host all all ::1/128 scram-sha-256",
		"host replication " + ReplicationUser + " all scram-sha-256",
	}
	for _, r := range ranges {
		hba = append(hba, "host all all "+r+" scram-sha-256")
	}

	cfg := map[string]any{
		"scope": c.Scope,
		"kubernetes": map[string]any{
			"use_endpoints":              false,
			"labels":                     c.Labels,
			"scope_label":                c.ScopeLabel,
			"role_label":                 c.RoleLabel,
			"leader_label_value":         c.PrimaryValue,
			"standby_leader_label_value": c.PrimaryValue,
			"follower_label_value":       c.ReplicaValue,
		},
		"restapi": map[string]any{
			"listen": fmt.Sprintf("0.0.0.0:%d", APIPort),
		},
		"bootstrap": map[string]any{
			"dcs": map[string]any{
				"ttl":                     30,
				"loop_wait":               10,
				"retry_timeout":           10,
				"maximum_lag_on_failover": 1048576,
				"postgresql": map[string]any{
					"use_pg_rewind": true,
					"use_slots":     true,
					"parameters": map[string]any{
						"wal_level":             "replica",
						"hot_standby":           "on",
						"wal_log_hints":         "on",
						"max_wal_senders":       20,
						"max_replication_slots": 20,
						"password_encryption":   "scram-sha-256",
					},
				},
			},
			"initdb": []any{map[string]any{"encoding": "UTF8"}, "data-checksums"},
		},
		"postgresql": map[string]any{
			"listen":   fmt.Sprintf("0.0.0.0:%d", PostgresPort),
			"data_dir": DataDir,
			"pgpass":   "/tmp/pgpass",
			"pg_hba":   hba,
		},
	}
	return yaml.Marshal(cfg)
}

// Member is what Patroni reports about one pod in its status annotation.
type Member struct {
	Role             string `json:"role"`
	State            string `json:"state"`
	ReplicationState string `json:"replication_state"`
	Timeline         int64  `json:"timeline"`
	// XLogLocation is the WAL position: written on the primary, replayed or
	// received on a replica.
	XLogLocation *int64 `json:"xlog_location"`
}

// ParseMember reads a pod's status annotation. ok is false when Patroni has
// not written one yet.
func ParseMember(annotations map[string]string) (Member, bool) {
	raw := annotations[StatusAnnotation]
	if raw == "" {
		return Member{}, false
	}
	var m Member
	if err := json.Unmarshal([]byte(raw), &m); err != nil {
		return Member{}, false
	}
	return m, true
}

// DisplayState is the state to show: the replication state of a replica
// ("streaming") when Patroni reports one, else the PostgreSQL state.
func (m Member) DisplayState() string {
	if m.ReplicationState != "" {
		return m.ReplicationState
	}
	return m.State
}

// IsPrimary reports whether a Patroni role is the one that accepts writes.
// Older Patroni versions call it master or leader.
func IsPrimary(role string) bool {
	switch role {
	case "primary", "master", "leader", "standby_leader":
		return true
	}
	return false
}

// Client calls Patroni's REST API.
type Client interface {
	// Switchover moves the primary from leader to candidate. host is the
	// address of any member.
	Switchover(ctx context.Context, host, password, leader, candidate string) error
}

// HTTPClient talks to Patroni over HTTP.
type HTTPClient struct {
	HTTP *http.Client
}

// Switchover implements Client.
func (c *HTTPClient) Switchover(ctx context.Context, host, password, leader, candidate string) error {
	body, err := json.Marshal(map[string]string{"leader": leader, "candidate": candidate})
	if err != nil {
		return err
	}
	url := fmt.Sprintf("http://%s:%d/switchover", host, APIPort)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.SetBasicAuth(APIUser, password)

	hc := c.HTTP
	if hc == nil {
		hc = &http.Client{Timeout: 60 * time.Second}
	}
	resp, err := hc.Do(req)
	if err != nil {
		return fmt.Errorf("asking Patroni to switch over from %s to %s: %w", leader, candidate, err)
	}
	defer func() { _ = resp.Body.Close() }()
	reply, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("patroni refused the switchover from %s to %s (HTTP %d): %s",
			leader, candidate, resp.StatusCode, strings.TrimSpace(string(reply)))
	}
	return nil
}

/*
Copyright 2026 GVDB.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0
*/

package render

import (
	"fmt"
	"strings"

	gvdbv1alpha1 "gvdb/operator/api/v1alpha1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// ConfigMap builds the server config ConfigMap mounted at /etc/gvdb on every
// workload. Mirrors deploy/helm/gvdb/templates/configmap.yaml; defaults match
// the Helm values.
func ConfigMap(cluster *gvdbv1alpha1.GVDBCluster) *corev1.ConfigMap {
	cfg := cluster.Spec.Config
	// Defaults mirror values.yaml + CRD +kubebuilder:default markers.
	server := cfg.Server
	server = withServerDefaults(server)
	storage := withStorageDefaults(cfg.Storage)
	logging := withLoggingDefaults(cfg.Logging)

	var b strings.Builder
	fmt.Fprintf(&b, "server:\n")
	fmt.Fprintf(&b, "  max_message_size_mb: %d\n", server.MaxMessageSizeMb)
	fmt.Fprintf(&b, "  max_concurrent_streams: %d\n", server.MaxConcurrentStreams)
	fmt.Fprintf(&b, "storage:\n")
	fmt.Fprintf(&b, "  segment_max_size_mb: %d\n", storage.SegmentMaxSizeMb)
	// Default LocalBackupTarget allowlist: a subdirectory of the data
	// PVC so GVDBBackup CRs with a local target work out of the box. A
	// production deployment should mount a dedicated PVC and override
	// this via a future CRD field; the current value keeps the
	// happy-path operator-driven backup useable on a fresh cluster.
	fmt.Fprintf(&b, "  local_backup_dir: \"/data/gvdb/backups\"\n")
	fmt.Fprintf(&b, "logging:\n")
	fmt.Fprintf(&b, "  level: %q\n", logging.Level)
	fmt.Fprintf(&b, "  console_enabled: %t\n", *logging.ConsoleEnabled)
	fmt.Fprintf(&b, "  file_enabled: %t\n", logging.FileEnabled)
	fmt.Fprintf(&b, "cluster:\n")
	fmt.Fprintf(&b, "  internal_tls:\n")
	fmt.Fprintf(&b, "    ca_cert_path: %q\n", InternalTLSMountPath+"/ca.crt")
	fmt.Fprintf(&b, "    cert_path: %q\n", InternalTLSMountPath+"/tls.crt")
	fmt.Fprintf(&b, "    key_path: %q\n", InternalTLSMountPath+"/tls.key")

	return &corev1.ConfigMap{
		TypeMeta: metav1.TypeMeta{
			APIVersion: "v1",
			Kind:       "ConfigMap",
		},
		ObjectMeta: metav1.ObjectMeta{
			Name:      ConfigMapName(cluster),
			Namespace: cluster.Namespace,
			Labels: map[string]string{
				"app.kubernetes.io/managed-by": "gvdb-operator",
				"app.kubernetes.io/part-of":    "gvdb",
			},
		},
		Data: map[string]string{"config.yaml": b.String()},
	}
}

func withServerDefaults(s gvdbv1alpha1.ServerConfig) gvdbv1alpha1.ServerConfig {
	if s.MaxMessageSizeMb == 0 {
		s.MaxMessageSizeMb = 256
	}
	if s.MaxConcurrentStreams == 0 {
		s.MaxConcurrentStreams = 1000
	}
	return s
}

func withStorageDefaults(s gvdbv1alpha1.StorageConfig) gvdbv1alpha1.StorageConfig {
	if s.SegmentMaxSizeMb == 0 {
		s.SegmentMaxSizeMb = 512
	}
	return s
}

func withLoggingDefaults(l gvdbv1alpha1.LoggingConfig) gvdbv1alpha1.LoggingConfig {
	if l.Level == "" {
		l.Level = "info"
	}
	if l.ConsoleEnabled == nil {
		consoleEnabled := true
		l.ConsoleEnabled = &consoleEnabled
	}
	return l
}

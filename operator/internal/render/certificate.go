/*
Copyright 2026 GVDB.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0
*/

package render

import (
	"strings"
	"time"

	gvdbv1alpha1 "gvdb/operator/api/v1alpha1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// The certificate for mutual TLS between the cluster processes. It mirrors
// deploy/helm/gvdb/templates/internal-certificate.yaml. The objects are
// unstructured, so the operator does not depend on the cert-manager Go API.

const (
	// InternalTLSMountPath is where every workload mounts the internal
	// certificate. The rendered config names the three files under it.
	InternalTLSMountPath = "/etc/gvdb/internal-tls"

	internalTLSVolumeName = "gvdb-internal-tls"
	certManagerAPIVersion = "cert-manager.io/v1"

	defaultInternalTLSDuration    = 2160 * time.Hour // 90d
	defaultInternalTLSRenewBefore = 360 * time.Hour  // 15d
	// The self-signed CA lives much longer than the certificate it signs.
	internalCADuration    = 87600 * time.Hour // 10 years
	internalCARenewBefore = 720 * time.Hour   // 30d
)

// InternalTLSSecretName returns "<release>-internal-tls", the Secret that
// holds ca.crt, tls.crt and tls.key. The Certificate has the same name.
func InternalTLSSecretName(cluster *gvdbv1alpha1.GVDBCluster) string {
	return FullName(cluster) + "-internal-tls"
}

// InternalCAName returns "<release>-internal-ca": the self-signed CA
// Certificate, its Secret and the Issuer that signs with it.
func InternalCAName(cluster *gvdbv1alpha1.GVDBCluster) string {
	return FullName(cluster) + "-internal-ca"
}

// InternalSelfSignedIssuerName returns "<release>-internal-selfsigned", the
// Issuer that signs the self-signed CA.
func InternalSelfSignedIssuerName(cluster *gvdbv1alpha1.GVDBCluster) string {
	return FullName(cluster) + "-internal-selfsigned"
}

// InternalCertificates renders the cert-manager objects for the internal
// certificate. Without spec.internalTls.issuerRef.name, it renders a
// self-signed CA for the cluster first: an Issuer, a CA Certificate and a CA
// Issuer. The certificate is valid for server auth and client auth, because
// a process uses it on both ends of a connection.
func InternalCertificates(cluster *gvdbv1alpha1.GVDBCluster) []client.Object {
	spec := cluster.Spec.InternalTLS
	issuerName, issuerKind := spec.IssuerRef.Name, spec.IssuerRef.Kind
	if issuerKind == "" {
		issuerKind = "Issuer"
	}

	var objs []client.Object
	if issuerName == "" {
		caName := InternalCAName(cluster)
		objs = append(objs,
			certManagerObject(cluster, "Issuer", InternalSelfSignedIssuerName(cluster), map[string]any{
				"selfSigned": map[string]any{},
			}),
			certManagerObject(cluster, "Certificate", caName, map[string]any{
				"isCA":        true,
				"commonName":  strings.TrimSuffix(truncate(caName, 64), "-"),
				"secretName":  caName,
				"duration":    internalCADuration.String(),
				"renewBefore": internalCARenewBefore.String(),
				"privateKey":  ecdsaPrivateKey(),
				"issuerRef":   issuerRef(InternalSelfSignedIssuerName(cluster), "Issuer"),
			}),
			certManagerObject(cluster, "Issuer", caName, map[string]any{
				"ca": map[string]any{"secretName": caName},
			}),
		)
		issuerName, issuerKind = caName, "Issuer"
	}

	objs = append(objs, certManagerObject(cluster, "Certificate", InternalTLSSecretName(cluster), map[string]any{
		"secretName":  InternalTLSSecretName(cluster),
		"duration":    durationOr(spec.Duration, defaultInternalTLSDuration),
		"renewBefore": durationOr(spec.RenewBefore, defaultInternalTLSRenewBefore),
		"privateKey":  ecdsaPrivateKey(),
		"usages":      []any{"digital signature", "key encipherment", "server auth", "client auth"},
		"dnsNames":    internalDNSNames(cluster),
		"issuerRef":   issuerRef(issuerName, issuerKind),
	}))
	return objs
}

// internalDNSNames returns the SANs of the internal certificate. A process
// connects to a data node by the DNS name of its pod, to the query nodes by the
// name of their Service, and to the coordinators by both.
func internalDNSNames(cluster *gvdbv1alpha1.GVDBCluster) []any {
	domain := ClusterDomain(cluster)
	var names []any
	for _, c := range []Component{CoordinatorComponent, DataNodeComponent, QueryNodeComponent} {
		svc := WorkloadName(cluster, c)
		names = append(names,
			svc,
			svc+"."+cluster.Namespace+".svc",
			svc+"."+cluster.Namespace+".svc."+domain,
			"*."+svc+"."+cluster.Namespace+".svc."+domain,
		)
	}
	return names
}

// internalTLSVolume is the Secret volume of the internal certificate.
func internalTLSVolume(cluster *gvdbv1alpha1.GVDBCluster) corev1.Volume {
	return corev1.Volume{
		Name: internalTLSVolumeName,
		VolumeSource: corev1.VolumeSource{
			Secret: &corev1.SecretVolumeSource{SecretName: InternalTLSSecretName(cluster)},
		},
	}
}

// internalTLSVolumeMount mounts the internal certificate read-only.
func internalTLSVolumeMount() corev1.VolumeMount {
	return corev1.VolumeMount{Name: internalTLSVolumeName, MountPath: InternalTLSMountPath, ReadOnly: true}
}

func certManagerObject(cluster *gvdbv1alpha1.GVDBCluster, kind, name string, spec map[string]any) *unstructured.Unstructured {
	labels := map[string]any{
		"app.kubernetes.io/managed-by": "gvdb-operator",
		"app.kubernetes.io/part-of":    "gvdb",
	}
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": certManagerAPIVersion,
		"kind":       kind,
		"metadata": map[string]any{
			"name":      name,
			"namespace": cluster.Namespace,
			"labels":    labels,
		},
		"spec": spec,
	}}
}

func issuerRef(name, kind string) map[string]any {
	return map[string]any{"name": name, "kind": kind, "group": "cert-manager.io"}
}

func ecdsaPrivateKey() map[string]any {
	return map[string]any{"algorithm": "ECDSA", "size": int64(256)}
}

func durationOr(d *metav1.Duration, fallback time.Duration) string {
	if d != nil && d.Duration > 0 {
		return d.Duration.String()
	}
	return fallback.String()
}

func truncate(s string, n int) string {
	if len(s) > n {
		return s[:n]
	}
	return s
}

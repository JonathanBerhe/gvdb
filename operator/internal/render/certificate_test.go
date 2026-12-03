/*
Copyright 2026 GVDB.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0
*/

package render

import (
	"slices"
	"strings"
	"testing"
	"time"

	gvdbv1alpha1 "gvdb/operator/api/v1alpha1"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// certField reads a nested field of a rendered cert-manager object.
func certField(t *testing.T, obj *unstructured.Unstructured, path ...string) any {
	t.Helper()
	v, found, err := unstructured.NestedFieldNoCopy(obj.Object, path...)
	if err != nil || !found {
		t.Fatalf("%s %s: field %v not found (err=%v)", obj.GetKind(), obj.GetName(), path, err)
	}
	return v
}

func renderInternalCertificates(t *testing.T, c *gvdbv1alpha1.GVDBCluster) []*unstructured.Unstructured {
	t.Helper()
	var out []*unstructured.Unstructured
	for _, o := range InternalCertificates(c) {
		u, ok := o.(*unstructured.Unstructured)
		if !ok {
			t.Fatalf("object %T is not unstructured", o)
		}
		out = append(out, u)
	}
	return out
}

// podSpecOf returns the pod template of a rendered workload.
func podSpecOf(o client.Object) (*corev1.PodSpec, bool) {
	switch w := o.(type) {
	case *appsv1.StatefulSet:
		return &w.Spec.Template.Spec, true
	case *appsv1.Deployment:
		return &w.Spec.Template.Spec, true
	}
	return nil, false
}

func TestInternalCertificates_SelfSignedCAByDefault(t *testing.T) {
	c := testCluster("prod", "gvdb", 3, 2, 1)
	c.Spec.ClusterDomain = "corp.internal"
	objs := renderInternalCertificates(t, c)

	type kindName struct{ kind, name string }
	var got []kindName
	for _, o := range objs {
		if o.GetAPIVersion() != "cert-manager.io/v1" || o.GetNamespace() != "gvdb" {
			t.Fatalf("%s %s: apiVersion %q, namespace %q", o.GetKind(), o.GetName(), o.GetAPIVersion(), o.GetNamespace())
		}
		got = append(got, kindName{o.GetKind(), o.GetName()})
	}
	want := []kindName{
		{"Issuer", "prod-internal-selfsigned"},
		{"Certificate", "prod-internal-ca"},
		{"Issuer", "prod-internal-ca"},
		{"Certificate", "prod-internal-tls"},
	}
	if !slices.Equal(got, want) {
		t.Fatalf("objects: got %v, want %v", got, want)
	}

	ca := objs[1]
	if certField(t, ca, "spec", "isCA") != true {
		t.Fatalf("CA certificate must set isCA")
	}
	if got := certField(t, ca, "spec", "issuerRef", "name"); got != "prod-internal-selfsigned" {
		t.Fatalf("CA issuerRef: got %v", got)
	}
	if got := certField(t, objs[2], "spec", "ca", "secretName"); got != "prod-internal-ca" {
		t.Fatalf("CA issuer secret: got %v", got)
	}

	leaf := objs[3]
	if got := certField(t, leaf, "spec", "secretName"); got != "prod-internal-tls" {
		t.Fatalf("secretName: got %v", got)
	}
	if got := certField(t, leaf, "spec", "issuerRef", "name"); got != "prod-internal-ca" {
		t.Fatalf("leaf issuerRef: got %v", got)
	}
	if got := certField(t, leaf, "spec", "duration"); got != "2160h0m0s" {
		t.Fatalf("default duration: got %v", got)
	}
	if got := certField(t, leaf, "spec", "renewBefore"); got != "360h0m0s" {
		t.Fatalf("default renewBefore: got %v", got)
	}
	usages := certField(t, leaf, "spec", "usages").([]any)
	for _, u := range []string{"server auth", "client auth"} {
		if !slices.Contains(usages, any(u)) {
			t.Fatalf("usages %v lack %q", usages, u)
		}
	}
	// A process reaches a coordinator or a data node by the name of its pod,
	// and the query nodes by their Service, so the SANs must cover them.
	dns := certField(t, leaf, "spec", "dnsNames").([]any)
	for _, name := range []string{
		"*.prod-coordinator.gvdb.svc.corp.internal",
		"*.prod-data-node.gvdb.svc.corp.internal",
		"prod-query-node.gvdb.svc.corp.internal",
	} {
		if !slices.Contains(dns, any(name)) {
			t.Fatalf("dnsNames %v lack %q", dns, name)
		}
	}
	// The proxy is no server of internal traffic.
	for _, name := range dns {
		if strings.Contains(name.(string), "proxy") {
			t.Fatalf("dnsNames must not name the proxy: %v", dns)
		}
	}
}

func TestInternalCertificates_NamedIssuer(t *testing.T) {
	c := testCluster("prod", "gvdb", 1, 1, 1)
	c.Spec.InternalTLS = gvdbv1alpha1.InternalTLSSpec{
		IssuerRef:   gvdbv1alpha1.IssuerReference{Name: "corp-ca", Kind: "ClusterIssuer"},
		Duration:    &metav1.Duration{Duration: 720 * time.Hour},
		RenewBefore: &metav1.Duration{Duration: 240 * time.Hour},
	}
	objs := renderInternalCertificates(t, c)
	if len(objs) != 1 || objs[0].GetKind() != "Certificate" {
		t.Fatalf("a named issuer must replace the self-signed CA, got %d objects", len(objs))
	}
	leaf := objs[0]
	if got := certField(t, leaf, "spec", "issuerRef", "name"); got != "corp-ca" {
		t.Fatalf("issuerRef name: got %v", got)
	}
	if got := certField(t, leaf, "spec", "issuerRef", "kind"); got != "ClusterIssuer" {
		t.Fatalf("issuerRef kind: got %v", got)
	}
	if got := certField(t, leaf, "spec", "duration"); got != "720h0m0s" {
		t.Fatalf("duration: got %v", got)
	}
	if got := certField(t, leaf, "spec", "renewBefore"); got != "240h0m0s" {
		t.Fatalf("renewBefore: got %v", got)
	}
}

func TestInternalCertificates_IssuerKindDefaultsToIssuer(t *testing.T) {
	c := testCluster("prod", "gvdb", 1, 1, 1)
	c.Spec.InternalTLS.IssuerRef = gvdbv1alpha1.IssuerReference{Name: "team-ca"}
	objs := renderInternalCertificates(t, c)
	if got := certField(t, objs[0], "spec", "issuerRef", "kind"); got != "Issuer" {
		t.Fatalf("issuerRef kind: got %v, want Issuer", got)
	}
}

func TestAll_MountsInternalTLSOnEveryWorkload(t *testing.T) {
	c := testCluster("prod", "gvdb", 3, 2, 1)
	objs, err := All(c, Options{})
	if err != nil {
		t.Fatalf("All() error: %v", err)
	}
	workloads := 0
	for _, o := range objs {
		pod, ok := podSpecOf(o)
		if !ok {
			continue
		}
		workloads++
		vol := slices.IndexFunc(pod.Volumes, func(v corev1.Volume) bool {
			return v.Secret != nil && v.Secret.SecretName == "prod-internal-tls"
		})
		if vol < 0 {
			t.Fatalf("%s: no volume of the internal certificate Secret", o.GetName())
		}
		mounts := pod.Containers[0].VolumeMounts
		m := slices.IndexFunc(mounts, func(m corev1.VolumeMount) bool {
			return m.Name == pod.Volumes[vol].Name && m.MountPath == "/etc/gvdb/internal-tls" && m.ReadOnly
		})
		if m < 0 {
			t.Fatalf("%s: the internal certificate is not mounted read-only at /etc/gvdb/internal-tls: %v", o.GetName(), mounts)
		}
	}
	if workloads != 4 {
		t.Fatalf("checked %d workloads, want 4", workloads)
	}
}

func TestConfigMap_NamesInternalTLSFiles(t *testing.T) {
	got := ConfigMap(testCluster("dev", "gvdb", 1, 1, 1)).Data["config.yaml"]
	want := `cluster:
  internal_tls:
    ca_cert_path: "/etc/gvdb/internal-tls/ca.crt"
    cert_path: "/etc/gvdb/internal-tls/tls.crt"
    key_path: "/etc/gvdb/internal-tls/tls.key"
`
	if !strings.Contains(got, want) {
		t.Fatalf("ConfigMap lacks the cluster.internal_tls block\nfull data:\n%s", got)
	}
}

func TestProxyDeployment_ReadsConfig(t *testing.T) {
	dep := ProxyDeployment(testCluster("prod", "gvdb", 1, 1, 1), Options{})
	container := dep.Spec.Template.Spec.Containers[0]
	i := slices.Index(container.Args, "--config")
	if i < 0 || i+1 >= len(container.Args) || container.Args[i+1] != "/etc/gvdb/config.yaml" {
		t.Fatalf("proxy must start with --config /etc/gvdb/config.yaml, args=%v", container.Args)
	}
	if !slices.ContainsFunc(container.VolumeMounts, func(m corev1.VolumeMount) bool {
		return m.Name == "config" && m.MountPath == "/etc/gvdb"
	}) {
		t.Fatalf("proxy must mount the config at /etc/gvdb, mounts=%v", container.VolumeMounts)
	}
}

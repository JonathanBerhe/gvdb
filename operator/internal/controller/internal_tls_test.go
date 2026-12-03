/*
Copyright 2026 GVDB.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0
*/

package controller

import (
	"context"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"

	gvdbv1alpha1 "gvdb/operator/api/v1alpha1"
	"gvdb/operator/internal/render"
)

// getCertManagerObject reads a cert-manager object back from the API server.
func getCertManagerObject(ctx context.Context, kind, namespace, name string) (*unstructured.Unstructured, error) {
	obj := &unstructured.Unstructured{}
	obj.SetGroupVersionKind(schema.GroupVersionKind{Group: "cert-manager.io", Version: "v1", Kind: kind})
	err := k8sClient.Get(ctx, types.NamespacedName{Namespace: namespace, Name: name}, obj)
	return obj, err
}

var _ = Describe("Internal certificate", func() {
	ctx := context.Background()

	It("applies the self-signed CA, the issuers and the certificate, owned by the cluster", func() {
		cluster := &gvdbv1alpha1.GVDBCluster{
			ObjectMeta: metav1.ObjectMeta{Name: "internal-tls", Namespace: "default"},
		}
		Expect(k8sClient.Create(ctx, cluster)).To(Succeed())
		DeferCleanup(func() { Expect(k8sClient.Delete(ctx, cluster)).To(Succeed()) })

		r := &GVDBClusterReconciler{Client: k8sClient, Scheme: k8sClient.Scheme()}
		// The second pass makes sure that a re-apply of the same objects
		// succeeds, as every reconcile does it.
		for range 2 {
			for _, obj := range render.InternalCertificates(cluster) {
				Expect(r.applyObject(ctx, cluster, obj)).To(Succeed(),
					"apply %s %s", obj.GetObjectKind().GroupVersionKind().Kind, obj.GetName())
			}
		}

		for _, o := range []struct{ kind, name string }{
			{"Issuer", render.InternalSelfSignedIssuerName(cluster)},
			{"Certificate", render.InternalCAName(cluster)},
			{"Issuer", render.InternalCAName(cluster)},
			{"Certificate", render.InternalTLSSecretName(cluster)},
		} {
			obj, err := getCertManagerObject(ctx, o.kind, "default", o.name)
			Expect(err).NotTo(HaveOccurred(), "%s %s", o.kind, o.name)
			owners := obj.GetOwnerReferences()
			Expect(owners).To(HaveLen(1), "%s %s", o.kind, o.name)
			Expect(owners[0].Kind).To(Equal("GVDBCluster"))
			Expect(owners[0].UID).To(Equal(cluster.UID))
			Expect(owners[0].Controller).NotTo(BeNil())
			Expect(*owners[0].Controller).To(BeTrue())
		}

		leaf, err := getCertManagerObject(ctx, "Certificate", "default", render.InternalTLSSecretName(cluster))
		Expect(err).NotTo(HaveOccurred())
		usages, _, err := unstructured.NestedStringSlice(leaf.Object, "spec", "usages")
		Expect(err).NotTo(HaveOccurred())
		Expect(usages).To(ContainElements("server auth", "client auth"))
		issuer, _, err := unstructured.NestedString(leaf.Object, "spec", "issuerRef", "name")
		Expect(err).NotTo(HaveOccurred())
		Expect(issuer).To(Equal(render.InternalCAName(cluster)))
	})

	It("reads the cluster certificate from the Secret that cert-manager writes", func() {
		cluster := &gvdbv1alpha1.GVDBCluster{
			ObjectMeta: metav1.ObjectMeta{Name: "secret-tls", Namespace: "default"},
		}
		r := &GVDBClusterReconciler{Client: k8sClient, Scheme: k8sClient.Scheme(), APIReader: k8sClient}

		By("failing while cert-manager has not written the Secret")
		_, err := r.clusterTLS(ctx, cluster)
		Expect(err).To(MatchError(ContainSubstring("default/secret-tls-internal-tls")))

		By("failing on a Secret without the key")
		secret := &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: render.InternalTLSSecretName(cluster), Namespace: "default"},
			Data:       map[string][]byte{"ca.crt": []byte("ca"), "tls.crt": []byte("cert")},
		}
		Expect(k8sClient.Create(ctx, secret)).To(Succeed())
		DeferCleanup(func() { Expect(k8sClient.Delete(ctx, secret)).To(Succeed()) })
		_, err = r.clusterTLS(ctx, cluster)
		Expect(err).To(MatchError(ContainSubstring("tls.key is missing or empty")))

		By("reading all three files")
		secret.Data["tls.key"] = []byte("key")
		Expect(k8sClient.Update(ctx, secret)).To(Succeed())
		tls, err := r.clusterTLS(ctx, cluster)
		Expect(err).NotTo(HaveOccurred())
		Expect(string(tls.CA)).To(Equal("ca"))
		Expect(string(tls.Cert)).To(Equal("cert"))
		Expect(string(tls.Key)).To(Equal("key"))
	})
})

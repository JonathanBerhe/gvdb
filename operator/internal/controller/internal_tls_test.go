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
})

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
	"errors"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	gvdbv1alpha1 "gvdb/operator/api/v1alpha1"
)

var _ = Describe("A refused object", func() {
	It("makes the reconciler report the cause and try again", func() {
		ctx := context.Background()
		cluster := &gvdbv1alpha1.GVDBCluster{
			ObjectMeta: metav1.ObjectMeta{Name: "apply-retry", Namespace: "default", Finalizers: []string{finalizerName}},
		}
		Expect(k8sClient.Create(ctx, cluster)).To(Succeed())
		DeferCleanup(func() {
			Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(cluster), cluster)).To(Succeed())
			cluster.Finalizers = nil
			Expect(k8sClient.Update(ctx, cluster)).To(Succeed())
			Expect(k8sClient.Delete(ctx, cluster)).To(Succeed())
		})

		// What the API server answers while cert-manager is not installed.
		base, err := client.NewWithWatch(cfg, client.Options{Scheme: k8sClient.Scheme()})
		Expect(err).NotTo(HaveOccurred())
		refusing := interceptor.NewClient(base, interceptor.Funcs{
			Patch: func(context.Context, client.WithWatch, client.Object, client.Patch, ...client.PatchOption) error {
				return errors.New(`no matches for kind "Issuer"`)
			},
		})

		r := &GVDBClusterReconciler{Client: refusing, Scheme: k8sClient.Scheme()}
		result, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(cluster)})
		Expect(err).NotTo(HaveOccurred())
		Expect(result.RequeueAfter).To(Equal(applyRetryInterval))

		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(cluster), cluster)).To(Succeed())
		Expect(cluster.Status.Phase).To(Equal(gvdbv1alpha1.PhasePending))
		available := meta.FindStatusCondition(cluster.Status.Conditions, gvdbv1alpha1.ConditionAvailable)
		Expect(available).NotTo(BeNil())
		Expect(available.Reason).To(Equal("ApplyFailed"))
		Expect(available.Message).To(ContainSubstring("Issuer"))
	})
})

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
	"fmt"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"

	gvdbv1alpha1 "gvdb/operator/api/v1alpha1"
	"gvdb/operator/internal/gvdbclient"
	"gvdb/operator/internal/render"
)

// +kubebuilder:rbac:groups="",resources=secrets,verbs=get

// coordinatorClient returns the pooled InternalService client of the
// coordinator at `target`. A coordinator accepts only a client with a
// certificate of its cluster, so the client shows the certificate from the
// <cluster>-internal-tls Secret.
func (r *GVDBClusterReconciler) coordinatorClient(
	ctx context.Context, cluster *gvdbv1alpha1.GVDBCluster, target string,
) (*gvdbclient.CoordinatorClient, error) {
	tls, err := r.clusterTLS(ctx, cluster)
	if err != nil {
		return nil, err
	}
	return r.StatsPool.GetCoordinator(target, tls)
}

// clusterTLS reads the certificate of the cluster. It reads the Secret
// directly from the API server: a cache of Secrets would need list and watch
// on every Secret of the Kubernetes cluster.
func (r *GVDBClusterReconciler) clusterTLS(
	ctx context.Context, cluster *gvdbv1alpha1.GVDBCluster,
) (gvdbclient.ClusterTLS, error) {
	key := types.NamespacedName{Namespace: cluster.Namespace, Name: render.InternalTLSSecretName(cluster)}
	var secret corev1.Secret
	if err := r.APIReader.Get(ctx, key, &secret); err != nil {
		return gvdbclient.ClusterTLS{}, fmt.Errorf("read the cluster certificate %s: %w", key, err)
	}
	tls, err := gvdbclient.ClusterTLSFromSecret(secret.Data)
	if err != nil {
		return gvdbclient.ClusterTLS{}, fmt.Errorf("cluster certificate %s: %w", key, err)
	}
	return tls, nil
}

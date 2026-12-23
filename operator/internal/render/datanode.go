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

	gvdbv1alpha1 "gvdb/operator/api/v1alpha1"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// dataNodeStartupScript mirrors the data-node shell logic in the Helm chart:
// derive node_id = 101 + ordinal, build pod FQDN, exec the binary with the
// address of the coordinators and the time to wait for the drain.
func dataNodeStartupScript(cluster *gvdbv1alpha1.GVDBCluster) string {
	svcName := WorkloadName(cluster, DataNodeComponent)
	domain := ClusterDomain(cluster)
	return fmt.Sprintf(`ORDINAL=${HOSTNAME##*-}
NODE_ID=$((101 + ORDINAL))
ADVERTISE="${HOSTNAME}.%s.%s.svc.%s:%d"
exec /usr/local/bin/gvdb-data-node \
  --node-id $NODE_ID \
  --bind-address 0.0.0.0:%d \
  --advertise-address $ADVERTISE \
  --data-dir /data/gvdb/data_node \
  --config /etc/gvdb/config.yaml \
  --drain-wait-seconds %d \
  --coordinator %s
`,
		svcName, cluster.Namespace, domain, DataNodeGRPCPort,
		DataNodeGRPCPort,
		dataNodeDrainWaitSeconds(cluster),
		CoordinatorDNSURI(cluster),
	)
}

// dataNodeGraceSeconds is the time between SIGTERM and SIGKILL.
func dataNodeGraceSeconds(cluster *gvdbv1alpha1.GVDBCluster) int64 {
	if grace := cluster.Spec.DataNode.TerminationGracePeriodSeconds; grace != 0 {
		return grace
	}
	return 60
}

// dataNodeDrainWaitSeconds is how long a data node that stops waits until its
// shards are on other nodes. It keeps 15 seconds of the grace period for the
// rest of its shutdown. The Helm chart uses the same formula.
func dataNodeDrainWaitSeconds(cluster *gvdbv1alpha1.GVDBCluster) int64 {
	return max(5, dataNodeGraceSeconds(cluster)-15)
}

// DataNodeStatefulSet renders the data-node StatefulSet.
//
// Ownership note: this render does NOT set Spec.Replicas. The data-node
// scale reconciler (operator/internal/controller/datanode_scale.go, roadmap
// 1.8.c) is the sole SSA owner of Replicas under the
// "gvdb-operator-datanode-scale" field manager — letting render write it
// here would flap the field against the scale reconciler's safety-gated
// writes. The reconciler always runs before this render so on first
// create Replicas is already set to the target count. See
// controller/gvdbcluster_controller.go reconcileDataNodeScale.
func DataNodeStatefulSet(cluster *gvdbv1alpha1.GVDBCluster, opts Options) *appsv1.StatefulSet {
	spec := &cluster.Spec.DataNode
	grace := dataNodeGraceSeconds(cluster)

	podSpec := corev1.PodSpec{
		TerminationGracePeriodSeconds: &grace,
		SecurityContext:               cluster.Spec.Security.PodSecurityContext,
		InitContainers: []corev1.Container{
			waitForCoordinator(cluster, opts),
		},
		Containers: []corev1.Container{{
			Name:            "data-node",
			Image:           ImageRef(cluster, opts),
			ImagePullPolicy: imagePullPolicy(cluster),
			SecurityContext: cluster.Spec.Security.ContainerSecurityContext,
			Command:         []string{"sh", "-c"},
			Args:            []string{dataNodeStartupScript(cluster)},
			Ports: []corev1.ContainerPort{
				{Name: "grpc", ContainerPort: DataNodeGRPCPort},
			},
			VolumeMounts: []corev1.VolumeMount{
				{Name: "data", MountPath: "/data/gvdb/data_node"},
				localBackupVolumeMount(),
				{Name: "config", MountPath: "/etc/gvdb"},
				internalTLSVolumeMount(),
			},
			ReadinessProbe: tcpProbe(DataNodeGRPCPort, 10, 10),
			LivenessProbe:  tcpProbe(DataNodeGRPCPort, 20, 20),
			Resources:      spec.Resources,
		}},
		Volumes: []corev1.Volume{configVolume(cluster), internalTLSVolume(cluster)},
	}
	applyWorkloadCommon(&podSpec, spec.WorkloadCommon, SelectorLabels(cluster, DataNodeComponent), cluster, DataNodeComponent)

	return &appsv1.StatefulSet{
		TypeMeta: metav1.TypeMeta{APIVersion: "apps/v1", Kind: "StatefulSet"},
		ObjectMeta: metav1.ObjectMeta{
			Name:      WorkloadName(cluster, DataNodeComponent),
			Namespace: cluster.Namespace,
			Labels:    Labels(cluster, DataNodeComponent),
		},
		Spec: appsv1.StatefulSetSpec{
			ServiceName: WorkloadName(cluster, DataNodeComponent),
			// Replicas is intentionally unset — owned by the scale
			// reconciler's SSA field manager, not this render. See the
			// ownership note on DataNodeStatefulSet above.
			Selector: &metav1.LabelSelector{MatchLabels: SelectorLabels(cluster, DataNodeComponent)},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{
					Labels:      SelectorLabels(cluster, DataNodeComponent),
					Annotations: podTemplateAnnotations(opts),
				},
				Spec: podSpec,
			},
			VolumeClaimTemplates: []corev1.PersistentVolumeClaim{dataPVC(spec.Storage, "5Gi")},
		},
	}
}

// waitForCoordinator is the init container used by data-node, query-node, and
// proxy pods. Matches the Helm chart init container. nc needs the timeout: without
// one it hangs for about two minutes on the address of a pod that is gone.
func waitForCoordinator(cluster *gvdbv1alpha1.GVDBCluster, opts Options) corev1.Container {
	return corev1.Container{
		Name:            "wait-for-coordinator",
		Image:           ImageRef(cluster, opts),
		ImagePullPolicy: imagePullPolicy(cluster),
		SecurityContext: cluster.Spec.Security.ContainerSecurityContext,
		Command:         []string{"sh", "-c"},
		Args: []string{fmt.Sprintf(`echo "Waiting for coordinator..."
until nc -z -w 2 %s %d; do
  sleep 2
done
echo "Coordinator is ready"
`, CoordinatorHost(cluster), CoordinatorGRPCPort)},
	}
}

// localBackupVolumeMount mounts the "backups" folder of the data volume at
// LocalBackupDir. A data node writes the segments of a backup there, and the
// coordinator writes the manifest.
func localBackupVolumeMount() corev1.VolumeMount {
	return corev1.VolumeMount{Name: "data", MountPath: LocalBackupDir, SubPath: "backups"}
}

// configVolume is the shared "config" volume backed by the server ConfigMap.
func configVolume(cluster *gvdbv1alpha1.GVDBCluster) corev1.Volume {
	return corev1.Volume{
		Name: "config",
		VolumeSource: corev1.VolumeSource{
			ConfigMap: &corev1.ConfigMapVolumeSource{
				LocalObjectReference: corev1.LocalObjectReference{Name: ConfigMapName(cluster)},
			},
		},
	}
}

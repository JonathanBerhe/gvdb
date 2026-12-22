/*
Copyright 2026 GVDB.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0
*/

package controller

import (
	"slices"
	"testing"

	"gvdb/operator/internal/gvdbclient"

	appsv1 "k8s.io/api/apps/v1"
)

// rollingSTS is a data-node StatefulSet with a new revision. All its pods run.
func rollingSTS(replicas int32, partition *int32, updatedReplicas int32) *appsv1.StatefulSet {
	sts := mkSTS(replicas, partition, "r1", "r2", updatedReplicas)
	sts.Status.ReadyReplicas = replicas
	return sts
}

func rolloutStep(sts *appsv1.StatefulSet, health gvdbclient.ClusterHealth) DataNodeRolloutStep {
	return desiredDataNodePartition(sts, health, true, false)
}

// checkRolloutStep compares the step with the partition, the reason and the
// ordinals that drain. The rollout goes on.
func checkRolloutStep(t *testing.T, step DataNodeRolloutStep, partition int32, reason string, drain ...int32) {
	t.Helper()
	if step.Done || step.Partition == nil || *step.Partition != partition ||
		step.Reason != reason || !slices.Equal(step.Drain, drain) {
		t.Fatalf("got partition %s and %+v, want partition %d, reason %s and drain %v",
			fmtPartition(step.Partition), step, partition, reason, drain)
	}
}

func TestDataNodeRollout_StableParksThePartition(t *testing.T) {
	// No pod restarts before the operator drained its data node.
	step := rolloutStep(mkSTS(3, ptrI32(0), "r2", "r2", 3), healthyCluster(8, 0, 1, 2))
	if !step.Done || step.Partition == nil || *step.Partition != 3 || step.Reason != ReasonStable || step.Drain != nil {
		t.Fatalf("got %+v", step)
	}
}

func TestDataNodeRollout_OneDataNode(t *testing.T) {
	// No other data node can take the shards.
	step := rolloutStep(rollingSTS(1, nil, 0), healthyCluster(8, 0))
	if !step.Done || step.Partition != nil || step.Drain != nil {
		t.Fatalf("got %+v", step)
	}
}

func TestDataNodeRollout_PinsThePartition(t *testing.T) {
	cluster := healthyCluster(8, 0, 1, 2)
	// The StatefulSet had one replica before.
	checkRolloutStep(t, rolloutStep(rollingSTS(3, nil, 0), cluster), 3, ReasonPinningForRollout)
	// The StatefulSet had five replicas before.
	checkRolloutStep(t, rolloutStep(rollingSTS(3, ptrI32(5), 0), cluster), 3, ReasonPinningForRollout)
}

func TestDataNodeRollout_DrainsBeforeTheRestart(t *testing.T) {
	sts := rollingSTS(3, ptrI32(3), 0)
	cluster := healthyCluster(8, 0, 1, 2)
	checkRolloutStep(t, rolloutStep(sts, cluster), 3, ReasonDrainingDataNode, 2)
	step := rolloutStep(sts, withDrain(cluster, 5, 2))
	checkRolloutStep(t, step, 3, ReasonDrainingDataNode, 2)
	if step.Message != "data node 103: healthy_shards=5/8" {
		t.Fatalf("message %q", step.Message)
	}
	checkRolloutStep(t, rolloutStep(sts, withDrain(cluster, 8, 2)), 2, ReasonAdvancing, 2)
}

func TestDataNodeRollout_WaitsForThePodThatRestarts(t *testing.T) {
	cluster := healthyCluster(8, 0, 1, 2)
	// Kubernetes did not replace the pod yet.
	checkRolloutStep(t, rolloutStep(rollingSTS(3, ptrI32(2), 0), withDrain(cluster, 8, 2)), 2, ReasonWaitingForPod, 2)
	// The coordinator knows only the last heartbeat of the old pod.
	stopped := withDrain(healthyCluster(8, 0, 1, 2), 8, 2)
	stopped.Nodes[2].Ready = false
	checkRolloutStep(t, rolloutStep(rollingSTS(3, ptrI32(2), 1), stopped), 2, ReasonWaitingForPod, 2)
	// The new pod loads its data.
	starting := withDrain(healthyCluster(8, 0, 1), 8, 2)
	checkRolloutStep(t, rolloutStep(rollingSTS(3, ptrI32(2), 1), starting), 2, ReasonWaitingForPod, 2)
	// Its data node is there again, so it leaves the drain first.
	checkRolloutStep(t, rolloutStep(rollingSTS(3, ptrI32(2), 1), withDrain(cluster, 8, 2)), 2, ReasonWaitingForClusterHealth)
	// It gets its replicas back.
	checkRolloutStep(t, rolloutStep(rollingSTS(3, ptrI32(2), 1), withDrain(cluster, 5)), 2, ReasonWaitingForClusterHealth)
	checkRolloutStep(t, rolloutStep(rollingSTS(3, ptrI32(2), 1), cluster), 2, ReasonDrainingDataNode, 1)
	// The last pod.
	checkRolloutStep(t, rolloutStep(rollingSTS(3, ptrI32(0), 3), withDrain(cluster, 8, 0)), 0, ReasonWaitingForPod)
}

func TestDataNodeRollout_AScaleUpDoesNotDrain(t *testing.T) {
	// The StatefulSet had three replicas. The two new pods are not there yet.
	checkRolloutStep(t, rolloutStep(rollingSTS(5, ptrI32(1), 2), healthyCluster(8, 0, 1, 2)), 1, ReasonWaitingForPod)
}

func TestDataNodeRollout_WaitsForAHealthyCluster(t *testing.T) {
	sts := rollingSTS(3, ptrI32(3), 0)
	cluster := healthyCluster(8, 0, 1, 2)

	degraded := cluster
	degraded.ClusterStatus = "degraded"
	checkRolloutStep(t, rolloutStep(sts, degraded), 3, ReasonWaitingForClusterHealth)
	// A drain that runs goes on.
	checkRolloutStep(t, rolloutStep(sts, withDrain(degraded, 8, 2)), 3, ReasonWaitingForClusterHealth, 2)

	checkRolloutStep(t, rolloutStep(sts, healthyCluster(8, 1, 2)), 3, ReasonWaitingForClusterHealth)
	other := healthyCluster(8, 1, 2)
	other.Nodes = append(other.Nodes, gvdbclient.NodeHealth{NodeID: 101, Ready: true})
	checkRolloutStep(t, rolloutStep(sts, other), 3, ReasonWaitingForClusterHealth)

	// No coordinator answers, or the answer says nothing about the data nodes.
	checkRolloutStep(t, rolloutStep(sts, gvdbclient.ClusterHealth{}), 3, ReasonWaitingForClusterHealth)
	checkRolloutStep(t, rolloutStep(sts, healthyCluster(8)), 3, ReasonWaitingForClusterHealth)
	// One pod is down, but nobody knows which one.
	sts.Status.ReadyReplicas = 2
	checkRolloutStep(t, rolloutStep(sts, gvdbclient.ClusterHealth{}), 3, ReasonWaitingForClusterHealth)
}

func TestDataNodeRollout_ADownPodRestartsAtOnce(t *testing.T) {
	// The new revision can be the repair, so the health of the cluster does not
	// matter.
	sts := rollingSTS(3, ptrI32(3), 0)
	sts.Status.ReadyReplicas = 1
	down := withDrain(healthyCluster(8, 0), 2)
	down.ClusterStatus = "critical"
	checkRolloutStep(t, rolloutStep(sts, down), 2, ReasonAdvancing)
}

func TestDataNodeRollout_WaitsForTheCoordinators(t *testing.T) {
	sts := rollingSTS(3, ptrI32(3), 0)
	step := desiredDataNodePartition(sts, healthyCluster(8, 0, 1, 2), false, false)
	checkRolloutStep(t, step, 3, ReasonWaitingForCoordinatorRollout)
}

func TestDataNodeRollout_WaitsForTheScaleDown(t *testing.T) {
	// Three data nodes, and only the first one stays. It must take the shards,
	// so its own drain ends.
	cluster := withDrain(healthyCluster(8, 0, 1, 2), 0, 0, 1, 2)
	step := desiredDataNodePartition(rollingSTS(3, ptrI32(1), 2), cluster, true, true)
	checkRolloutStep(t, step, 1, ReasonWaitingForDataNodeScale)
}

/*
Copyright 2026 GVDB.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0
*/

package controller

import (
	"fmt"

	"gvdb/operator/internal/gvdbclient"

	appsv1 "k8s.io/api/apps/v1"
)

// DataNodeRolloutStep is the desired next state of the data-node rollout.
type DataNodeRolloutStep struct {
	// Partition is the value the reconciler should write to
	// spec.updateStrategy.rollingUpdate.partition. nil means "unpin".
	Partition *int32

	// Drain has the ordinal of the pod that must have no shards: the next one
	// that restarts, or the one that restarts now.
	Drain []int32

	// Done is true when the rollout is complete or not in progress.
	Done bool

	// Reason is a short machine-readable string for the
	// ConditionDataNodeRolloutReady condition.
	Reason string

	// Message is an optional detail for the condition. Empty when Reason says
	// everything.
	Message string
}

// Reasons of ConditionDataNodeRolloutReady that the coordinator rollout
// (rollout.go) does not have.
const (
	// ReasonWaitingForCoordinatorRollout: the coordinators restart. They must
	// move the shards of the data nodes, so the data nodes wait for them.
	ReasonWaitingForCoordinatorRollout = "WaitingForCoordinatorRollout"

	// ReasonWaitingForDataNodeScale: data nodes go away. Their shards move to
	// the ones that stay, so none of these restarts now.
	ReasonWaitingForDataNodeScale = "WaitingForDataNodeScale"

	// ReasonWaitingForClusterHealth: a node or a shard is not healthy, or no
	// coordinator answers.
	ReasonWaitingForClusterHealth = "WaitingForClusterHealth"

	// ReasonDrainingDataNode: the next data node gives its shards to the other
	// data nodes.
	ReasonDrainingDataNode = "DrainingDataNode"
)

// desiredDataNodePartition computes the next step of the rolling update of the
// data nodes. Kubernetes restarts the pods with an ordinal at or above the
// partition. The partition stays at the number of replicas between two
// rollouts, so no pod restarts before the operator says so.
//
// For each pod, from the highest ordinal down:
//
//  1. Wait until the cluster is healthy and all data nodes are ready. The data
//     node that restarted before has its replicas again then.
//  2. Drain the data node of the pod.
//  3. When all shards are healthy without it, lower the partition. The data
//     node stays in the drain until it is ready again.
//
// A pod that is down restarts without these steps, because the new revision can
// be its repair.
//
// The rollout path is the only writer of the partition of this StatefulSet. The
// render layer does not set it (operator/internal/render/datanode.go).
func desiredDataNodePartition(
	sts *appsv1.StatefulSet,
	health gvdbclient.ClusterHealth,
	coordinatorRolloutReady bool,
	scaleDown bool,
) DataNodeRolloutStep {
	replicas := int32(1)
	if sts.Spec.Replicas != nil {
		replicas = *sts.Spec.Replicas
	}

	// No other data node can take the shards.
	if replicas <= 1 {
		return DataNodeRolloutStep{Done: true, Reason: ReasonStable}
	}

	if sts.Status.UpdateRevision == "" ||
		sts.Status.UpdateRevision == sts.Status.CurrentRevision {
		return DataNodeRolloutStep{Partition: &replicas, Done: true, Reason: ReasonStable}
	}

	partition := int32(0)
	if rs := sts.Spec.UpdateStrategy.RollingUpdate; rs != nil && rs.Partition != nil {
		partition = *rs.Partition
	}

	// The partition is too high after a scale-down, and it is missing when the
	// StatefulSet had one replica before.
	if partition > replicas || (partition == 0 && sts.Status.UpdatedReplicas == 0) {
		return DataNodeRolloutStep{Partition: &replicas, Reason: ReasonPinningForRollout}
	}

	// hold keeps the partition. A drain of the pod goes on when it runs.
	hold := func(pod int32, reason, message string) DataNodeRolloutStep {
		step := DataNodeRolloutStep{Partition: &partition, Reason: reason, Message: message}
		if isDraining(health, pod) {
			step.Drain = []int32{pod}
		}
		return step
	}

	// The zero value of ClusterHealth. It says nothing about the cluster.
	if health.ClusterStatus == "" {
		return DataNodeRolloutStep{Partition: &partition, Reason: ReasonWaitingForClusterHealth,
			Message: "no coordinator answers"}
	}

	if partition < replicas &&
		(sts.Status.UpdatedReplicas < replicas-partition || !isDataNodeReady(health, partition)) {
		return hold(partition, ReasonWaitingForPod,
			fmt.Sprintf("data node %d restarts", dataNodeID(partition)))
	}

	next := partition - 1
	if next < 0 {
		// Kubernetes ends the rollout.
		return DataNodeRolloutStep{Partition: &partition, Reason: ReasonWaitingForPod}
	}
	if scaleDown {
		// The next pod can be the one that must take the shards.
		return DataNodeRolloutStep{Partition: &partition, Reason: ReasonWaitingForDataNodeScale}
	}
	if !coordinatorRolloutReady {
		return hold(next, ReasonWaitingForCoordinatorRollout, "")
	}

	restart := func() DataNodeRolloutStep {
		step := hold(next, ReasonAdvancing, "")
		step.Partition = &next
		return step
	}
	// A new leader does not know the data nodes for a moment. Kubernetes tells
	// this apart from a pod that is down.
	if !isDataNodeReady(health, next) && sts.Status.ReadyReplicas < replicas {
		return restart()
	}

	shards := fmt.Sprintf("healthy_shards=%d/%d", health.HealthyShards, health.TotalShards)
	if health.ClusterStatus != "healthy" {
		return hold(next, ReasonWaitingForClusterHealth,
			fmt.Sprintf("cluster_status=%q %s", health.ClusterStatus, shards))
	}
	for ordinal := range replicas {
		if !isDataNodeReady(health, ordinal) || (ordinal != next && isDraining(health, ordinal)) {
			return hold(next, ReasonWaitingForClusterHealth,
				fmt.Sprintf("data node %d is not ready", dataNodeID(ordinal)))
		}
	}
	if !isDraining(health, next) {
		if !health.AllShardsHealthy() {
			return hold(next, ReasonWaitingForClusterHealth, shards)
		}
		step := hold(next, ReasonDrainingDataNode, fmt.Sprintf("data node %d", dataNodeID(next)))
		step.Drain = []int32{next}
		return step
	}
	if !health.AllShardsHealthy() {
		return hold(next, ReasonDrainingDataNode,
			fmt.Sprintf("data node %d: %s", dataNodeID(next), shards))
	}
	return restart()
}

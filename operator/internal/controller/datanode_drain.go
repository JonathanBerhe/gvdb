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

	"gvdb/operator/internal/gvdbclient"

	appsv1 "k8s.io/api/apps/v1"
)

// A data node must give its shards to the other data nodes before its pod
// stops. The operator tells the coordinator which nodes must do that
// (SetDrainingNodes), and the coordinator moves the shards. A pod can stop when
// its node is in ClusterHealth.DrainingNodeIDs and every shard is healthy,
// because the coordinator counts only the copies on nodes that do not drain.
//
// The rollout drains one data node at a time. The scale-down drains all the
// data nodes that go away at once, so no shard moves twice.

// DataNodeBaseNodeID is the node ID of the data-node pod with ordinal 0. The
// startup script of the data node uses the same rule (render/datanode.go).
const DataNodeBaseNodeID = 101

func dataNodeID(ordinal int32) uint32 {
	return uint32(DataNodeBaseNodeID + ordinal) //nolint:gosec // an ordinal is not negative
}

func isDraining(health gvdbclient.ClusterHealth, ordinal int32) bool {
	return slices.Contains(health.DrainingNodeIDs, dataNodeID(ordinal))
}

// isDataNodeReady reports whether the coordinator gets heartbeats from the data
// node and the node takes work.
func isDataNodeReady(health gvdbclient.ClusterHealth, ordinal int32) bool {
	return slices.ContainsFunc(health.Nodes, func(n gvdbclient.NodeHealth) bool {
		return n.NodeID == dataNodeID(ordinal) && n.IsDataNode && n.Ready
	})
}

// dataNodesToRemove returns the ordinals of the pods that a cluster with
// specReplicas data nodes does not have any more. A pod that still stops is one
// of them.
func dataNodesToRemove(sts *appsv1.StatefulSet, specReplicas int32) []int32 {
	pods := sts.Status.Replicas
	if sts.Spec.Replicas != nil {
		pods = max(pods, *sts.Spec.Replicas)
	}
	var ordinals []int32
	for ordinal := specReplicas; ordinal < pods; ordinal++ {
		ordinals = append(ordinals, ordinal)
	}
	return ordinals
}

// drainingNodeIDs returns the sorted node IDs of the ordinals, each one once.
func drainingNodeIDs(ordinals ...int32) []uint32 {
	ids := make([]uint32, 0, len(ordinals))
	for _, ordinal := range ordinals {
		ids = append(ids, dataNodeID(ordinal))
	}
	slices.Sort(ids)
	return slices.Compact(ids)
}

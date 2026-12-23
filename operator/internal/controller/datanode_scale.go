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
)

// DataNodeScaleAction is the single next action the data-node scale
// reconciler should take this pass.
type DataNodeScaleAction string

const (
	// DataNodeScaleStable: the StatefulSet has the desired number of replicas.
	DataNodeScaleStable DataNodeScaleAction = "Stable"

	// DataNodeScaleGrowing: write the desired number at once. New data nodes put
	// no shard at risk.
	DataNodeScaleGrowing DataNodeScaleAction = "Growing"

	// DataNodeScaleDraining: the data nodes that go away give their shards to
	// the ones that stay. Hold spec.replicas.
	DataNodeScaleDraining DataNodeScaleAction = "Draining"

	// DataNodeScaleShrinking: no shard needs the data nodes that go away. Write
	// the desired number.
	DataNodeScaleShrinking DataNodeScaleAction = "Shrinking"

	// DataNodeScaleWaitingForHealth: no coordinator answers, so nobody knows
	// where the shards are. Hold spec.replicas.
	DataNodeScaleWaitingForHealth DataNodeScaleAction = "WaitingForHealth"
)

// Reasons of ConditionDataNodeScaleReady. ReasonStable (rollout.go),
// ReasonDrainingDataNode and ReasonWaitingForClusterHealth (datanode_rollout.go)
// have the same meaning here.
const (
	ReasonScalingUp   = "ScalingUp"
	ReasonScalingDown = "ScalingDown"
)

// DataNodeScaleStep says what the scale reconciler does in this pass.
type DataNodeScaleStep struct {
	Action DataNodeScaleAction

	// Replicas is the value for spec.replicas of the StatefulSet. It is the
	// current value when the action holds it.
	Replicas int32

	// Reason is the machine-readable code for the condition.
	Reason string

	// Message carries human-readable detail for the condition.
	Message string
}

// desiredDataNodeScaleStep compares the desired number of data nodes with the
// one of the StatefulSet. A scale-down waits until the coordinator drains every
// data node that goes away and all shards are healthy without them. So it does
// not matter whether these pods still run, and a rollout does not have to end
// first.
func desiredDataNodeScaleStep(
	specReplicas int32,
	currentReplicas int32,
	health gvdbclient.ClusterHealth,
) DataNodeScaleStep {
	switch {
	case currentReplicas == specReplicas:
		return DataNodeScaleStep{
			Action: DataNodeScaleStable, Replicas: specReplicas, Reason: ReasonStable,
			Message: fmt.Sprintf("data-node StatefulSet at %d replicas", specReplicas),
		}
	case currentReplicas < specReplicas:
		return DataNodeScaleStep{
			Action: DataNodeScaleGrowing, Replicas: specReplicas, Reason: ReasonScalingUp,
			Message: fmt.Sprintf("from %d to %d data nodes", currentReplicas, specReplicas),
		}
	case health.ClusterStatus == "":
		return DataNodeScaleStep{
			Action: DataNodeScaleWaitingForHealth, Replicas: currentReplicas,
			Reason: ReasonWaitingForClusterHealth, Message: "no coordinator answers",
		}
	}

	draining := health.AllShardsHealthy()
	for ordinal := specReplicas; ordinal < currentReplicas; ordinal++ {
		draining = draining && isDraining(health, ordinal)
	}
	if !draining {
		return DataNodeScaleStep{
			Action: DataNodeScaleDraining, Replicas: currentReplicas, Reason: ReasonDrainingDataNode,
			Message: fmt.Sprintf("data nodes %d to %d: healthy_shards=%d/%d",
				dataNodeID(specReplicas), dataNodeID(currentReplicas-1),
				health.HealthyShards, health.TotalShards),
		}
	}
	return DataNodeScaleStep{
		Action: DataNodeScaleShrinking, Replicas: specReplicas, Reason: ReasonScalingDown,
		Message: fmt.Sprintf("from %d to %d data nodes", currentReplicas, specReplicas),
	}
}

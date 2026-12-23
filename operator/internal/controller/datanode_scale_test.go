/*
Copyright 2026 GVDB.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0
*/

package controller

import (
	"testing"

	"gvdb/operator/internal/gvdbclient"
)

func checkScaleStep(t *testing.T, step DataNodeScaleStep, action DataNodeScaleAction, replicas int32) {
	t.Helper()
	if step.Action != action || step.Replicas != replicas {
		t.Fatalf("got %+v, want %s with %d replicas", step, action, replicas)
	}
	if step.Reason == "" || step.Message == "" {
		t.Fatalf("the condition has no reason or no message: %+v", step)
	}
}

func TestDataNodeScale_Stable(t *testing.T) {
	checkScaleStep(t, desiredDataNodeScaleStep(3, 3, healthyCluster(8, 0, 1, 2)), DataNodeScaleStable, 3)
	// Without scale work, a coordinator that does not answer is no problem.
	checkScaleStep(t, desiredDataNodeScaleStep(3, 3, gvdbclient.ClusterHealth{}), DataNodeScaleStable, 3)
}

func TestDataNodeScale_GrowsAtOnce(t *testing.T) {
	checkScaleStep(t, desiredDataNodeScaleStep(5, 3, healthyCluster(8, 0, 1, 2)), DataNodeScaleGrowing, 5)
	// The main render creates the StatefulSet with one replica, and no
	// coordinator runs yet.
	checkScaleStep(t, desiredDataNodeScaleStep(3, 1, gvdbclient.ClusterHealth{}), DataNodeScaleGrowing, 3)
}

func TestDataNodeScale_ShrinkWaitsForTheDrain(t *testing.T) {
	cluster := healthyCluster(8, 0, 1, 2, 3, 4)

	// The coordinator does not know about the scale-down yet, so healthy shards
	// can be on the data nodes that go away.
	checkScaleStep(t, desiredDataNodeScaleStep(3, 5, cluster), DataNodeScaleDraining, 5)
	checkScaleStep(t, desiredDataNodeScaleStep(3, 5, withDrain(cluster, 8, 4)), DataNodeScaleDraining, 5)

	step := desiredDataNodeScaleStep(3, 5, withDrain(cluster, 6, 3, 4))
	checkScaleStep(t, step, DataNodeScaleDraining, 5)
	if step.Message != "data nodes 104 to 105: healthy_shards=6/8" {
		t.Fatalf("message %q", step.Message)
	}

	checkScaleStep(t, desiredDataNodeScaleStep(3, 5, withDrain(cluster, 8, 3, 4)), DataNodeScaleShrinking, 3)
}

func TestDataNodeScale_ShrinkOfADownDataNode(t *testing.T) {
	// Its replicas are on other data nodes.
	down := healthyCluster(8, 0, 1)
	down.ClusterStatus = "degraded"
	checkScaleStep(t, desiredDataNodeScaleStep(2, 3, withDrain(down, 8, 2)), DataNodeScaleShrinking, 2)
	// Nobody else has the data of two shards.
	checkScaleStep(t, desiredDataNodeScaleStep(2, 3, withDrain(down, 6, 2)), DataNodeScaleDraining, 3)
}

func TestDataNodeScale_ShrinkWithoutCollections(t *testing.T) {
	cluster := healthyCluster(0, 0, 1, 2)
	checkScaleStep(t, desiredDataNodeScaleStep(1, 3, withDrain(cluster, 0, 1, 2)), DataNodeScaleShrinking, 1)
}

func TestDataNodeScale_ShrinkNeedsACoordinator(t *testing.T) {
	checkScaleStep(t, desiredDataNodeScaleStep(3, 5, gvdbclient.ClusterHealth{}), DataNodeScaleWaitingForHealth, 5)
}

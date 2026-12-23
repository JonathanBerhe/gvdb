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
)

// healthyCluster has a ready data node for each ordinal, and all its shards are
// healthy.
func healthyCluster(totalShards uint32, dataNodeOrdinals ...int32) gvdbclient.ClusterHealth {
	nodes := make([]gvdbclient.NodeHealth, 0, len(dataNodeOrdinals))
	for _, o := range dataNodeOrdinals {
		nodes = append(nodes, gvdbclient.NodeHealth{NodeID: dataNodeID(o), Ready: true, IsDataNode: true})
	}
	return gvdbclient.ClusterHealth{
		ClusterStatus: "healthy",
		TotalShards:   totalShards,
		HealthyShards: totalShards,
		Nodes:         nodes,
	}
}

// withDrain returns the health with the data nodes that drain and the number of
// healthy shards.
func withDrain(h gvdbclient.ClusterHealth, healthyShards uint32, ordinals ...int32) gvdbclient.ClusterHealth {
	h.HealthyShards = healthyShards
	h.DrainingNodeIDs = drainingNodeIDs(ordinals...)
	return h
}

func TestDataNodesToRemove(t *testing.T) {
	for _, tc := range []struct {
		name            string
		spec, sts, pods int32
		want            []int32
	}{
		{"same number", 3, 3, 3, nil},
		{"scale-up", 5, 3, 3, nil},
		{"scale-down", 2, 4, 4, []int32{2, 3}},
		{"the pods still stop", 2, 2, 4, []int32{2, 3}},
		{"the pods did not start", 2, 4, 1, []int32{2, 3}},
	} {
		sts := mkSTS(tc.sts, nil, "r1", "r1", tc.sts)
		sts.Status.Replicas = tc.pods
		if got := dataNodesToRemove(sts, tc.spec); !slices.Equal(got, tc.want) {
			t.Errorf("%s: got %v, want %v", tc.name, got, tc.want)
		}
	}
}

func TestDrainingNodeIDs(t *testing.T) {
	// The rollout and the scale-down can name the same data node.
	if got := drainingNodeIDs(4, 2, 4, 3); !slices.Equal(got, []uint32{103, 104, 105}) {
		t.Fatalf("got %v", got)
	}
	if got := drainingNodeIDs(); len(got) != 0 {
		t.Fatalf("got %v", got)
	}
}

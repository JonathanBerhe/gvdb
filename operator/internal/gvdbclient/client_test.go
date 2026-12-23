/*
Copyright 2026 GVDB.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0
*/

package gvdbclient

import (
	"context"
	"reflect"
	"testing"

	pb "gvdb/operator/internal/gvdbpb"
)

// drainCoordinator has eight shards. Each data node that drains has two of them.
type drainCoordinator struct {
	pb.UnimplementedInternalServiceServer
	draining []uint32
}

func (s *drainCoordinator) SetDrainingNodes(
	_ context.Context, req *pb.SetDrainingNodesRequest,
) (*pb.SetDrainingNodesResponse, error) {
	s.draining = req.GetNodeIds()
	return &pb.SetDrainingNodesResponse{}, nil
}

func (s *drainCoordinator) GetClusterHealth(
	context.Context, *pb.GetClusterHealthRequest,
) (*pb.GetClusterHealthResponse, error) {
	node := func(id uint32, kind pb.NodeType, status pb.NodeStatus) *pb.NodeInfo {
		return &pb.NodeInfo{NodeId: id, NodeType: kind, Status: status}
	}
	return &pb.GetClusterHealthResponse{
		ClusterStatus:   "healthy",
		TotalShards:     8,
		HealthyShards:   8 - 2*uint32(len(s.draining)),
		DrainingNodeIds: s.draining,
		Nodes: []*pb.NodeInfo{
			node(101, pb.NodeType_NODE_TYPE_DATA_NODE, pb.NodeStatus_NODE_STATUS_READY),
			node(102, pb.NodeType_NODE_TYPE_DATA_NODE, pb.NodeStatus_NODE_STATUS_DRAINING),
			node(201, pb.NodeType_NODE_TYPE_QUERY_NODE, pb.NodeStatus_NODE_STATUS_READY),
		},
	}, nil
}

func TestCoordinatorClient_DrainingNodes(t *testing.T) {
	cluster := newTestCluster(t, "cluster")
	client, err := DialCoordinator(startCoordinator(t, cluster, &drainCoordinator{}), cluster)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = client.Close() }()

	want := ClusterHealth{
		ClusterStatus: "healthy", TotalShards: 8, HealthyShards: 8,
		Nodes: []NodeHealth{
			{NodeID: 101, Ready: true, IsDataNode: true},
			{NodeID: 102, IsDataNode: true},
			{NodeID: 201, Ready: true},
		},
	}
	check := func(allShardsHealthy bool) {
		t.Helper()
		got, err := client.FetchClusterHealth(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(got, want) || got.AllShardsHealthy() != allShardsHealthy {
			t.Fatalf("got %+v, want %+v", got, want)
		}
	}
	check(true)

	if err := client.SetDrainingNodes(context.Background(), []uint32{105, 104}); err != nil {
		t.Fatal(err)
	}
	want.HealthyShards = 4
	want.DrainingNodeIDs = []uint32{104, 105}
	check(false)
}

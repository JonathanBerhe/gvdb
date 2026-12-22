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
	"testing"

	"gvdb/operator/internal/gvdbclient"
)

// fakeCoordinator knows the leader. Only the leader answers with the health.
type fakeCoordinator struct {
	id, leader int32
}

func (f fakeCoordinator) FetchLeaderInfo(context.Context) (gvdbclient.LeaderInfo, error) {
	return gvdbclient.LeaderInfo{LeaderID: f.leader}, nil
}

func (f fakeCoordinator) FetchClusterHealth(context.Context) (gvdbclient.ClusterHealth, error) {
	if f.id != f.leader {
		return gvdbclient.ClusterHealth{}, errors.New("not the leader")
	}
	return gvdbclient.ClusterHealth{LastRebalanceUnixMs: 42}, nil
}

func TestFetchCoordinatorStatus(t *testing.T) {
	down := errors.New("down")
	fetch := func(pods map[string]fakeCoordinator) (*gvdbclient.LeaderInfo, *gvdbclient.ClusterHealth) {
		return fetchCoordinatorStatus(context.Background(), []string{"a", "b", "c"},
			func(target string) (coordinatorStatusClient, error) {
				pod, ok := pods[target]
				if !ok {
					return nil, down
				}
				return pod, nil
			})
	}

	leader, health := fetch(map[string]fakeCoordinator{"b": {id: 2, leader: 3}, "c": {id: 3, leader: 3}})
	if leader == nil || leader.LeaderID != 3 {
		t.Fatalf("leader: got %+v, want node 3", leader)
	}
	if health == nil || health.LastRebalanceUnixMs != 42 {
		t.Fatalf("health: got %+v, want the health that the leader knows", health)
	}

	// The leader is down, and the others did not elect a new one yet.
	leader, health = fetch(map[string]fakeCoordinator{"a": {id: 1, leader: 3}, "b": {id: 2, leader: 3}})
	if leader == nil || leader.LeaderID != 3 || health != nil {
		t.Fatalf("got leader %+v and health %+v, want node 3 and no health", leader, health)
	}

	if leader, health = fetch(nil); leader != nil || health != nil {
		t.Fatalf("got leader %+v and health %+v from pods that are down", leader, health)
	}
}

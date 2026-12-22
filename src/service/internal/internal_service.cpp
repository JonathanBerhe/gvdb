// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0
//
// InternalService: the cluster-internal gRPC service. The coordinator and
// the data nodes serve the same proto service, and each RPC uses the parts
// that its program provides. coordinator_handlers.cpp and
// data_node_handlers.cpp hold the two groups of RPCs.

#include "service/internal/internal_service.h"
#include "cluster/coordinator/coordinator.h"
#include "cluster/coordinator/node_registry.h"
#include "common/logger.h"
#include "consensus/raft_node.h"

namespace gvdb::service {

InternalService::InternalService(std::shared_ptr<cluster::ShardManager> shard_manager,
                                 std::shared_ptr<storage::ISegmentStore> segment_store,
                                 std::shared_ptr<compute::QueryExecutor> query_executor,
                                 InternalServiceOptions options)
    : shard_manager_(std::move(shard_manager)),
      segment_store_(std::move(segment_store)),
      query_executor_(std::move(query_executor)),
      node_registry_(std::move(options.node_registry)),
      coordinator_(std::move(options.coordinator)),
      raft_node_(std::move(options.raft_node)),
      backup_manager_(std::move(options.backup_manager)),
      restore_manager_(std::move(options.restore_manager)),
      primary_term_tracker_(options.primary_term_tracker),
      running_write_limit_(options.running_write_limit),
      shard_write_gate_(options.shard_write_gate) {
  common::Logger::Instance().Info(
      "InternalService initialized (node_registry={}, coordinator={}, raft_node={})",
      node_registry_ != nullptr ? "yes" : "no", coordinator_ != nullptr ? "yes" : "no",
      raft_node_ != nullptr ? "yes" : "no");
}

InternalService::~InternalService() {
  common::Logger::Instance().Info("InternalService shutting down");
}

}  // namespace gvdb::service

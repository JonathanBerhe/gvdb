// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#pragma once

#include <cstdint>
#include <string>
#include "internal.pb.h"

namespace gvdb::test {

// A data node as its heartbeat describes it. NodeRegistry::UpdateNode adds it
// to the cluster.
inline proto::internal::NodeInfo DataNodeInfo(
    uint32_t id, const std::string& address,
    proto::internal::NodeStatus status = proto::internal::NodeStatus::NODE_STATUS_READY) {
  proto::internal::NodeInfo info;
  info.set_node_id(id);
  info.set_node_type(proto::internal::NodeType::NODE_TYPE_DATA_NODE);
  info.set_status(status);
  info.set_grpc_address(address);
  return info;
}

}  // namespace gvdb::test

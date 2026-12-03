// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#pragma once

#include <chrono>
#include <cstdint>
#include <memory>
#include <string>

#include "absl/status/statusor.h"
#include "consensus/raft_config.h"
#include "consensus/raft_peer_client.h"
#include "internal.grpc.pb.h"
#include "rpc/internal_tls.h"

namespace gvdb::cluster {

// IRaftPeerClient over the internal gRPC API: GetLeaderInfo and JoinCluster
// on the InternalService of another coordinator. Each call opens a new
// channel with the mutual TLS of `tls`, so the client keeps no other state
// and is thread-safe.
class GrpcRaftPeerClient : public consensus::IRaftPeerClient {
 public:
  explicit GrpcRaftPeerClient(std::shared_ptr<const rpc::InternalTls> tls);

  absl::StatusOr<LeaderInfo> GetLeaderInfo(const std::string& address,
                                           std::chrono::milliseconds timeout) override;

  absl::StatusOr<JoinReply> JoinCluster(const std::string& address, int32_t node_id,
                                        const std::string& raft_endpoint,
                                        std::chrono::milliseconds timeout) override;

 private:
  [[nodiscard]] std::unique_ptr<proto::internal::InternalService::Stub> NewStub(
      const std::string& address) const;

  std::shared_ptr<const rpc::InternalTls> tls_;
};

// The Raft TLS of a coordinator: the NuRaft contexts of the cluster
// certificate in `tls`. The functions keep `tls` alive while NuRaft runs,
// because the contexts use its certificate.
consensus::RaftTls MakeRaftTls(const std::shared_ptr<const rpc::InternalTls>& tls);

}  // namespace gvdb::cluster

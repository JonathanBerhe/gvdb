// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#include "cluster/coordinator/raft_peer_client.h"

#include <grpcpp/grpcpp.h>

#include <utility>

#include "internal.grpc.pb.h"
#include "rpc/proto_conversions.h"

namespace gvdb::cluster {

GrpcRaftPeerClient::GrpcRaftPeerClient(std::shared_ptr<const rpc::InternalTls> tls)
    : tls_(std::move(tls)) {}

std::unique_ptr<proto::internal::InternalService::Stub> GrpcRaftPeerClient::NewStub(
    const std::string& address) const {
  return proto::internal::InternalService::NewStub(tls_->MakeChannel(address));
}

absl::StatusOr<consensus::IRaftPeerClient::GroupInfo> GrpcRaftPeerClient::GetGroup(
    const std::string& address, std::chrono::milliseconds timeout) {
  auto stub = NewStub(address);
  const proto::internal::GetRaftMembershipRequest req;
  proto::internal::GetRaftMembershipResponse resp;
  grpc::ClientContext ctx;
  ctx.set_deadline(std::chrono::system_clock::now() + timeout);

  auto status = stub->GetRaftMembership(&ctx, req, &resp);
  if (!status.ok()) return rpc::FromGrpcStatus(status);
  GroupInfo group{.leader_id = resp.current_leader_id(), .member_ids = {}};
  group.member_ids.reserve(resp.members_size());
  for (const auto& member : resp.members()) {
    group.member_ids.push_back(static_cast<int32_t>(member.node_id()));
  }
  return group;
}

absl::StatusOr<consensus::IRaftPeerClient::JoinReply> GrpcRaftPeerClient::JoinCluster(
    const std::string& address, int32_t node_id, const std::string& raft_endpoint,
    std::chrono::milliseconds timeout) {
  auto stub = NewStub(address);
  proto::internal::JoinClusterRequest req;
  req.set_node_id(static_cast<uint32_t>(node_id));
  req.set_raft_advertise_address(raft_endpoint);
  proto::internal::JoinClusterResponse resp;
  grpc::ClientContext ctx;
  ctx.set_deadline(std::chrono::system_clock::now() + timeout);

  auto status = stub->JoinCluster(&ctx, req, &resp);
  if (!status.ok()) return rpc::FromGrpcStatus(status);
  return JoinReply{resp.success(), resp.message(), resp.current_leader_id()};
}

consensus::RaftTls MakeRaftTls(const std::shared_ptr<const rpc::InternalTls>& tls) {
  return {.new_server_context = [tls] { return tls->NewServerSslContext(); },
          .new_client_context = [tls] { return tls->NewClientSslContext(); }};
}

}  // namespace gvdb::cluster

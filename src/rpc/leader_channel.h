// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#pragma once

#include <grpcpp/grpcpp.h>

#include <chrono>
#include <memory>
#include <string>

#include "internal.grpc.pb.h"
#include "rpc/internal_tls.h"

namespace gvdb::rpc {

// The service name that a coordinator reports in the gRPC health protocol. It
// is SERVING while the coordinator is the leader.
inline constexpr char kLeaderHealthService[] = "gvdb.coordinator.leader";

// The channel to the coordinator that is the leader. Only the leader has the
// current registry, and the other coordinators refuse most calls. The channel
// connects to all of them and sends each call to the one that reports
// kLeaderHealthService. A server without the health service gets calls too.
//
// `target` is one gRPC target for all coordinators:
//   - host:port or dns:///host:port, where the host name has one address for
//     each coordinator, such as a headless Service of Kubernetes
//   - ipv4:10.0.0.1:50051,10.0.0.2:50051
//
// When there is no leader, a call waits for the next one, so it needs a
// deadline. When the leader gives its role away during a call, a call that only
// reads gets up to 4 more tries. Every other call fails with UNAVAILABLE.
std::shared_ptr<grpc::Channel> MakeLeaderChannel(const InternalTls& tls, const std::string& target);

// The time limit of a lookup at the leader: a read from its memory. An election
// takes less time than this.
inline constexpr std::chrono::seconds kLeaderLookupTimeout{3};

// Calls `method` of the leader with that limit. UNAVAILABLE without an answer
// in time.
template <typename Request, typename Response>
grpc::Status LookUpAtLeader(proto::internal::InternalService::Stub& leader,
                            grpc::Status (proto::internal::InternalService::Stub::*method)(
                                grpc::ClientContext*, const Request&, Response*),
                            const Request& request, Response* response) {
  grpc::ClientContext context;
  context.set_deadline(std::chrono::system_clock::now() + kLeaderLookupTimeout);
  auto status = (leader.*method)(&context, request, response);
  if (status.error_code() == grpc::StatusCode::DEADLINE_EXCEEDED) {
    return grpc::Status(grpc::StatusCode::UNAVAILABLE,
                        "The leader of the coordinators did not answer");
  }
  return status;
}

}  // namespace gvdb::rpc

// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#pragma once

#include <grpcpp/grpcpp.h>

#include <memory>
#include <string>

namespace gvdb::rpc {

// The channel of a connection between two GVDB processes: a coordinator, a
// data node, a query node or the proxy. Every internal client creates its
// channel here, so the transport security of internal traffic is set in one
// place. tools/check_layers.py fails when other code creates a gRPC channel.
//
// The channels use plaintext credentials today.
std::shared_ptr<grpc::Channel> MakeInternalChannel(const std::string& target);

// Like MakeInternalChannel(target), with channel arguments, for example the
// DNS arguments of BuildDnsChannelArgs().
std::shared_ptr<grpc::Channel> MakeInternalChannel(const std::string& target,
                                                   const grpc::ChannelArguments& args);

}  // namespace gvdb::rpc

// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#include "rpc/internal_channel.h"

namespace gvdb::rpc {

namespace {

std::shared_ptr<grpc::ChannelCredentials> InternalCredentials() {
  return grpc::InsecureChannelCredentials();
}

}  // namespace

std::shared_ptr<grpc::Channel> MakeInternalChannel(const std::string& target) {
  return grpc::CreateChannel(target, InternalCredentials());
}

std::shared_ptr<grpc::Channel> MakeInternalChannel(const std::string& target,
                                                   const grpc::ChannelArguments& args) {
  return grpc::CreateCustomChannel(target, InternalCredentials(), args);
}

}  // namespace gvdb::rpc

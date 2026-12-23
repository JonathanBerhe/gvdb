// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#pragma once

#include <grpcpp/grpcpp.h>

#include <string>
#include <string_view>

// The names that the audit log and the metrics give to a call and its status.

namespace gvdb::rpc {

// The method of a full gRPC method name: "Insert" for
// "/gvdb.proto.VectorDBService/Insert".
std::string OperationName(std::string_view full_method);

// The name of a status code, for example "INVALID_ARGUMENT".
const char* StatusCodeName(grpc::StatusCode code);

}  // namespace gvdb::rpc

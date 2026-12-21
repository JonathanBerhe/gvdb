// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#pragma once

#include <cstddef>

namespace gvdb::rpc {

// The largest gRPC message that a GVDB server or an internal channel accepts.
// The gRPC default for a received message is 4 MB.
inline constexpr int kMaxMessageBytes = 256 * 1024 * 1024;

// A segment can be larger than one message, so it travels as a stream of
// SegmentPart messages with at most this many bytes of data each.
inline constexpr std::size_t kSegmentPartBytes = std::size_t{1024} * 1024;

}  // namespace gvdb::rpc

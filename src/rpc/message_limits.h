// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#pragma once

#include <cstddef>

namespace gvdb::rpc {

// The largest gRPC message that an internal channel accepts. The gRPC default
// is 4 MB. The limit of a server is server.max_message_size_mb.
inline constexpr int kMaxMessageBytes = 256 * 1024 * 1024;

// A segment can be larger than one message, so it travels as a stream of
// SegmentPart messages with at most this many bytes of data each. A server can
// have a message limit of 1 MB, so a part is smaller than that.
inline constexpr std::size_t kSegmentPartBytes = std::size_t{512} * 1024;

}  // namespace gvdb::rpc

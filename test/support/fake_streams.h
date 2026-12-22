// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0
//
// Client ends of gRPC streams without a server, for fakes of a gRPC client.

#pragma once

#include <grpcpp/grpcpp.h>

#include <cstddef>
#include <functional>
#include <utility>
#include <vector>

namespace gvdb::test {

// Returns the given messages one after another, then the status.
template <typename Message>
class FakeClientReader final : public grpc::ClientReaderInterface<Message> {
 public:
  explicit FakeClientReader(std::vector<Message> messages, grpc::Status status = grpc::Status::OK)
      : messages_(std::move(messages)), status_(std::move(status)) {}

  bool NextMessageSize(uint32_t* size) override {
    if (next_ == messages_.size()) return false;
    *size = static_cast<uint32_t>(messages_[next_].ByteSizeLong());
    return true;
  }
  bool Read(Message* message) override {
    if (next_ == messages_.size()) return false;
    *message = messages_[next_++];
    return true;
  }
  void WaitForInitialMetadata() override {}
  grpc::Status Finish() override { return status_; }

 private:
  std::vector<Message> messages_;
  std::size_t next_ = 0;
  grpc::Status status_;
};

// Keeps the written messages. Finish passes them to `on_finish`, together
// with whether the client ended the stream with WritesDone, and returns its
// status. After `accepted` messages a write fails, as on a call that the
// server ended.
template <typename Message>
class FakeClientWriter final : public grpc::ClientWriterInterface<Message> {
 public:
  using OnFinish = std::function<grpc::Status(const std::vector<Message>& messages, bool complete)>;

  explicit FakeClientWriter(OnFinish on_finish, std::size_t accepted = SIZE_MAX)
      : on_finish_(std::move(on_finish)), accepted_(accepted) {}

  using grpc::ClientWriterInterface<Message>::Write;
  bool Write(const Message& message, grpc::WriteOptions /*options*/) override {
    if (messages_.size() == accepted_) return false;
    messages_.push_back(message);
    return true;
  }
  bool WritesDone() override {
    complete_ = true;
    return true;
  }
  grpc::Status Finish() override { return on_finish_(messages_, complete_); }

 private:
  OnFinish on_finish_;
  std::size_t accepted_;
  std::vector<Message> messages_;
  bool complete_ = false;
};

}  // namespace gvdb::test

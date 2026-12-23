// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#pragma once

#include <cstdint>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <utility>

#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "consensus/replicated_document.h"

namespace gvdb::test {

// The document of a Raft group without Raft. Every coordinator of a test gets
// its own member, and the test elects the leader.
class SharedDocument {
 public:
  // What happens to the next write of the leader. The writes after it work.
  enum class NextWrite {
    kWorks,
    kRefused,     // fails, and the old document counts
    kLost,        // gets no answer, and the old document counts
    kUnanswered,  // gets no answer, and the new document counts
  };

  class Member final : public consensus::IReplicatedDocument {
   public:
    explicit Member(SharedDocument& group) : group_(group) {}

    std::optional<uint64_t> LeaderTerm() const override {
      const std::scoped_lock lock(group_.mutex_);
      return group_.leader_ == this ? std::optional(group_.term_) : std::nullopt;
    }

    absl::StatusOr<std::string> Read(uint64_t term) override {
      const std::scoped_lock lock(group_.mutex_);
      if (!Leads(term)) return absl::UnavailableError("not the leader");
      ++group_.reads_;
      return group_.document_;
    }

    absl::Status Write(uint64_t term, const std::string& document) override {
      const std::scoped_lock lock(group_.mutex_);
      if (!Leads(term)) return absl::UnavailableError("not the leader");
      const auto next = std::exchange(group_.next_write_, NextWrite::kWorks);
      if (next == NextWrite::kRefused) return absl::UnavailableError("not the leader any more");
      if (next != NextWrite::kLost) group_.document_ = document;
      if (next != NextWrite::kWorks) return absl::DeadlineExceededError("no answer in time");
      return absl::OkStatus();
    }

   private:
    bool Leads(uint64_t term) const { return group_.leader_ == this && group_.term_ == term; }

    SharedDocument& group_;
  };

  std::shared_ptr<Member> AddMember() { return std::make_shared<Member>(*this); }

  // Starts a new term.
  void Elect(const std::shared_ptr<Member>& member) {
    const std::scoped_lock lock(mutex_);
    ++term_;
    leader_ = member.get();
  }
  // The group has no leader until the next Elect() or Resume().
  void StepDown() {
    const std::scoped_lock lock(mutex_);
    leader_ = nullptr;
  }
  // The member leads again in the same term.
  void Resume(const std::shared_ptr<Member>& member) {
    const std::scoped_lock lock(mutex_);
    leader_ = member.get();
  }

  void SetNextWrite(NextWrite next) {
    const std::scoped_lock lock(mutex_);
    next_write_ = next;
  }

  std::string document() const {
    const std::scoped_lock lock(mutex_);
    return document_;
  }
  void set_document(std::string document) {
    const std::scoped_lock lock(mutex_);
    document_ = std::move(document);
  }
  int reads() const {
    const std::scoped_lock lock(mutex_);
    return reads_;
  }

 private:
  mutable std::mutex mutex_;
  std::string document_;
  uint64_t term_ = 0;
  const Member* leader_ = nullptr;
  NextWrite next_write_ = NextWrite::kWorks;
  int reads_ = 0;
};

}  // namespace gvdb::test

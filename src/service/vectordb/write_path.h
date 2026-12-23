// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#pragma once

#include <grpcpp/grpcpp.h>

#include <array>
#include <cstdint>
#include <memory>
#include <mutex>
#include <span>
#include <string>
#include <vector>

#include "absl/functional/function_ref.h"
#include "cluster/datanode/primary_term_tracker.h"
#include "compute/query_executor.h"
#include "core/status.h"
#include "core/types.h"
#include "rpc/primary_term_header.h"
#include "service/vectordb/collection_resolver.h"
#include "service/vectordb/segment_locator.h"
#include "storage/backup/shard_write_gate.h"
#include "storage/segment/index_builder.h"
#include "storage/segment/segment.h"
#include "storage/segment/segment_store.h"
#include "vectordb.pb.h"

namespace gvdb::service {

// The write side of VectorDBService: the write gate, the writes into the
// segments of a collection, and the invalidation of the query cache. The
// handlers check the permission and the request shape first, then call
// these functions. The functions take proto requests but no gRPC context,
// so tests call them without a server.
//
// Each write function clears the cached query results of the collection
// when it changed a segment, also when it fails after it wrote part of the
// request. A search after the write then does not get a result that the
// cache kept from before the write.
//
// The resolver and the locator must outlive the write path. The tracker, the
// gate of the backups and the index builder are optional.
class WritePath {
 public:
  WritePath(std::shared_ptr<storage::ISegmentStore> segment_store,
            std::shared_ptr<compute::QueryExecutor> query_executor, ICollectionResolver& resolver,
            SegmentLocator& locator, cluster::PrimaryTermTracker* primary_term_tracker,
            storage::ShardWriteGate* shard_write_gate,
            std::shared_ptr<storage::IndexBuilder> index_builder);

  // The running writes of a request, one for each shard that it writes to. A
  // backup and a primary swap wait for them. They must end on the thread of
  // the request.
  struct RunningWrite {
    storage::ShardWriteGate::RunningWrite for_backup;
    cluster::PrimaryTermTracker::RunningWrite for_swap;
  };
  using RunningWrites = std::vector<RunningWrite>;

  // Waits when the index builds of the collection are far behind the writes
  // (IndexBuilder::PaceWrite). A write of new vectors calls this before
  // BeginWrite, because a backup and a primary swap wait for running writes.
  void WaitForIndexBuilds(const std::string& collection_name, size_t bytes) const;

  // The gate of one write to the vectors `ids`. It checks the shard of every
  // id, with the hash that the proxy uses (core::ShardIndexForVector). The
  // proxy sends the ids of one shard in a request, but another client can mix
  // shards, and this node is not the primary of every shard. The caller keeps
  // `running` until the write ends: a primary swap waits for it before the
  // last copy of the shard, and a backup before its copy.
  //
  // The function waits while a backup copies the shard. After that:
  //
  //   - The resolver has no segment for the collection: OK, so that the
  //     handler returns its own error.
  //   - No tracker (single node, query node, tests): OK.
  //   - A malformed term header: INVALID_ARGUMENT.
  //   - A stale term, or this node is not the primary: ABORTED. A request
  //     without a term header needs the primary at any term.
  //   - The tracker does not know the shard: FAILED_PRECONDITION.
  [[nodiscard]] grpc::Status BeginWrite(const rpc::PrimaryTermFromHeader& header,
                                        const std::string& collection_name,
                                        std::span<const uint64_t> ids,
                                        RunningWrites* running) const;

  // The ids of the vectors of a request.
  [[nodiscard]] static std::vector<uint64_t> IdsOf(
      const google::protobuf::RepeatedPtrField<proto::VectorWithId>& vectors);

  // The same gate for a write to each of the shards 0 to num_shards - 1.
  [[nodiscard]] grpc::Status BeginWriteToAll(const rpc::PrimaryTermFromHeader& header,
                                             uint32_t num_shards, RunningWrites* running) const;

  // Writes an Insert request, or one message of a StreamInsert. It runs
  // CheckRequest (request_checks.h), WaitForIndexBuilds and BeginWrite.
  // Then it groups the vectors by shard, splits each shard batch into ranges
  // that fit an empty segment, and writes each range to a writable segment
  // of the collection, with metadata, sparse vectors and TTL. Sets
  // `inserted` to the number of written vectors.
  [[nodiscard]] grpc::Status Insert(const rpc::PrimaryTermFromHeader& header,
                                    const proto::InsertRequest& request, size_t* inserted);

  // Writes each vector of `request` so that the collection holds one copy of
  // its id. A vector that a segment holds is replaced in that segment. A new
  // vector goes to a writable segment, like in Insert. When an id comes twice
  // in the request, the later entry wins.
  //
  // A sealed segment cannot change, so an id that a sealed segment holds
  // gives FAILED_PRECONDITION. This check, and the checks of the vectors, run
  // before the first write.
  [[nodiscard]] grpc::Status Upsert(const proto::UpsertRequest& request,
                                    storage::Segment::UpsertResult* result);

  struct DeleteOutcome {
    uint64_t deleted_count = 0;
    std::vector<core::VectorId> not_found_ids;
  };

  // Deletes each id from the segment of the collection that holds it.
  [[nodiscard]] grpc::Status Delete(const proto::DeleteRequest& request, DeleteOutcome* outcome);

  // Replaces or merges the metadata of one vector in the segment that holds
  // it. When no segment holds the id, or the segment rejects the update, it
  // sets `updated` false and the error text in `response`.
  [[nodiscard]] grpc::Status UpdateMetadata(const proto::UpdateMetadataRequest& request,
                                            proto::UpdateMetadataResponse* response);

 private:
  [[nodiscard]] grpc::Status BeginWriteToShard(const rpc::PrimaryTermFromHeader& header,
                                               uint32_t shard_id, RunningWrites* running) const;

  // Calls `write` with a growing segment of the shard that has room for
  // `bytes`. Another request can fill or seal that segment before `write` uses
  // it. `write` fails then, and runs again with the next segment.
  [[nodiscard]] absl::Status WriteToShard(core::CollectionId collection_id, uint32_t shard_index,
                                          size_t bytes,
                                          absl::FunctionRef<absl::Status(storage::Segment&)> write);

  // Drops the cached query results of the collection.
  void InvalidateCache(core::CollectionId collection_id) const;

  // The end of an insert or upsert that wrote `count` vectors, also of one
  // that failed after some of them: drops the cached query results and counts
  // the vectors in the metrics.
  void FinishWrite(core::CollectionId collection_id, const std::string& collection_name,
                   size_t count) const;

  std::shared_ptr<storage::ISegmentStore> segment_store_;
  std::shared_ptr<compute::QueryExecutor> query_executor_;
  ICollectionResolver& resolver_;
  SegmentLocator& locator_;
  cluster::PrimaryTermTracker* primary_term_tracker_;
  storage::ShardWriteGate* shard_write_gate_;
  std::shared_ptr<storage::IndexBuilder> index_builder_;

  // Upserts, deletes and metadata updates of one collection run one after
  // another (the name picks the mutex). Otherwise two upserts of the same new
  // id can both find no copy, and each one adds its own.
  std::array<std::mutex, 16> change_mutexes_;
  std::mutex& ChangeMutex(const std::string& collection_name) {
    return change_mutexes_[std::hash<std::string>{}(collection_name) % change_mutexes_.size()];
  }
};

}  // namespace gvdb::service

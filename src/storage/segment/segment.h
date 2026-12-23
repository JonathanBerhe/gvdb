// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#pragma once

#include <atomic>
#include <chrono>
#include <iosfwd>
#include <memory>
#include <mutex>
#include <optional>
#include <shared_mutex>
#include <span>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include "absl/container/flat_hash_map.h"
#include "absl/container/inlined_vector.h"
#include "absl/functional/function_ref.h"
#include "core/filter.h"
#include "core/interfaces.h"
#include "core/metadata.h"
#include "core/rank_fusion.h"
#include "core/sparse_vector.h"
#include "core/status.h"
#include "core/types.h"
#include "core/vector.h"
#include "storage/segment/hybrid_indexes.h"
#include "storage/segment/scalar_index.h"
#include "storage/segment/segment_log.h"

namespace gvdb::storage {

// Forward declarations
class Segment;

// ============================================================================
// Segment - Manages vector data for a single segment
// ============================================================================
// A segment represents a unit of data storage that goes through lifecycle:
// GROWING -> SEALING -> SEALED -> (optionally) FLUSHED
//
// Only a GROWING segment takes new vectors. In every state, a client can
// delete, replace and update the vectors that the segment has.
//
// Thread-safety: All operations are thread-safe using shared_mutex
class Segment {
 public:
  // Constructor
  Segment(core::SegmentId id, core::CollectionId collection_id, core::Dimension dimension,
          core::MetricType metric, size_t max_segment_size = kMaxSegmentSize);

  // Disable copy and move (contains mutex)
  Segment(const Segment&) = delete;
  Segment& operator=(const Segment&) = delete;
  Segment(Segment&&) = delete;
  Segment& operator=(Segment&&) = delete;

  ~Segment() = default;

  // An id for a segment that a data node makes itself. It is random, because
  // the data nodes copy segments to each other and a copy replaces the segment
  // with the same id.
  [[nodiscard]] static core::SegmentId NewId();

  // ========== Data Operations ==========

  // Add vectors to segment (only valid for GROWING state)
  [[nodiscard]] absl::Status AddVectors(
      const std::vector<core::Vector>& vectors, const std::vector<core::VectorId>& ids,
      const std::unordered_map<uint64_t, int64_t>& expiry_entries = {});

  // Add vectors with metadata to segment (only valid for GROWING state)
  [[nodiscard]] absl::Status AddVectorsWithMetadata(
      const std::vector<core::Vector>& vectors, const std::vector<core::VectorId>& ids,
      const std::vector<core::Metadata>& metadata,
      const std::unordered_map<uint64_t, int64_t>& expiry_entries = {});

  // Read specific vectors by ID (fails if any ID not found)
  [[nodiscard]] absl::StatusOr<std::vector<core::Vector>> ReadVectors(
      const std::vector<core::VectorId>& ids) const;

  // Get vectors by ID with metadata (returns partial results)
  struct GetVectorsResult {
    std::vector<core::VectorId> found_ids;
    std::vector<core::Vector> found_vectors;
    std::vector<core::Metadata> found_metadata;
    std::vector<core::VectorId> not_found_ids;
  };
  [[nodiscard]] GetVectorsResult GetVectors(const std::vector<core::VectorId>& ids,
                                            bool include_metadata) const;

  // The ids of `ids` that this segment holds, in any state. An expired vector
  // does not count. It reads the segment once for any number of ids.
  [[nodiscard]] std::vector<core::VectorId> HeldIds(const std::unordered_set<uint64_t>& ids) const;

  // Delete vectors by ID
  struct DeleteVectorsResult {
    uint64_t deleted_count = 0;
    std::vector<core::VectorId> not_found_ids{};
  };
  [[nodiscard]] absl::StatusOr<DeleteVectorsResult> DeleteVectors(
      const std::vector<core::VectorId>& ids);

  // Update metadata for a vector
  [[nodiscard]] absl::Status UpdateMetadata(core::VectorId id, const core::Metadata& metadata,
                                            bool merge);

  // Search for nearest neighbors (requires index to be built)
  [[nodiscard]] absl::StatusOr<core::SearchResult> Search(const core::Vector& query, int k) const;

  // Search with metadata filtering (requires index to be built). The caller
  // parses the filter once per request (core::FilterParser::parse).
  [[nodiscard]] absl::StatusOr<core::SearchResult> SearchWithFilter(
      const core::Vector& query, int k, const core::FilterNode& filter) const;

  // The words to look for in the string values of a metadata field.
  struct TextQuery {
    std::string field;
    std::string text;
  };

  // The candidates of this segment for each query of a hybrid search, at most
  // `count` per query and the best first (core/rank_fusion.h). A null query
  // gives none. An expired vector is never a candidate, and with a `filter`,
  // only a vector that matches it is one. The first text query of a field and
  // the first sparse query after a change of the segment build an index.
  [[nodiscard]] absl::StatusOr<core::HybridCandidates> SearchHybrid(
      const core::Vector* dense_query, const TextQuery* text_query,
      const core::SparseVector* sparse_query, size_t count,
      const core::FilterNode* filter = nullptr) const;

  // Upsert: insert or replace vector. A replaced vector loses its old
  // metadata, sparse vector and expiry time, and takes the ones of the call.
  // FailedPrecondition for a new vector when the state is not GROWING.
  struct UpsertResult {
    uint64_t inserted_count = 0;
    uint64_t updated_count = 0;
  };
  [[nodiscard]] absl::StatusOr<UpsertResult> UpsertVectors(
      const std::vector<core::Vector>& vectors, const std::vector<core::VectorId>& ids,
      const std::vector<core::Metadata>& metadata,
      const std::unordered_map<uint64_t, core::SparseVector>& sparse = {},
      const std::unordered_map<uint64_t, int64_t>& expiry_entries = {});

  // Range search: the vectors within distance radius, nearest first. Keeps the
  // nearest max_results of them, or all of them when max_results is 0.
  [[nodiscard]] absl::StatusOr<core::SearchResult> SearchRange(const core::Vector& query,
                                                               float radius,
                                                               size_t max_results = 1000) const;

  // Range search with metadata filter, parsed by the caller
  [[nodiscard]] absl::StatusOr<core::SearchResult> SearchRangeWithFilter(
      const core::Vector& query, float radius, const core::FilterNode& filter,
      size_t max_results = 1000) const;

  // Get metadata for a vector. NotFound for an expired vector.
  [[nodiscard]] absl::StatusOr<core::Metadata> GetMetadata(core::VectorId id) const;

  // ========== State Management ==========

  // TTL: sweep expired vectors from GROWING segment (returns count deleted)
  size_t SweepExpired();

  // Add vectors with sparse data alongside dense vectors and metadata
  [[nodiscard]] absl::Status AddVectorsWithSparse(
      const std::vector<core::Vector>& vectors, const std::vector<core::VectorId>& ids,
      const std::vector<core::Metadata>& metadata,
      const std::unordered_map<uint64_t, core::SparseVector>& sparse,
      const std::unordered_map<uint64_t, int64_t>& expiry_entries = {});

  // Seal the segment (transition from GROWING to SEALED)
  // This builds the index. The segment is SEALING during the build: it takes no
  // new vectors, and each search scans the vectors. After an error the segment
  // is GROWING again.
  [[nodiscard]] absl::Status Seal(std::unique_ptr<core::IVectorIndex> index);

  // Builds the index of a sealed segment that came without one, from another
  // node or from the disk. A segment works without an index: it stays sealed,
  // and each search scans the vectors.
  [[nodiscard]] absl::Status BuildMissingIndex(std::unique_ptr<core::IVectorIndex> index);

  // Flush segment data to persistent storage: the index, a small text file
  // with the index type, and vectors.bin in the byte format of
  // SerializeToBytes (vectors, ids, metadata, sparse vectors, expiry times).
  // They have the segment as the index build found it. The file changes.log has
  // the later changes. A flushed segment without changes does not have it.
  // Does nothing for a segment that is already flushed to this folder.
  [[nodiscard]] absl::Status Flush(const std::string& base_path);

  // The files of a flushed segment, for a backup or an upload.
  struct FlushedFiles {
    // No rebuild replaces the files before the end of this lock. The thread
    // that got it must end it, before the segment goes away.
    std::shared_lock<std::shared_mutex> lock;
    bool has_changes = false;
  };
  // Writes a copy of changes.log to `changes_path` when the segment has
  // changes, because the file can grow. NotFound when the segment is not
  // flushed, or when a rebuild replaces its files now.
  [[nodiscard]] absl::StatusOr<FlushedFiles> KeepFiles(const std::string& changes_path) const;

  [[nodiscard]] bool IsFlushed() const;

  // Whether more than kRebuildPercent of the base of a flushed segment are old:
  // a change deleted or replaced the vectors, or they expired. They still take
  // memory and disk space, and each search skips them.
  [[nodiscard]] bool NeedsRebuild() const;
  static constexpr size_t kRebuildPercent = 20;

  // Make a growing segment again from its log, <base_path>/segment_<id>/wal.log.
  // The segment keeps the log for its next changes.
  [[nodiscard]] static absl::StatusOr<std::unique_ptr<Segment>> LoadFromLog(
      const std::string& base_path, core::SegmentId id, size_t max_segment_size);

  // Load segment from persistent storage
  [[nodiscard]] static absl::StatusOr<std::unique_ptr<Segment>> Load(const std::string& base_path,
                                                                     core::SegmentId id);

  // ========== Serialization for Replication and Flush ==========

  // Serialize segment data to bytes (for network transfer), with all changes
  [[nodiscard]] absl::StatusOr<std::string> SerializeToBytes() const;

  // Only the changes after `version`, for a sealed copy that has this version.
  // Nothing when the copy needs the whole segment: this segment is growing, its
  // base is newer, or it does not know the version. A copy with changes that
  // this segment never had has such a version.
  [[nodiscard]] std::optional<std::string> SerializeChanges(uint64_t version) const;

  // Makes the changes of SerializeChanges, all of them or none. The segment
  // then has the content and the version of the other one. FailedPrecondition
  // when it is growing or does not have the version `version`.
  [[nodiscard]] absl::Status ApplyCopiedChanges(uint64_t version, std::string bytes);

  // Deserialize segment data from bytes and create segment
  [[nodiscard]] static absl::StatusOr<std::unique_ptr<Segment>> DeserializeFromBytes(
      const std::string& bytes_data);

  // Rebind this segment to a different collection_id. ONLY valid in the
  // restore path, where a freshly-recreated target collection has a
  // different collection_id than the one captured in the backup. For the
  // cluster, all of its data is new, so it gets a new first version. Must
  // be called before AddReplicatedSegment (segment is not yet installed
  // anywhere), and must not be called on a SEALED segment that already
  // serves queries.
  void SetCollectionIdForRestore(core::CollectionId collection_id);

  // Rebind this segment to a different segment_id. Same restore-only
  // contract as SetCollectionIdForRestore: callable on a yet-uninstalled
  // segment so a restored backup doesn't collide with segment_ids that
  // are still in use on the target node (a different live collection
  // can occupy the original id space).
  void SetSegmentIdForRestore(core::SegmentId segment_id);

  // Get all vector IDs in this segment
  [[nodiscard]] std::vector<core::VectorId> GetAllVectorIds() const;

  // ========== Accessors ==========

  [[nodiscard]] core::SegmentId GetId() const { return id_; }
  [[nodiscard]] core::CollectionId GetCollectionId() const { return collection_id_; }
  // The shard of the collection that all vectors of the segment belong to.
  [[nodiscard]] uint32_t GetShardIndex() const { return shard_index_; }
  // This function, GetVectorCount and GetVersion do not take the lock of the
  // segment, so a heartbeat does not wait for a write.
  [[nodiscard]] core::SegmentState GetState() const { return state_.load(); }
  [[nodiscard]] core::Dimension GetDimension() const { return dimension_; }
  [[nodiscard]] core::MetricType GetMetric() const { return metric_; }
  [[nodiscard]] core::IndexType GetIndexType() const { return index_type_; }
  [[nodiscard]] size_t GetVectorCount() const { return vector_count_.load(); }
  // The number of vectors that an index of this segment has. It counts the
  // vectors that a change deleted or replaced after the seal.
  [[nodiscard]] size_t GetIndexedCount() const;
  // A number that each change of the content replaces with a greater one. A
  // copy of the segment has the same version, so two copies with the same
  // version have the same content, and the copy with the greater version has
  // the later change. Only expired vectors can differ, because each copy
  // sweeps them itself. The version is 0 before the first change.
  [[nodiscard]] uint64_t GetVersion() const { return version_.load(); }
  // The version of the first change. It stays the same in each copy. A segment
  // has no data from before it.
  [[nodiscard]] uint64_t GetFirstVersion() const { return first_version_.load(); }
  // The version of a sealed segment at its seal. The files of a flush have this
  // version, apart from changes.log.
  [[nodiscard]] uint64_t GetBaseVersion() const { return base_version_.load(); }
  // The version of a change at the time `now`, after the version `version`.
  static uint64_t NextVersion(uint64_t version, std::chrono::system_clock::time_point now);
  // The lowest version of a change at the time `time`.
  static uint64_t VersionAt(std::chrono::system_clock::time_point time);
  [[nodiscard]] size_t GetMemoryUsage() const;

  // Check if segment can accept more vectors
  [[nodiscard]] bool CanAcceptWrites() const;

  // Whether a live in-memory index is attached. Segments deserialized from
  // disk or import staging carry vectors but no index until it is rebuilt.
  [[nodiscard]] bool HasIndex() const;

  // Check if a specific batch of additional_bytes would fit
  [[nodiscard]] bool CanFit(size_t additional_bytes) const;

  // Get maximum segment size (512 MB default)
  static constexpr size_t kMaxSegmentSize = size_t{512} * 1024 * 1024;  // 512 MB

  // Per-vector metadata cost charged against the segment size cap. The
  // capacity checks in AddVectorsWithMetadata/AddVectorsWithSparse and any
  // caller pre-computing batch costs must use this same figure.
  static constexpr size_t kMetadataBytesEstimate = 1024;

  // TTL sweep interval for background sweep loops
  static constexpr int kTTLSweepIntervalSeconds = 30;

  // The clock of TTL expiry, in seconds since the epoch. A writer that turns
  // a TTL into an expiry timestamp must use it, so that the timestamp
  // compares with the time the segment checks.
  [[nodiscard]] static int64_t NowEpochSeconds();

  friend class SegmentManager;

 private:
  // What a file or a copy of a segment has.
  enum class Content : uint8_t {
    kAll,      // the segment with all changes
    kBase,     // a sealed segment without the changes after its seal
    kChanges,  // only these changes
  };

  // Writes the byte format of SerializeToBytes to `out`, with kAll or kBase.
  // The caller holds mutex_, or the content is kBase.
  void WriteBytes(std::ostream& out, Content content) const;

  // Makes a log at `path` with the content of the segment. From then on, each
  // change goes to the log before it goes to memory, and a change that the
  // log cannot take is not made.
  [[nodiscard]] absl::Status StartLog(const std::string& path);
  // `content` is kAll or kChanges.
  [[nodiscard]] absl::StatusOr<std::shared_ptr<SegmentLog>> WriteLogUnlocked(
      const std::string& path, Content content) const;

  using ChangeVisitor = absl::FunctionRef<absl::Status(SegmentChange)>;
  // Gives the vectors of the segment without the ones in patch_ and the ones
  // that `skip` names to `visit`, in changes of this kind and of at most 1024
  // vectors. The caller holds the lock.
  [[nodiscard]] absl::Status VisitVectorsUnlocked(SegmentChangeKind kind,
                                                  absl::FunctionRef<bool(core::VectorId)> skip,
                                                  ChangeVisitor visit) const;
  // Gives all vectors with their current values to `visit`, as changes that add
  // them. The changes have the version of the segment. The caller holds the lock.
  [[nodiscard]] absl::Status VisitCurrentUnlocked(ChangeVisitor visit) const;
  // Remembers the current version, because another node can have a copy with
  // it. The caller holds the lock.
  void NoteCopyUnlocked() const;
  // Gives changes to `visit` that make this segment from a copy of it with the
  // version `version`. The copy is not older than the base. The changes have
  // the version of the segment. The caller holds the lock.
  [[nodiscard]] absl::Status VisitChangesUnlocked(uint64_t version, ChangeVisitor visit) const;

  // The steps of a flush. The base goes to index.faiss and vectors.bin.
  [[nodiscard]] absl::Status WriteBase(const std::string& segment_path) const;
  [[nodiscard]] absl::Status WriteMetadataFile(const std::string& segment_path) const;
  // Makes changes.log, or deletes an old one and returns null when the segment
  // has no changes. The caller holds the lock.
  [[nodiscard]] absl::StatusOr<std::shared_ptr<SegmentLog>> WriteChangesUnlocked(
      const std::string& segment_path) const;

  // Reads changes.log in the folder of a flushed segment.
  [[nodiscard]] absl::Status LoadChanges();

  // A sealed segment with the current vectors of this one as its base, without
  // the expired ones and without an index. It has the version of this segment.
  [[nodiscard]] std::unique_ptr<Segment> CopyCurrent() const;
  // Replaces the base in the files of `old`. This segment comes from its
  // CopyCurrent. The files stay valid at each moment, with the changes that
  // `old` still takes.
  [[nodiscard]] absl::Status ReplaceBaseFiles(const Segment& old) const;
  // Makes the changes that `old` took after its copy, and takes its files. No
  // one can change `old` during the call or later. After an error, `old` still
  // has its files.
  [[nodiscard]] absl::Status TakeOver(Segment& old);

  // The log, or null for a segment without one.
  [[nodiscard]] std::shared_ptr<SegmentLog> GetLog() const;

  // Deletes the log of a segment that is not flushed, because the segment is
  // dropped. From then on, the segment does not use its files.
  void DeleteLog();

  // From now on, the segment does not use its files. They stay on the disk.
  void ForgetFiles();

  // A copy that replaces this segment takes the folder of this one. No write
  // uses the folder while `take_folder` runs, and none does after it. If it
  // fails, this segment keeps its files.
  [[nodiscard]] absl::Status HandOverFolder(absl::FunctionRef<absl::Status()> take_folder);

  // Segment identification
  core::SegmentId id_;
  core::CollectionId collection_id_;
  uint32_t shard_index_;
  core::Dimension dimension_;
  core::MetricType metric_;
  // The index type of the collection, so it can be AUTO.
  core::IndexType index_type_ = core::IndexType::FLAT;
  // The type of the index in the file that a load found. It is never AUTO.
  core::IndexType saved_index_type_ = core::IndexType::FLAT;

  // State management
  mutable std::shared_mutex mutex_;
  // Keeps the files of the segment as they are. A flush and a rebuild have it
  // alone. Taken before mutex_, or without a wait.
  mutable std::shared_mutex files_mutex_;
  // Changes only under the lock.
  std::atomic<core::SegmentState> state_{core::SegmentState::GROWING};

  // Vector storage. When the segment is not GROWING, these vectors, the maps
  // with their metadata, sparse vectors and expiry times, and the index are
  // the base of the segment. The base never changes, so an index build and a
  // flush read it without the lock. The later changes are in changed_ and patch_.
  std::vector<core::Vector> vectors_;
  std::vector<core::VectorId> vector_ids_;
  // Where the vectors of an id are in vectors_. Inserts can store an id more
  // than once.
  absl::flat_hash_map<core::VectorId, absl::InlinedVector<size_t, 1>> positions_;
  // The ids that a change after the seal deleted or replaced, with the version
  // of the last change. The base has their old vectors.
  absl::flat_hash_map<core::VectorId, uint64_t> changed_;
  // The number of vectors of the base that changed_ hides.
  size_t hidden_count_{0};
  // The new values of replaced vectors, as a growing segment without a log.
  // Null before the first one.
  std::unique_ptr<Segment> patch_;

  // The number of vectors, without the hidden ones. Every change updates it.
  std::atomic<size_t> vector_count_{0};
  std::atomic<uint64_t> version_{0};
  std::atomic<uint64_t> first_version_{0};
  std::atomic<uint64_t> base_version_{0};
  // The last versions with which a copy of this segment went to another node or
  // came from one, the latest at the end. The mutex is for readers that hold
  // only a shared lock.
  static constexpr size_t kMaxCopiedVersions = 16;
  mutable std::mutex copied_versions_mutex_;
  mutable std::vector<uint64_t> copied_versions_;
  size_t memory_usage_{0};
  size_t max_segment_size_;

  // Metadata storage (maps VectorId to Metadata)
  std::unordered_map<uint64_t, core::Metadata> metadata_map_;

  // Index (for SEALED state)
  std::unique_ptr<core::IVectorIndex> index_;

  std::unordered_map<uint64_t, core::SparseVector> sparse_vectors_;

  // Made by the searches that need them. Every change drops them.
  mutable HybridIndexes hybrid_indexes_;

  // TTL: maps VectorId → Unix epoch expiry time (seconds)
  std::unordered_map<uint64_t, int64_t> expiry_map_;

  // Scalar indexes on metadata fields (built incrementally + during seal)
  ScalarIndexSet scalar_indexes_;

  // The changes on disk: all of them before the flush, and then the ones after
  // the seal. Null for a segment that is not in a store that keeps logs, and for
  // a flushed segment without changes.
  std::shared_ptr<SegmentLog> log_;
  // The folder with the files of a flushed segment, or empty.
  std::string flushed_folder_;

  // Helper methods
  [[nodiscard]] bool IsFull() const;
  // Defined here because the search loops call it once per vector.
  [[nodiscard]] bool IsExpired(uint64_t vector_id_uint, int64_t now) const {
    auto it = expiry_map_.find(vector_id_uint);
    if (it == expiry_map_.end()) return false;
    return now >= it->second;
  }
  [[nodiscard]] absl::Status ValidateVectors(const std::vector<core::Vector>& vectors,
                                             const std::vector<core::VectorId>& ids) const;
  // A load refuses metadata that is not valid, so no write can accept it.
  [[nodiscard]] static absl::Status ValidateMetadataList(std::span<const core::Metadata> metadata);

  // This segment or patch_, the one that has the current value of the id. Null
  // when the segment does not have the id. The caller holds the lock.
  [[nodiscard]] const Segment* PartWithUnlocked(core::VectorId id) const;

  // Every change of a segment has three steps: make sure that the change is
  // possible, write it to the log, apply it in memory. The caller of these
  // functions holds unique_lock.
  //
  // CommitUnlocked does the last two steps, and it gives a change without a
  // version a new one. ApplyUnlocked only does the last step, and it cannot
  // fail, so a load from the log uses it too.
  [[nodiscard]] absl::Status CommitUnlocked(SegmentChange change);
  // The same for changes that have a version. The log gets all of them or none.
  [[nodiscard]] absl::Status CommitAllUnlocked(std::span<const SegmentChange> changes);
  void ApplyUnlocked(const SegmentChange& change);
  // The last step for a segment that is not GROWING. The change deletes or
  // replaces vectors.
  void PatchUnlocked(const SegmentChange& change);
  // Moves the changes in changed_ and patch_ to the vectors, because the segment
  // is GROWING again.
  void MergePatchUnlocked();
  // The vectors in vectors_ that are expired. Caller must hold the lock.
  [[nodiscard]] std::vector<core::VectorId> ExpiredUnlocked() const;
  void InsertUnlocked(const SegmentChange& change);
  void RemoveUnlocked(std::span<const core::VectorId> ids);

  // Builds `index` from the vectors and seals the segment. An error leaves
  // the segment as it is. The segment is not GROWING, so no write changes the
  // vectors, and the build reads them without the lock.
  [[nodiscard]] absl::Status BuildIndex(std::unique_ptr<core::IVectorIndex> index);

  // The parts of the public functions that they share.
  [[nodiscard]] absl::Status Add(const std::vector<core::Vector>& vectors,
                                 const std::vector<core::VectorId>& ids,
                                 std::span<const core::Metadata> metadata,
                                 const SparseVectorMap* sparse, const ExpiryMap& expiry_entries);
  [[nodiscard]] absl::StatusOr<DeleteVectorsResult> DeleteVectorsUnlocked(
      const std::vector<core::VectorId>& ids);

  // Store or remove the sparse vector of an id, and keep memory_usage_ in
  // step. Caller must hold unique_lock.
  void SetSparseUnlocked(uint64_t id, core::SparseVector sparse);
  void EraseSparseUnlocked(uint64_t id);

  // InvalidArgument when `query` has another dimension than the segment. A
  // search checks it first: an index reads as many values as its dimension.
  [[nodiscard]] absl::Status CheckQueryDimension(const core::Vector& query) const;

  // The searches without the values in patch_. The caller holds the lock.
  [[nodiscard]] absl::StatusOr<core::SearchResult> SearchBase(const core::Vector& query,
                                                              int k) const;
  [[nodiscard]] absl::StatusOr<core::SearchResult> SearchBaseWithFilter(
      const core::Vector& query, int k, const core::FilterNode& filter) const;
  [[nodiscard]] core::SearchResult SearchBaseRange(const core::Vector& query, float radius) const;
  [[nodiscard]] absl::StatusOr<core::HybridCandidates> SearchBaseHybrid(
      const core::Vector* dense_query, const TextQuery* text_query,
      const core::SparseVector* sparse_query, size_t count, const core::FilterNode* filter) const;

  // Whether no search finds this vector of the base.
  [[nodiscard]] bool IsGone(core::VectorId id, int64_t now) const {
    return (!changed_.empty() && changed_.contains(id)) || IsExpired(core::ToUInt64(id), now);
  }

  // Compute distance between two vectors using the segment's metric
  [[nodiscard]] float ComputeDistance(const core::Vector& a, const core::Vector& b) const;

  // Sets the time at which the first vector of `result` expires. Caller must
  // hold the lock.
  void SetExpiryUnlocked(core::SearchResult& result) const;

  // Brute-force search over in-memory vectors. Caller must hold the lock.
  [[nodiscard]] absl::StatusOr<core::SearchResult> BruteForceSearchUnlocked(
      const core::Vector& query, int k) const;
};

}  // namespace gvdb::storage

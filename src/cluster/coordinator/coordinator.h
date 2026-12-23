// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#pragma once

#include <array>
#include <atomic>
#include <chrono>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <shared_mutex>
#include <string>
#include <thread>
#include <utility>
#include <vector>
#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "cluster/coordinator/internal_client.h"
#include "cluster/coordinator/node_registry.h"
#include "cluster/shard_manager.h"
#include "core/types.h"
#include "meta/collection_metadata.h"
#include "meta/node_info.h"
#include "storage/backup/backup_manager.h"
#include "storage/backup/restore_manager.h"

namespace gvdb::cluster {

// Auto-rebalance configuration. `debounce` caps how often a
// new-node event can trigger ExecuteRebalancePlan: a rolling restart of N
// pods within the window only fires one rebalance. Tests pass a very small
// value to drive the debounce path deterministically.
struct AutoRebalanceConfig {
  std::chrono::seconds debounce{60};
};

// The optional collaborators and settings of a Coordinator. They are
// defined outside the class, so that the constructor can use `= {}` as the
// default argument.
struct CoordinatorOptions {
  // Every member has a default member initializer. Clang then accepts a
  // designated initializer that leaves the member out.

  // Dials the data nodes. Null turns off distributed mode: the coordinator
  // then keeps only the registry and makes no RPC to a data node.
  std::shared_ptr<IInternalServiceClientFactory> client_factory = nullptr;
  AutoRebalanceConfig auto_rebalance{};
  // Run the multi-shard backup and restore. Null makes
  // StartBackupDistributed and StartRestoreDistributed return
  // UNIMPLEMENTED.
  std::shared_ptr<storage::BackupManager> backup_manager = nullptr;
  std::shared_ptr<storage::RestoreManager> restore_manager = nullptr;
  // The folder of the persisted registry. When it is set, every registry
  // change rewrites <registry_dir>/registry.json, and LoadRegistry reads it.
  // Empty keeps the registry in memory only.
  std::string registry_dir{};
  // Whether this coordinator is the Raft leader. The health-check loop that
  // Start() runs acts only on the leader, so the followers of a Raft group
  // do not detect failures, promote replicas or rebalance at the same time.
  // Null counts as the leader (a single coordinator, tests).
  std::function<bool()> is_leader = nullptr;
  // The time between two passes of the health-check loop.
  std::chrono::milliseconds health_check_interval{5000};
  // After this time, a consistency check starts no repair of another shard.
  // The detection of failed nodes runs in the same thread and must not wait
  // for the copies of every shard.
  std::chrono::milliseconds repair_time{5000};
  // How long a data node keeps a segment after the shard map gave its shard to
  // other nodes. A search that got its route before still reads the segment.
  std::chrono::milliseconds leftover_time{60000};
};

// Coordinator manages cluster metadata and operations
class Coordinator {
 public:
  explicit Coordinator(std::shared_ptr<ShardManager> shard_manager,
                       std::shared_ptr<NodeRegistry> node_registry,
                       CoordinatorOptions options = {});
  ~Coordinator();

  // Cluster initialization
  absl::Status Start(const std::string& bind_address);
  absl::Status Shutdown();

  // Node registration and health
  absl::Status RegisterNode(const meta::NodeInfo& node_info);
  std::vector<meta::NodeInfo> GetHealthyNodes(meta::NodeType type) const;

  // Collection management

  // Creates one segment for each shard on its primary data node. When a node
  // does not create its segment, the call fails and removes the collection
  // again.
  absl::StatusOr<core::CollectionId> CreateCollection(
      const std::string& name, core::Dimension dimension, core::MetricType metric_type,
      core::IndexType index_type, size_t replication_factor, size_t num_shards = 1);

  // Deletes the segments of the collection on each primary and replica of its
  // shards. When a node does not delete them, the call fails and the
  // collection stays, so that the caller can drop it again.
  absl::Status DropCollection(const std::string& name);
  absl::StatusOr<meta::CollectionMetadata> GetCollectionMetadata(const std::string& name) const;
  absl::StatusOr<meta::CollectionMetadata> GetCollectionMetadata(core::CollectionId id) const;
  // total_vectors is the sum of the counts in the last heartbeat of each
  // healthy data node.
  std::vector<meta::CollectionMetadata> ListCollections() const;

  // Failure detection and recovery
  void StartHealthCheckLoop();
  void StopHealthCheckLoop();

  // One pass of the checks: drain, failure, new nodes, replication and, every
  // kRepairIntervalCycles passes, consistency and leftover segments. The health
  // check loop calls it.
  void RunHealthCheckCycle();

  // Read repair: run consistency check (public for testing)
  void RunConsistencyCheck();

  // Deletes the segments that a data node does not need any more: the shard
  // map gives their shard to other nodes, or their collection was dropped. A
  // node has such segments after a rebalance, a failed copy, or when it comes
  // back after a failure. A segment stays when it can be the only good copy.
  // The health check loop calls it.
  void DeleteLeftoverSegments();

  // Copies a segment from the source node to the target node, part by part.
  // The coordinator never holds the whole segment. The copy stops at `end`.
  absl::Status ReplicateSegmentData(
      core::SegmentId segment_id, core::NodeId source_node, core::NodeId target_node,
      std::optional<std::chrono::system_clock::time_point> end = std::nullopt);

  // Handle failed node: reassign shards, promote replicas. `report` logs an
  // error when shards stay without a primary.
  void HandleFailedNode(core::NodeId failed_node_id, bool report = true);

  // Fires a debounced ExecuteRebalancePlan whenever a new healthy data
  // node appears in the registry that the coordinator hasn't seen before.
  // Runs the plan in a detached thread so it does not block the
  // health-check loop (rebalance is bounded at kMaxMovesPerCycle, but each
  // ReplicateSegmentData call can take seconds). Called from the
  // health-check loop; public so tests can drive it directly.
  void DetectNewDataNodes();

  // Public for testing: snapshot the set of data-node IDs the coordinator
  // currently considers "known" for auto-rebalance bookkeeping.
  // Tests use this to assert that new nodes are tracked and that pruning
  // on unregister works.
  std::set<core::NodeId> KnownDataNodesForTesting() const;

  // Observable state for the most recent auto-rebalance attempt.
  // Returns std::nullopt if no auto-rebalance has run yet. The returned
  // pair is (status, steady-clock timestamp of completion). Exposed for
  // dashboards, post-incident forensics, and tests that need to assert
  // a rebalance actually fired without racing on the detached worker.
  struct LastAutoRebalance {
    absl::Status status;
    // Monotonic timestamp: stable across small wall-clock jumps but reset
    // per-process. Use `completed_unix_ms` for anything that needs a wall
    // time or needs to survive (not really; still process-local) an
    // exporter restart.
    std::chrono::steady_clock::time_point completed_at;
    // Wall-clock Unix-ms captured at rebalance completion. Stable against
    // NTP adjustments AFTER the fact but of course reflects whatever time
    // the coordinator believed it was at capture. Zero when unset.
    // Exposed to operators via InternalService.GetClusterHealth so they
    // don't have to reconstruct wall time from steady_clock at read.
    int64_t completed_unix_ms = 0;
    uint32_t moves = 0;
  };
  std::optional<LastAutoRebalance> GetLastAutoRebalance() const;

  // Block until the most recent auto-rebalance worker finishes (or the
  // timeout elapses). Returns true if the worker joined within the
  // deadline. Tests use this to deterministically sequence against the
  // detached rebalance thread.
  bool WaitForAutoRebalanceIdleForTesting(std::chrono::milliseconds timeout);

  // Migrate shards off a node that has signalled NODE_STATUS_DRAINING.
  // Unlike HandleFailedNode, the draining node is still
  // alive and serving reads: we can safely promote replicas and remove
  // the draining node from the shard assignment map before its gRPC server
  // is shut down. Called from the health-check loop; safe to invoke
  // repeatedly (self-limiting: once shards are migrated, GetShardsForNode
  // returns empty and the node is unregistered).
  void HandleDrainingNode(core::NodeId draining_node_id);

  // Dynamic shard rebalancing
  // Returns the number of shards successfully moved. collection_id(0) = all.
  absl::StatusOr<uint32_t> ExecuteRebalancePlan(
      core::CollectionId collection_id = core::CollectionId(0));

  // Reset shards stuck in MIGRATING state (called on startup / after crash)
  void RecoverMigratingShards();

  // =========================================================================
  // Backup / Restore orchestration
  // =========================================================================
  //
  // Registry persistence. The collection registry (metadata, name map, id
  // counter) and the cluster shard assignments (primary, replicas,
  // primary_term) live only in memory; without persistence a coordinator
  // restart orphans every collection even though the segment data is intact
  // on the data nodes and in object storage.
  //
  // CoordinatorOptions::registry_dir enables persistence: after every
  // registry mutation the full state is atomically rewritten to
  // <dir>/registry.json. LoadRegistry restores it on startup (a missing
  // file is not an error: first boot). Call LoadRegistry before serving
  // traffic.
  absl::Status LoadRegistry();

  // Start a distributed backup of the collection. Returns the backup_id
  // immediately; the multi-shard fan-out runs asynchronously and is
  // observable via GetBackupStatus. Each shard is backed up by:
  //   1. FreezeWrites on the shard's primary
  //   2. BackupShard on the shard's primary
  //   3. UnfreezeWrites on the shard's primary
  // On any per-shard failure the partial backup is cleaned up under the
  // target prefix and the job transitions to FAILED.
  absl::StatusOr<std::string> StartBackupDistributed(const std::string& collection_name,
                                                     const storage::BackupTarget& target,
                                                     const std::string& requested_backup_id = "");

  // Start a distributed restore. If `overwrite` is true and a collection
  // with `target_collection_name` already exists, it is dropped before a
  // fresh collection is created from the backup manifest. If `overwrite`
  // is false and the target name exists, the call fails with
  // ALREADY_EXISTS.
  absl::StatusOr<std::string> StartRestoreDistributed(const storage::BackupTarget& source,
                                                      const std::string& backup_id,
                                                      const std::string& target_collection_name,
                                                      bool overwrite);

  // Status queries: pass through to the underlying BackupManager /
  // RestoreManager. Returns NotFound when the id is unknown.
  absl::StatusOr<storage::BackupJobStatus> GetDistributedBackupStatus(
      const std::string& backup_id) const;
  absl::StatusOr<storage::RestoreJobStatus> GetDistributedRestoreStatus(
      const std::string& restore_id) const;

 private:
  // Shard manager
  std::shared_ptr<ShardManager> shard_manager_;

  // Node registry (single source of truth for node state)
  std::shared_ptr<NodeRegistry> node_registry_;

  // Collection registry
  mutable std::shared_mutex collection_mutex_;
  std::map<core::CollectionId, meta::CollectionMetadata> collections_;
  std::map<std::string, core::CollectionId> collection_name_to_id_;
  // A data node that was down during a drop can still have segments of these.
  std::set<core::CollectionId> dropped_collections_;

  // Registry persistence. Empty path disables it. PersistRegistryLocked
  // requires collection_mutex_ held (shared or unique); PersistRegistry
  // takes the shared lock itself, for callers that mutate only shard
  // assignments.
  const std::string registry_path_;
  void PersistRegistryLocked() const;
  void PersistRegistry() const;

  // ID generation
  std::atomic<uint32_t> next_collection_id_{1};

  // Health check
  std::function<bool()> is_leader_;
  std::chrono::milliseconds health_check_interval_;
  std::chrono::milliseconds repair_time_;
  std::atomic<bool> running_{false};
  std::unique_ptr<std::thread> health_check_thread_;
  void HealthCheckLoop();
  [[nodiscard]] bool IsLeader() const { return !is_leader_ || is_leader_(); }
  // Marks every healthy data node that is not draining as known, so that
  // DetectNewDataNodes counts only nodes that join later.
  void SeedKnownDataNodes();
  void DetectFailedNodes();
  void DetectDrainingNodes();
  void CheckReplication();
  void CheckConsistency();

  // A shard of a collection that has replicas.
  struct ReplicatedShard {
    core::CollectionId collection_id{};
    uint32_t shard_index = 0;
    core::ShardId shard_id{};
    size_t replication_factor = 0;
  };
  // In the order of the collection ID and the shard index.
  std::vector<ReplicatedShard> ReplicatedShards() const;
  void RepairReplicas(const ReplicatedShard& shard);

  // Copies to `target` every segment of the shard that it does not have in the
  // version of `source`. Returns the number of copied segments. After an
  // error it goes on with the next segment, and it returns the first error.
  // NotFound when the source has no segment of the shard. No copy goes on
  // after `end`. The caller holds the CopyMutex of the shard.
  absl::StatusOr<size_t> CopyShard(
      core::CollectionId collection_id, uint32_t shard_index, core::NodeId source,
      core::NodeId target, std::optional<std::chrono::system_clock::time_point> end = std::nullopt);

  // The segments of a data node, by their ID.
  using NodeSegments = std::map<uint64_t, proto::internal::SegmentInfo>;
  enum class SegmentUse {
    kNeeded,    // or the coordinator does not know its collection
    kLeftover,  // the node does not need it
    kOnlyCopy,  // the shard has other nodes, but its primary does not have it
  };
  struct SegmentCheck {
    SegmentUse use = SegmentUse::kNeeded;
    std::optional<core::ShardId> shard_id{};  // empty after the drop of the collection
  };
  // `nodes` has the segments of each data node that answered.
  SegmentCheck CheckSegment(core::NodeId node_id, const proto::internal::SegmentInfo& segment,
                            const std::map<core::NodeId, NodeSegments>& nodes) const;
  std::chrono::milliseconds leftover_time_;
  // When a check saw a leftover segment first, by its node and its ID. Only the
  // health check uses it.
  std::map<std::pair<core::NodeId, uint64_t>, std::chrono::steady_clock::time_point> leftovers_;

  // Repair state
  static constexpr uint32_t kRepairIntervalCycles = 6;  // every ~30s
  uint32_t health_check_cycle_count_{0};
  // The collection and the shard index where a check stopped because its time
  // was over. The next pass of the health check goes on there.
  std::optional<std::pair<core::CollectionId, uint32_t>> next_repair_;

  // Rebalancing internals
  absl::Status ExecuteSingleMove(const ShardManager::RebalanceMove& move,
                                 core::CollectionId collection_id, uint32_t shard_index);

  // Makes `new_node` the primary of the shard at the next term.
  //
  // `old_node` is the primary until now. It gives all its data of the shard to
  // the new node, for every collection of the shard, also for the ones without
  // replicas:
  //   1. The new node gets a copy while the old node still takes writes.
  //   2. PausePrimary: the old node refuses new writes and waits for the
  //      running ones.
  //   3. The new node gets what changed since the first copy.
  //   4. PreparePromote: the new node takes writes at the new term. Then the
  //      shard map names it, and RouteQuery sends the writes to it.
  // When a step fails, the old node stays the primary and takes writes again,
  // and the caller can try again later.
  //
  // `old_node` is kInvalidNodeId after a failure of the primary. The new node
  // then goes on with the data that it has.
  absl::Status TransferPrimary(core::ShardId shard_id, core::NodeId old_node,
                               core::NodeId new_node);
  // The swap from a primary that runs.
  absl::Status SwapPrimary(core::ShardId shard_id, core::NodeId old_node, core::NodeId new_node);
  // The steps 3 and 4.
  absl::Status CopyAndPromote(core::ShardId shard_id, core::NodeId old_node, core::NodeId new_node,
                              uint64_t new_term);
  // Ends a swap that failed after the pause.
  void ResumePrimary(core::ShardId shard_id, core::NodeId old_node, core::NodeId new_node,
                     uint64_t new_term);
  // The two RPCs of a swap.
  absl::Status PauseOnNode(core::ShardId shard_id, core::NodeId node_id, core::NodeId new_primary,
                           uint64_t new_term);
  absl::Status PromoteOnNode(core::ShardId shard_id, core::NodeId node_id, uint64_t new_term);

  // The collections that use the shard, each with the index that the shard has
  // in it. The caller holds collection_mutex_.
  std::map<core::CollectionId, uint32_t> CollectionsOnShardLocked(core::ShardId shard_id) const;
  // CopyShard for each of the collections. A collection without data on the
  // source is no error.
  absl::Status CopyShards(const std::map<core::CollectionId, uint32_t>& collections,
                          core::NodeId source, core::NodeId target,
                          std::optional<std::chrono::system_clock::time_point> end);

  // Whoever copies a shard between two nodes holds its mutex. Otherwise a slow
  // copy can put old data in place of the last copy of a swap. The shard ID
  // picks the mutex.
  std::mutex& CopyMutex(core::ShardId shard_id) {
    return copy_mutexes_[core::ToUInt16(shard_id) % copy_mutexes_.size()];
  }
  std::array<std::mutex, 64> copy_mutexes_;

  static constexpr size_t kMaxMovesPerCycle = 4;
  mutable std::mutex migration_mutex_;
  std::set<core::ShardId> shards_migrating_;

  // Auto-rebalance bookkeeping.
  //
  // Lock order (to prevent nested-lock deadlock): NodeRegistry's internal
  // mutex is acquired INSIDE GetHealthyNodesByType()/GetDrainingNodes() and
  // released before we take `known_nodes_mutex_`. NEVER hold
  // `known_nodes_mutex_` while calling back into NodeRegistry.
  //
  // `known_data_nodes_` tracks IDs we've already noticed so DetectNewDataNodes
  // only fires on genuine scale-up events. `last_auto_rebalance_at_` is the
  // debounce timestamp: guarded by `known_nodes_mutex_` so external callers
  // (tests) don't race with the health-check thread. `auto_rebalance_config_`
  // is immutable after construction.
  AutoRebalanceConfig auto_rebalance_config_;
  mutable std::mutex known_nodes_mutex_;
  std::set<core::NodeId> known_data_nodes_;                         // guarded by known_nodes_mutex_
  std::chrono::steady_clock::time_point last_auto_rebalance_at_{};  // guarded by known_nodes_mutex_

  // Serializes access to the detached rebalance worker. Only one rebalance
  // is permitted in flight at a time; see `rebalance_in_flight_`. On
  // shutdown, Shutdown() joins this thread to prevent the worker from
  // touching a destroyed coordinator.
  mutable std::mutex rebalance_worker_mutex_;
  std::unique_ptr<std::thread> rebalance_worker_;
  std::atomic<bool> rebalance_in_flight_{false};

  // Last observable auto-rebalance result. Guarded by `rebalance_worker_mutex_`
  // because it is set by the worker thread and read by observers.
  std::optional<LastAutoRebalance> last_auto_rebalance_;

  // Helper methods
  core::CollectionId AllocateCollectionId();
  core::Timestamp GetCurrentTimestamp() const;

  // Client factory for distributed segment creation
  std::shared_ptr<IInternalServiceClientFactory> client_factory_;

  // Client cache for calling data nodes
  mutable std::shared_mutex client_mutex_;
  std::map<core::NodeId, std::unique_ptr<IInternalServiceClient>> data_node_clients_;

  // Get or create client for a data node
  IInternalServiceClient* GetOrCreateDataNodeClient(core::NodeId node_id);

  // Parts of CreateCollection and DropCollection. The caller holds
  // collection_mutex_. Collections share the shards of the cluster, so
  // AssignShards keeps the primary of a shard that another collection uses,
  // and ReleaseShards does not touch such a shard.
  absl::StatusOr<std::vector<core::ShardId>> AssignShards(size_t num_shards,
                                                          size_t replication_factor);
  void ReleaseShards(const meta::CollectionMetadata& metadata);
  bool IsShardInUse(core::ShardId shard_id) const;
  absl::Status CreateShardSegment(const meta::CollectionMetadata& metadata, uint32_t shard_index);
  absl::Status DeleteCollectionSegments(const meta::CollectionMetadata& metadata);
  // Without `shard_index`, every shard of the collection. Collection 0 stands
  // for all collections.
  absl::StatusOr<proto::internal::ListSegmentsResponse> ListSegmentsOnNode(
      core::CollectionId collection_id, std::optional<uint32_t> shard_index, core::NodeId node_id);
  absl::Status DeleteSegmentsOnNode(core::CollectionId collection_id, core::NodeId node_id);
  absl::Status DeleteSegmentOnNode(uint64_t segment_id, core::NodeId node_id);

  // Backup / restore engines. Null on a coordinator that doesn't host
  // backups; the public Start* methods return UNIMPLEMENTED in that case.
  std::shared_ptr<storage::BackupManager> backup_manager_;
  std::shared_ptr<storage::RestoreManager> restore_manager_;
};

}  // namespace gvdb::cluster

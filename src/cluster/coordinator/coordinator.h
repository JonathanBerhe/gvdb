// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#pragma once

#include <array>
#include <atomic>
#include <chrono>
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
#include "absl/functional/function_ref.h"
#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "cluster/coordinator/internal_client.h"
#include "cluster/coordinator/node_registry.h"
#include "cluster/coordinator/registry.h"
#include "cluster/rebalance_plan.h"
#include "cluster/shard_manager.h"
#include "consensus/replicated_document.h"
#include "core/types.h"
#include "meta/collection_metadata.h"
#include "meta/node_info.h"
#include "storage/backup/backup_manager.h"
#include "storage/backup/restore_manager.h"

namespace gvdb::cluster {

// The optional collaborators and settings of a Coordinator. They are
// defined outside the class, so that the constructor can use `= {}` as the
// default argument.
struct CoordinatorOptions {
  // Every member has a default member initializer. Clang then accepts a
  // designated initializer that leaves the member out.

  // Dials the data nodes. Null turns off distributed mode: the coordinator
  // then keeps only the registry and makes no RPC to a data node.
  std::shared_ptr<IInternalServiceClientFactory> client_factory = nullptr;
  // Run the multi-shard backup and restore. Null makes
  // StartBackupDistributed and StartRestoreDistributed return
  // UNIMPLEMENTED.
  std::shared_ptr<storage::BackupManager> backup_manager = nullptr;
  std::shared_ptr<storage::RestoreManager> restore_manager = nullptr;
  // Keeps the registry for all the coordinators. Only its leader changes the
  // registry, detects failures, promotes replicas and rebalances. Null keeps
  // the registry in memory only, and this coordinator is then always the leader
  // (tests).
  std::shared_ptr<consensus::IReplicatedDocument> document = nullptr;
  // The time between two passes of the health-check loop.
  std::chrono::milliseconds health_check_interval{5000};
  // After this time, a consistency check starts no repair of another shard.
  // The detection of failed nodes runs in the same thread and must not wait
  // for the copies of every shard.
  std::chrono::milliseconds repair_time{5000};
  // How long a data node keeps a segment after the shard map gave its shard to
  // other nodes. A search that got its route before still reads the segment.
  std::chrono::milliseconds leftover_time{60000};
  // The time between two looks at the balance of the data nodes. It also limits
  // how much the moves load the cluster.
  std::chrono::milliseconds rebalance_interval{60000};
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

  // OK when this coordinator is the leader and has the registry. Otherwise its
  // registry can be old, so it must not answer a question about it. The first
  // call of a new leader loads the registry.
  absl::Status CheckLeader();

  std::vector<meta::NodeInfo> GetHealthyNodes(meta::NodeType type) const;

  // Collection management

  // The changes of the registry fail with Unavailable when this coordinator is
  // not the leader. DeadlineExceeded means that the other coordinators did not
  // confirm the change in time. It can still take effect.

  // Creates one segment for each shard on its primary data node, and on the
  // replicas that the shard already has. When a node does not create its
  // segment, the call fails and removes the collection again. The health check
  // adds the replicas that the shard misses.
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

  // One pass of the checks: drain, failure, replication and, every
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
  // With a `known_version`, see KnownVersion, the source can send only the
  // changes after it.
  absl::Status ReplicateSegmentData(
      core::SegmentId segment_id, core::NodeId source_node, core::NodeId target_node,
      std::optional<std::chrono::system_clock::time_point> end = std::nullopt,
      uint64_t known_version = 0);

  // Handle failed node: reassign shards, promote replicas. `report` logs an
  // error when shards stay without a primary.
  void HandleFailedNode(core::NodeId failed_node_id, bool report = true);

  // Replaces the set of the data nodes that must give their shards to other
  // nodes. Such a node drains like a node that stops, but it goes on until it
  // is not in the set any more. The set is a part of the registry.
  absl::Status SetDrainingNodes(std::set<core::NodeId> nodes);

  // The shards of all collections and the last SetDrainingNodes, both from the
  // same version of the registry.
  struct ShardHealth {
    uint32_t total = 0;
    // The shards that need no node that is down or drains. Their primary and
    // their replicas are on other data nodes, as many as the replication factor
    // asks for and the number of these nodes allows.
    uint32_t healthy = 0;
    std::set<core::NodeId> draining_nodes{};
  };
  ShardHealth GetShardHealth() const;

  // Takes a node that drains out of the shard map where another node has the
  // data already: it promotes a replica for each primary of the node, and it
  // drops the node as a replica. The health check loop calls it until the node
  // has no shards any more.
  void HandleDrainingNode(core::NodeId draining_node_id);

  // Moves each shard that only draining nodes have to the data node with the
  // least data. The draining node still answers, so no write is lost. The
  // rebalance loop calls it.
  void MoveShardsOffDrainingNodes();

  // Looks at the size of each shard and moves a few shards from the data nodes
  // with more data to the ones with less. When the nodes are balanced, or while
  // a data node with shards is not available, no shard moves. The rebalance
  // loop calls it.
  struct RebalanceResult {
    absl::Status status{};  // the first error
    uint32_t moves = 0;     // the shards that moved
  };
  RebalanceResult RebalanceShards();

  // When the last shard moved to another data node, for the balance or because
  // its node drains, in Unix milliseconds. 0 before the first one.
  int64_t LastRebalanceUnixMs() const { return last_rebalance_unix_ms_; }

  // =========================================================================
  // Backup / Restore orchestration
  // =========================================================================

  // Start a distributed backup of the collection. Returns the backup_id
  // immediately; the multi-shard fan-out runs asynchronously and is
  // observable via GetBackupStatus. The primary of each shard backs it up
  // (BackupShard). On any per-shard failure the partial backup is cleaned up under the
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
  // The shard map of the registry. Only InstallRegistryLocked changes it.
  std::shared_ptr<ShardManager> shard_manager_;

  // Node registry (single source of truth for node state)
  std::shared_ptr<NodeRegistry> node_registry_;

  // The rest of the registry
  mutable std::shared_mutex collection_mutex_;
  uint32_t next_collection_id_ = 1;
  std::map<core::CollectionId, meta::CollectionMetadata> collections_;
  std::map<std::string, core::CollectionId> collection_name_to_id_;
  // A data node that was down during a drop can still have segments of these.
  std::set<core::CollectionId> dropped_collections_;
  // The addresses that the other coordinators know (Registry::node_addresses).
  std::map<core::NodeId, std::string> shared_addresses_;

  // The coordinators share the registry through this document. Every change
  // starts from a copy. The group takes the copy first, and then this
  // coordinator uses it. So no data node hears of a change that a new leader
  // does not know.
  std::shared_ptr<consensus::IReplicatedDocument> document_;
  // The term of the leader that loaded the registry above. 0 when the registry
  // can be old. Changes only with collection_mutex_ held.
  std::atomic<uint64_t> loaded_term_{0};
  // The last term with a load. It stays when loaded_term_ becomes 0.
  uint64_t last_loaded_term_ = 0;
  // The caller holds collection_mutex_, exclusively for the ones that change
  // something.
  absl::Status LoadRegistryLocked(uint64_t term);
  void InstallRegistryLocked(Registry registry);
  Registry CopyRegistryLocked() const;
  absl::Status CommitRegistryLocked(Registry registry);
  // The addresses of the nodes that have a shard in `shards`.
  std::map<core::NodeId, std::string> AddressesOf(const ShardManager& shards) const;
  // Commits the addresses that changed since the last commit.
  void ShareNodeAddresses();
  // Applies `change` to the shard map and commits it. When `change` fails,
  // nothing changes.
  absl::Status ChangeShards(absl::FunctionRef<absl::Status(ShardManager&)> change);

  // Health check
  std::chrono::milliseconds health_check_interval_;
  std::chrono::milliseconds repair_time_;
  std::atomic<bool> running_{false};
  std::unique_ptr<std::thread> health_check_thread_;
  // The loops sleep in steps of this length, so Shutdown() waits at most one
  // step instead of a whole interval.
  static constexpr std::chrono::milliseconds kSleepStep{100};
  void HealthCheckLoop();
  void DetectFailedNodes();
  void DetectDrainingNodes();
  std::optional<core::NodeId> RoutableReplica(const ShardInfo& shard) const;
  // The shards whose primary drains and that have no routable replica.
  std::set<core::ShardId> ShardsThatNeedANode() const;
  // Gives a replica to the shards that miss one, at most one to each shard.
  void CheckReplication();
  // Returns whether it tried to make a replica. `copies` is how many nodes must
  // have the shard.
  bool AddMissingReplica(core::ShardId shard_id, size_t copies);
  void CheckConsistency();

  // A shard of a collection. A data node other than the primary must have it
  // too.
  struct ReplicatedShard {
    core::CollectionId collection_id{};
    uint32_t shard_index = 0;
    core::ShardId shard_id{};
  };
  // In the order of the collection ID and the shard index.
  std::vector<ReplicatedShard> ReplicatedShards() const;
  void RepairReplicas(const ReplicatedShard& shard);

  // Copies to `target` every segment of the shard that it does not have in the
  // version of `source`. Returns the number of copied segments. After an
  // error it goes on with the next segment, and it returns the first error.
  // NotFound when the source has no segment of the shard. No copy goes on
  // after `end`. Deletes the segments of `target` that have only lost writes.
  // The caller holds the CopyMutex of the shard.
  absl::StatusOr<size_t> CopyShard(
      const ReplicatedShard& shard, core::NodeId source, core::NodeId target,
      std::optional<std::chrono::system_clock::time_point> end = std::nullopt);

  // The segments of a data node, by their ID.
  using NodeSegments = std::map<uint64_t, proto::internal::SegmentInfo>;
  // The version after which a node with this copy needs the changes. 0 when it
  // needs the whole segment, because its copy is growing and has no index.
  static uint64_t KnownVersion(const proto::internal::SegmentInfo& copy) {
    return copy.growing() ? 0 : copy.version();
  }
  absl::StatusOr<NodeSegments> SegmentsOnNode(core::NodeId node_id);

  // The change of the primary of a shard after a failure.
  struct Failover {
    core::ShardId shard_id{};
    // The healthy replica with the latest version of the most segments.
    core::NodeId new_primary{};
    struct NewerSegment {
      core::NodeId source{};
      uint64_t known_version = 0;  // Of the new primary, see KnownVersion.
    };
    // The segments that another replica has in a later version, by id.
    std::map<uint64_t, NewerSegment> newer_segments{};
    // The latest version that a healthy replica has. Empty when one of them did
    // not answer.
    std::optional<uint64_t> last_version{};
  };
  // Empty without a healthy replica. `nodes` keeps the segments of the replicas
  // for the next shard.
  std::optional<Failover> PlanFailover(const ShardInfo& shard,
                                       std::map<core::NodeId, std::optional<NodeSegments>>& nodes);
  // Gives the new primary its newer segments, before it takes writes. It goes
  // on without the ones that it does not get until `end`.
  void CopyNewerSegments(const Failover& failover, std::chrono::system_clock::time_point end);
  // Without the old primary, nobody has the writes of its last moments. A
  // segment that started longer ago than this has no copy because the
  // replication failed, and it can be the only good one.
  static constexpr std::chrono::minutes kLostWriteTime{10};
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
  // The loaded_term_ of these checks. Another leader can use a segment again.
  uint64_t leftovers_term_ = 0;

  // Repair state
  static constexpr uint32_t kRepairIntervalCycles = 6;  // every ~30s
  uint32_t health_check_cycle_count_{0};
  // The collection and the shard index where a check stopped because its time
  // was over. The next pass of the health check goes on there.
  std::optional<std::pair<core::CollectionId, uint32_t>> next_repair_;

  // The last shard that CheckReplication gave a replica. The next pass goes on
  // after it, so that a shard with a problem does not stop the others.
  std::optional<core::ShardId> last_replicated_;

  // Rebalance
  std::chrono::milliseconds rebalance_interval_;
  std::unique_ptr<std::thread> rebalance_thread_;
  // Shutdown() does not wait for the rest of a plan.
  std::atomic<bool> stopping_{false};
  std::atomic<int64_t> last_rebalance_unix_ms_{0};
  void RebalanceLoop();
  std::vector<ShardInfo> AssignedShards() const;  // the ones with a primary
  std::vector<core::NodeId> RoutableDataNodes() const;
  // The bytes of the vectors of each shard, for all its collections. The
  // primary of the shard knows them. Fails when a primary does not answer.
  absl::StatusOr<std::map<core::ShardId, uint64_t>> ShardSizes(
      const std::vector<ShardInfo>& shards);
  absl::Status MoveShard(const RebalanceMove& move);
  absl::Status MoveReplica(core::ShardId shard_id, core::NodeId source, core::NodeId target);

  // Makes `new_node` the primary of the shard at the next term.
  //
  // `old_node` is the primary until now. It gives all its data of the shard to
  // the new node, for every collection of the shard, also for the ones without
  // replicas:
  //   1. The new node gets a copy while the old node still takes writes.
  //   2. The registry reserves the new term. If this coordinator stops in one
  //      of the next steps, a new leader knows that data nodes can have it.
  //   3. PausePrimary: the old node refuses new writes and waits for the
  //      running ones.
  //   4. The new node gets what changed since the first copy.
  //   5. PreparePromote: the new node takes writes at the new term. Then the
  //      shard map names it, and RouteQuery sends the writes to it.
  // When a step fails, the old node stays the primary and takes writes again,
  // and the caller can try again later.
  //
  // `old_node` is kInvalidNodeId after a failure of the primary. The new node
  // then goes on with the data that it has (see Failover).
  absl::Status TransferPrimary(core::ShardId shard_id, core::NodeId old_node,
                               core::NodeId new_node);
  // The swap from a primary that runs.
  absl::Status SwapPrimary(core::ShardId shard_id, core::NodeId old_node, core::NodeId new_node);
  // The steps 4 and 5.
  absl::Status CopyAndPromote(core::ShardId shard_id, core::NodeId old_node, core::NodeId new_node,
                              uint64_t new_term);
  // Copies the shard with all its collections from `source` to `target`, and
  // then commits `change` of the shard map. The target also has the
  // collections that a client creates during the copy. No copy goes on after
  // `end`. The caller holds the CopyMutex of the shard.
  absl::Status CopyThenChange(core::ShardId shard_id, core::NodeId source, core::NodeId target,
                              std::optional<std::chrono::system_clock::time_point> end,
                              absl::FunctionRef<absl::Status(ShardManager&)> change);
  // Ends a swap that failed after the pause.
  void ResumePrimary(core::ShardId shard_id, core::NodeId old_node, core::NodeId new_node,
                     uint64_t new_term);
  // Commits that the next term of the shard is taken, and returns the term.
  absl::StatusOr<uint64_t> ReserveTerm(core::ShardId shard_id);
  // The two RPCs of a swap.
  absl::Status PauseOnNode(core::ShardId shard_id, core::NodeId node_id, core::NodeId new_primary,
                           uint64_t new_term);
  // Returns the first_version of the reply.
  absl::StatusOr<uint64_t> PromoteOnNode(core::ShardId shard_id, core::NodeId node_id,
                                         uint64_t new_term);
  // Makes the node the primary of a shard whose old primary failed or that has
  // none. After a failover, `last_version` is Failover::last_version.
  absl::Status ReplacePrimary(core::ShardId shard_id, core::NodeId new_node,
                              std::optional<uint64_t> last_version);

  // The collections that use the shard, each with the index that the shard has
  // in it. The caller holds collection_mutex_.
  std::map<core::CollectionId, uint32_t> CollectionsOnShardLocked(core::ShardId shard_id) const;
  // CopyShard for each of the collections. A collection without data on the
  // source is no error.
  absl::Status CopyShards(core::ShardId shard_id,
                          const std::map<core::CollectionId, uint32_t>& collections,
                          core::NodeId source, core::NodeId target,
                          std::optional<std::chrono::system_clock::time_point> end);

  // A shard takes no writes during the last copy before a new primary, so the
  // copy has a limit.
  static constexpr std::chrono::seconds kPausedCopyTime{60};

  // Whoever copies a shard between two nodes holds its mutex. Otherwise a slow
  // copy can put old data in place of the last copy of a swap. The shard ID
  // picks the mutex.
  std::mutex& CopyMutex(core::ShardId shard_id) {
    return copy_mutexes_[core::ToUInt16(shard_id) % copy_mutexes_.size()];
  }
  std::array<std::mutex, 64> copy_mutexes_;

  // Helper methods
  core::Timestamp GetCurrentTimestamp() const;

  // Client factory for distributed segment creation
  std::shared_ptr<IInternalServiceClientFactory> client_factory_;

  // Client cache for calling data nodes
  mutable std::shared_mutex client_mutex_;
  std::map<core::NodeId, std::unique_ptr<IInternalServiceClient>> data_node_clients_;

  // Get or create client for a data node
  IInternalServiceClient* GetOrCreateDataNodeClient(core::NodeId node_id);

  // The data nodes that can take shards. An error when there are fewer than
  // the copies of a shard.
  absl::StatusOr<std::vector<meta::NodeInfo>> DataNodesFor(size_t replication_factor) const;

  // Parts of CreateCollection and DropCollection. The caller holds
  // collection_mutex_. Collections share the shards of the cluster, so
  // AssignShards keeps the primary of a shard that a collection uses. It gives
  // a shard no replica, because a replica must have the data of the shard.
  // ReleaseShards takes from the shards of `metadata` the nodes that the
  // collections of `registry` do not need. Both change the shard map of
  // `registry`.
  absl::StatusOr<std::vector<core::ShardId>> AssignShards(size_t num_shards,
                                                          size_t replication_factor,
                                                          Registry& registry) const;
  static void ReleaseShards(const meta::CollectionMetadata& metadata, Registry& registry);
  // On the primary and the replicas of the shard.
  absl::Status CreateShardSegments(const meta::CollectionMetadata& metadata, uint32_t shard_index);
  absl::Status CreateSegmentOnNode(const meta::CollectionMetadata& metadata, uint32_t shard_index,
                                   core::NodeId node_id);
  // `only_empty` keeps each segment that had data. The segments of a create
  // that failed never had data. Another segment with the ID of the collection is
  // from an older collection.
  absl::Status DeleteCollectionSegments(const meta::CollectionMetadata& metadata, bool only_empty);
  // Without `shard_index`, every shard of the collection. Collection 0 stands
  // for all collections.
  absl::StatusOr<proto::internal::ListSegmentsResponse> ListSegmentsOnNode(
      core::CollectionId collection_id, std::optional<uint32_t> shard_index, core::NodeId node_id);
  absl::Status DeleteSegmentsOnNode(core::CollectionId collection_id, core::NodeId node_id,
                                    bool only_empty);
  absl::Status DeleteSegmentOnNode(uint64_t segment_id, core::NodeId node_id);

  // Backup / restore engines. Null on a coordinator that doesn't host
  // backups; the public Start* methods return UNIMPLEMENTED in that case.
  std::shared_ptr<storage::BackupManager> backup_manager_;
  std::shared_ptr<storage::RestoreManager> restore_manager_;
};

}  // namespace gvdb::cluster

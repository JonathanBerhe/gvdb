# Distributed cluster

Run GVDB as a full distributed topology for production workloads.

## Topology

A distributed GVDB cluster has four roles:

| Role | Purpose |
|------|---------|
| **Coordinator** | Cluster metadata, replicated with Raft. Use 3 replicas, so that the cluster survives the loss of one. |
| **Data node** | Sharded vector storage and indexing. Searches only its own segments. Scale horizontally for capacity. |
| **Query node** | Distributed search with fan-out and result merging. Scale for QPS. |
| **Proxy** | Client entry point, request routing, load balancing. |

Clients always talk to the proxy.

## Deploy with Helm

The chart needs [cert-manager](https://cert-manager.io) in the cluster, for the certificate of the cluster processes. If cert-manager does not run there yet, install it:

```bash
kubectl apply --server-side -f https://github.com/cert-manager/cert-manager/releases/download/v1.21.3/cert-manager.yaml
kubectl -n cert-manager wait --for=condition=Available deployment --all --timeout=180s
```

Then install the chart:

```bash
helm install gvdb oci://ghcr.io/jonathanberhe/charts/gvdb \
  --namespace gvdb --create-namespace \
  --set coordinator.replicas=3 \
  --set dataNode.replicas=3 \
  --set queryNode.replicas=2 \
  --set proxy.service.type=LoadBalancer
```

Wait for pods:

```bash
kubectl wait --for=condition=ready pod --all -n gvdb --timeout=120s
kubectl get pods -n gvdb
```

You should see 3 coordinators, 3 data nodes, 2 query nodes, and a proxy.

## Connect

```bash
kubectl port-forward -n gvdb svc/gvdb-proxy 50050:50050
```

Then from your app:

```python
from gvdb import GVDBClient
client = GVDBClient("localhost:50050")
```

In a `LoadBalancer` setup, point the client at the external IP of the `gvdb-proxy` service.

## Scale out

Add more data nodes when storage or insert throughput is the bottleneck:

```bash
helm upgrade gvdb oci://ghcr.io/jonathanberhe/charts/gvdb \
  --namespace gvdb \
  --set dataNode.replicas=5
```

Add more query nodes when search QPS is the bottleneck:

```bash
helm upgrade gvdb oci://ghcr.io/jonathanberhe/charts/gvdb \
  --namespace gvdb \
  --set queryNode.replicas=4
```

## Sharding

The cluster has a fixed number of shards, and each shard has one primary data node. When you create a collection, the coordinator spreads its shards over the healthy data nodes. You do not configure this.

A collection has one shard by default. To spread its vectors over several data nodes, set `num_shards` when you create it. The proxy then splits each get, list and write by shard and merges the answers. A query node does the same for each search.

- A get, a list, a search, a range search or a hybrid search needs an answer from each shard that it reads. If the primary data node of a shard does not answer within 2 seconds, the request goes to a replica. If no data node of a shard answers, the request fails, because a result without that shard looks complete. The time limit for each shard is 5 seconds for a get or a list and 10 seconds for a search.
- A write to several shards is not atomic. If some shards fail, the other shards keep their part, and the error message says how many shards failed. You can send the same `upsert` or `delete` again. An `insert` fails with `INTERNAL` in this case, because a second `insert` adds the written vectors twice.
- The limits of a request (50,000 vectors in an `insert`, 10,000 IDs in a `get` or a `delete`) count the whole request, not the part of one shard.

### Rebalance

Every 60 seconds, the coordinator compares the data nodes and moves shards from the nodes with more data to the ones with less. A new data node gets its first shards in this way.

- The load of a node is the size of the vectors in its shards. A replica counts half, because it takes no writes from clients. Each shard counts at least 1 MiB, so empty shards also spread over the nodes.
- Shards move only when the load of a node is more than 20% away from the average. A shard does not move if the new node then has almost the load that the old one had. One very large shard thus stays where it is.
- One rebalance moves at most 4 shards. Searches continue during a move. The shard takes no writes while the new primary gets the last changes.
- No shard moves while a data node that has shards is not available.
- The metrics `gvdb_rebalance_moves_total` and `gvdb_rebalance_failures_total` of the coordinator count the moved shards and the rebalances with an error. The first one also counts the shards that move because their [data node stops](#stop-a-data-node).

## Replication and fault tolerance

A collection has one copy of each shard by default. To survive the loss of a data node, set `replication_factor` when you create the collection. The value counts all copies: with `2`, each shard has a primary data node and one replica.

```python
client.create_collection("docs", dimension=768, num_shards=6, replication_factor=2)
```

- The value can be at most the number of data nodes that are ready. A higher value fails with `FAILED_PRECONDITION`. You cannot change it later.
- The collections of a cluster share its shards. A replica has all collections of its shard, so the highest `replication_factor` of these collections counts for the shard.
- The coordinator makes the replicas after the create, one per shard at each health check (every 5 seconds). A data node becomes a replica when it has the whole shard. Until then, the shard has no replica.
- A write goes to the primary data node only, and the replicas get it within about 30 seconds. If the primary fails before that, the last writes are lost, also when the failed node comes back. See [Lost writes](../features/persistence.md#lost-writes). A read from a replica can miss them too.
- If a data node sends no heartbeat for 30 seconds, the coordinator gives each of its primary shards to the healthy replica with the newest data. If another replica has a newer version of a segment, the new primary gets this segment first. The copies for one failed node take at most 60 seconds, and then the shards take writes without them. If the change of the primary fails, or if no replica is healthy, the coordinator tries again at each health check (every 5 seconds). The shard takes no writes until then.
- After a restart, the coordinator waits 5 minutes for the first heartbeat of each data node that has shards, because the data nodes can restart at the same time. Then it replaces the nodes that did not come back.
- If a shard has too few replicas, the coordinator copies it to another healthy data node.
- When a data node comes back and other nodes have its shards now, the coordinator deletes the old segments on that node. See [Leftover segments](../features/persistence.md#leftover-segments).

### Stop a data node

A data node that gets `SIGTERM` first gives its shards away (it drains). It answers requests until each of its shards is on another data node, and then it stops. A restart of the data nodes one after another thus keeps all shards available, also the shards without replicas.

- If a shard has a healthy replica, the replica becomes the primary. If not, the coordinator moves the shard to the data node with the least data.
- The shard takes no writes while the new primary gets the last changes. The proxy tries a write again for a short time, and then it returns an error, so your client must be able to repeat a write.
- The data node waits for its shards for at most [`--drain-wait-seconds`](../reference/cli.md#gvdb-data-node). In Kubernetes, this is `dataNode.terminationGracePeriodSeconds` minus 15 seconds. If your shards are large, use a higher value. The [operator](../operations/deploy-operator.md#drain-of-a-data-node) moves the shards before it stops the pod, without a time limit. A shard that has no replica and did not move is not available until the node starts again.
- If no other data node is ready for 10 seconds, or if no coordinator answers for 10 seconds, the data node stops with its shards.
- A query node has no shards. It only tells the coordinator that it stops, and waits for the answer for at most 5 seconds.
- When a data node or a query node stopped after its drain and has no shards, the coordinator forgets it after 30 seconds. It then no longer counts as a failed node.

### Coordinators

The coordinators keep the collections and the shard assignments in one Raft group. One coordinator is the leader. It alone changes this metadata and answers requests, and it writes each change to the group before it uses it.

- If the leader stops, the other coordinators elect a new one. A coordinator that shuts down gives the leadership away first. After a crash, the election usually takes less than one second. In rare cases, it takes 2 to 3 seconds.
- The group needs a majority: 2 of 3 coordinators, or 3 of 5. Without a majority, there is no leader, and every request that needs the leader fails.
- Requests wait for the next leader. A search or a write waits up to 3 seconds and then fails with `UNAVAILABLE`. A request that creates or drops a collection waits until its own deadline.
- If the leader stops while it creates or drops a collection, the request fails and the change is or is not done. List the collections before you send the request again.
- Each data node sends a heartbeat to all coordinators every 2 seconds. A coordinator that just started can become the leader before it gets them. Then it refuses a new collection with `No healthy data nodes available` until the next heartbeats arrive. Searches and writes work in that time.
- The status of a running backup or restore is only in the memory of the leader. It is lost when another coordinator becomes the leader.

## Persistence and tiered storage

- Sealed segments flush to local disk for durability.
- Enable [tiered storage](../features/tiered-storage.md) to offload cold segments to S3 or MinIO automatically.

## Monitoring

- Every node exposes a Prometheus endpoint. See [monitoring](../operations/monitoring.md).

## Next steps

- [Helm values reference](../operations/deploy-helm.md) — every configurable parameter
- [Configuration](../operations/configuration.md) — per-node YAML config
- [Security](../operations/security.md) — TLS, API keys, RBAC

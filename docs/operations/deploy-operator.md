# Deploy with the Operator

The GVDB Operator manages clusters declaratively via the `GVDBCluster`, `GVDBBackup`, and `GVDBRestore` custom resources. It is the recommended path for production: it handles Raft-quorum-aware rolling upgrades, coordinator scale-up/down, data-node pre-drain on scale-in, and backup / restore.

## When to use the Operator vs raw Helm

| Need | Recommended path |
|------|------------------|
| Single-cluster dev / quick smoke test | Helm chart (`oci://ghcr.io/jonathanberhe/charts/gvdb`) |
| Multiple clusters, rolling upgrades, scale-in safety, backup/restore as CRs | Operator |
| GitOps with cluster spec in source control | Operator |
| You already operate other K8s operators (Prometheus, cert-manager, ...) | Operator |

The two paths are not exclusive: the operator chart only installs the controller and the CRDs. Existing Helm-installed clusters keep working.

## Install the operator

The operator issues a certificate for each cluster with [cert-manager](https://cert-manager.io), so cert-manager must run in the Kubernetes cluster first. If it does not, install it:

```bash
kubectl apply --server-side -f https://github.com/cert-manager/cert-manager/releases/download/v1.21.3/cert-manager.yaml
kubectl -n cert-manager wait --for=condition=Available deployment --all --timeout=180s
```

Then install the operator:

```bash
helm install gvdb-operator oci://ghcr.io/jonathanberhe/charts/gvdb-operator \
  --namespace gvdb-operator-system --create-namespace
```

This installs the controller Deployment, the `GVDBCluster` / `GVDBBackup` / `GVDBRestore` CRDs, and the RBAC the operator needs to reconcile clusters across namespaces.

`helm upgrade` does not install or change CRDs. Before you upgrade the operator, apply the CRDs of the new chart:

```bash
helm show crds oci://ghcr.io/jonathanberhe/charts/gvdb-operator | kubectl apply --server-side -f -
```

Verify:

```bash
kubectl get deployment -n gvdb-operator-system
kubectl get crd | grep gvdb.io
```

## Create a cluster

```yaml title="gvdb-cluster.yaml"
apiVersion: gvdb.io/v1alpha1
kind: GVDBCluster
metadata:
  name: production
  namespace: gvdb
spec:
  coordinator:
    replicas: 3                  # Raft HA quorum
    storage:
      size: 2Gi
  dataNode:
    replicas: 3
    terminationGracePeriodSeconds: 60
    storage:
      size: 50Gi
      # The default storage class, unless you name one:
      # storageClassName: gp3    # EKS; premium-rwo on GKE, managed-csi-premium on AKS
  queryNode:
    replicas: 2
    storage:
      size: 10Gi
  proxy:
    replicas: 2
    service:
      type: LoadBalancer
```

```bash
kubectl create namespace gvdb
kubectl apply -f gvdb-cluster.yaml
```

Without `spec.image`, the cluster runs `ghcr.io/jonathanberhe/gvdb` in the version of the operator. An upgrade of the operator then also upgrades the cluster, with the [rolling upgrade](#rolling-upgrade) below. To choose the version yourself, set `spec.image.tag`.

### Internal certificate

For each `GVDBCluster`, the operator issues one certificate for mutual TLS between the cluster processes: the coordinators, the data nodes, the query nodes and the proxy. cert-manager writes it into the `<cluster>-internal-tls` Secret (`ca.crt`, `tls.crt`, `tls.key`), and every workload mounts that Secret at `/etc/gvdb/internal-tls`. The rendered server config names the three files in a `cluster.internal_tls` block.

The certificate is valid for server auth and client auth. Its SANs (the names that a certificate is valid for) cover the Services of the coordinators, the data nodes and the query nodes, and the DNS name of each of their pods. Every cluster process uses it for all connections to the other processes, and the operator uses it to call the coordinators. See [Security](security.md#mutual-tls-between-cluster-processes).

By default, the operator creates a self-signed CA for the cluster, in the `<cluster>-internal-ca` Secret, and signs the certificate with it. To sign with an issuer of your own, set `spec.internalTls`:

```yaml
spec:
  internalTls:
    issuerRef:
      name: corp-internal-ca
      kind: ClusterIssuer        # Issuer (default) | ClusterIssuer
    duration: 2160h0m0s          # 90d, the default
    renewBefore: 360h0m0s        # 15d, the default
```

The `Certificate` and `Issuer` objects belong to the `GVDBCluster`, so they go away with it. cert-manager keeps the `<cluster>-internal-ca` and `<cluster>-internal-tls` Secrets, unless it runs with `--enable-certificate-owner-ref`. Delete them by hand, or delete the namespace. The `internalTls` field matches the `internalTls` values of the [Helm chart](deploy-helm.md#internal-certificate).

## Verify the cluster is healthy

```bash
kubectl get gvdbcluster -n gvdb
# NAME         PHASE
# production   Ready

kubectl get pods -n gvdb
# production-coordinator-0..2   Running
# production-data-node-0..2     Running
# production-query-node-0..1    Running
# production-proxy-...          Running
```

Resources are named `<cluster-name>-<workload>`, so the `production` cluster produces `production-coordinator`, `production-data-node`, and so on.

The operator surfaces per-subsystem status as conditions on the CR:

```bash
kubectl get gvdbcluster production -n gvdb -o jsonpath='{.status.conditions[*].type}'
```

You should see `Available`, `Progressing`, `CoordinatorRolloutReady`, `DataNodeRolloutReady`, `QueryNodeRolloutReady`, `ProxyRolloutReady`, `CoordinatorScaleReady`, `DataNodeScaleReady`. Each carries a `reason` and `message` that pinpoints the gate when it isn't ready (for example, the reason `DrainingDataNode` with the message `data node 103: healthy_shards=5/8` during a data-node rollout).

## Connect

```bash
kubectl port-forward -n gvdb svc/production-proxy 50050:50050
```

Or, for a `type: LoadBalancer` service, point your client at the external IP:

```bash
kubectl get svc -n gvdb production-proxy
```

## Day-2 operations

### Rolling upgrade

```bash
kubectl patch gvdbcluster production -n gvdb --type=merge \
  -p '{"spec":{"image":{"tag":"<version>"}}}'
```

The operator walks each StatefulSet partition by partition, gated by:

- **Coordinator**: Raft leader present + term stable across the new pod
- **Data node**: one at a time, from the highest ordinal down. See [Drain of a data node](#drain-of-a-data-node)
- **Query node** / **Proxy**: sequenced after coordinator + data-node, mechanical because they are stateless

Watch progress:

```bash
kubectl get gvdbcluster production -n gvdb -w
```

### Scale data nodes

```bash
kubectl patch gvdbcluster production -n gvdb --type=merge \
  -p '{"spec":{"dataNode":{"replicas":5}}}'
```

- **Scale up**: the coordinator moves shards to the new data nodes, a few per minute, until the nodes are balanced. See [Rebalance](../getting-started/distributed-cluster.md#rebalance).
- **Scale down**: the operator drains all the data nodes that go away, and then it removes their pods. The data nodes with the highest ordinals go away.

### Drain of a data node

Before the operator restarts or removes the pod of a data node, the data node gives its shards to the other data nodes (it drains). The data node answers requests in this time, and there is no time limit. The collections can have replicas or not.

1. For a rolling upgrade, the operator waits until all data nodes are ready and all shards are healthy.
2. The operator tells the coordinator which data nodes must drain. The coordinator moves their shards and gives them no new ones.
3. When all shards are healthy without these data nodes, the operator restarts or removes the pods.
4. After a restart, the data node takes shards again when it is ready.

A shard is healthy when its primary and its replicas are on data nodes that are ready and do not drain. If the cluster has fewer such data nodes than the replication factor, one copy on each of them is enough.

- The other data nodes need enough memory and disk space for the shards that move.
- If a data node is down and a shard has no other copy, a scale-down waits. Bring the data node back, or drop the collection.
- If the pod of a data node is down during a rolling upgrade, it restarts without a drain, because the new version can be the repair.
- A cluster with one data node has no other place for the shards. They are not available while the pod restarts.

### Scale coordinators

```bash
kubectl patch gvdbcluster production -n gvdb --type=merge \
  -p '{"spec":{"coordinator":{"replicas":5}}}'
```

Scale-up: new pods auto-join the Raft cluster via `JoinCluster` RPC. Scale-down: operator transfers leadership off any ordinal being removed, then calls `RemovePeer` so the Raft config does not accumulate ghost members. The `CoordinatorScaleReady` condition surfaces progress.

### Backup a collection

!!! warning "Limits of backups with the operator"
    - **S3:** `spec.target.s3` does not work on a cluster of the operator. The `GVDBCluster` resource has no settings for an object store, so the backup fails with the reason `StartBackupFailed`. The [Helm chart](deploy-helm.md) has these settings (`objectStore`).
    - **Local:** `spec.target.local` works on a cluster with one coordinator and one data node. Each pod writes its part of the backup to its own volume, so another pod cannot read it for a restore. With several coordinators or data nodes the backup still gets the phase `Completed`, but the restore fails when another coordinator is the leader or when a shard is on another data node. The backup is lost when you delete the volumes of the cluster.

```yaml title="gvdb-backup.yaml"
apiVersion: gvdb.io/v1alpha1
kind: GVDBBackup
metadata:
  name: products-nightly
  namespace: gvdb
spec:
  clusterRef:
    name: production
  collection: products
  target:
    local:
      path: /data/gvdb/backups
```

```bash
kubectl apply -f gvdb-backup.yaml
kubectl get gvdbbackup products-nightly -n gvdb -w
```

The path must be `/data/gvdb/backups` or a folder in it. The operator keeps this folder on the data volumes of the coordinators and the data nodes, so a backup stays when a pod restarts. See [Backup and restore](../features/backup-restore.md) for the full data-flow.

### Restore from a backup

```yaml title="gvdb-restore.yaml"
apiVersion: gvdb.io/v1alpha1
kind: GVDBRestore
metadata:
  name: products-rollback
  namespace: gvdb
spec:
  clusterRef:
    name: production
  fromBackupRef:
    name: products-nightly
  # Optional: restore into a different collection name. Empty uses the
  # name from the backup manifest.
  targetCollection: products
  # NewCollection (default) refuses if the target already exists;
  # Overwrite drops and recreates it from the backup.
  mode: NewCollection
```

Create the `GVDBRestore` after the `GVDBBackup` has the phase `Completed`. A restore that starts earlier fails and does not start again.

```bash
kubectl apply -f gvdb-restore.yaml
```

## Uninstall

Delete the cluster CR first; the operator's finalizer removes cluster-scoped `PriorityClass` objects before the namespaced resources cascade.

```bash
kubectl delete gvdbcluster production -n gvdb
kubectl delete namespace gvdb
helm uninstall gvdb-operator -n gvdb-operator-system
```

## What the operator does **not** cover (yet)

- A pause-reconciliation annotation for break-glass manual changes
- `HorizontalPodAutoscaler` wiring for proxy / query-node
- Object-store settings in `GVDBCluster`, which backups to S3 and [tiered storage](../features/tiered-storage.md) need
- Backups to GCS or Azure

## See also

- [Deploy with Helm](deploy-helm.md): the standalone Helm chart for clusters not managed by the operator
- [Distributed cluster](../getting-started/distributed-cluster.md): topology overview and client connection
- [Backup and restore](../features/backup-restore.md): protocol-level detail behind `GVDBBackup` / `GVDBRestore`

# GVDB operator

The operator runs GVDB clusters on Kubernetes. You describe a cluster in one
`GVDBCluster` resource, and the operator creates the pods, volumes, services
and certificates for it. It keeps them in line with the resource: when you
change the version or the number of nodes, it restarts, adds or removes pods in
an order that keeps the data available.

| Resource | What the operator does |
|---|---|
| `GVDBCluster` | Runs a cluster: coordinators, data nodes, query nodes and the proxy |
| `GVDBBackup` | Copies one collection of a cluster to a backup target, once |
| `GVDBRestore` | Loads a backup into a collection, once |

To install and use it, read
[Deploy with the Operator](../docs/operations/deploy-operator.md). This file is
for work on the operator itself.

## Layout

| Path | Contents |
|---|---|
| `api/v1alpha1/` | The Go types of the three resources |
| `internal/render/` | Turns a `GVDBCluster` into Kubernetes objects, the same ones as `deploy/helm/gvdb` |
| `internal/controller/` | The reconcilers: rollout, scale, drain, backup and restore |
| `internal/gvdbclient/` | The gRPC client for the proxy and the coordinators |
| `config/` | Generated CRDs and roles, kustomize files, samples |
| `../deploy/helm/gvdb-operator/` | The Helm chart, with copies of the generated CRDs and role |

## Build and test

You need Go 1.25. `make help` lists all targets.

```sh
make build        # the binary
make test         # unit tests, and the reconcilers against a real API server (envtest)
```

After a change to `api/` or to a `+kubebuilder:rbac` marker, run
`make manifests generate` and commit the result. CI fails when a generated file
is old.

### End-to-end tests

They need Docker, [kind](https://kind.sigs.k8s.io) and kubectl. They start a kind
cluster, install cert-manager and the operator, create a `GVDBCluster`, and back
up and restore a collection. The server image must be on the machine as
`gvdb:latest`:

```sh
docker pull ghcr.io/jonathanberhe/gvdb:latest   # or `make docker-build` in the repository root
docker tag ghcr.io/jonathanberhe/gvdb:latest gvdb:latest
make test-e2e
```

Without that image, the backup test is skipped.

## Run your own build in a cluster

cert-manager must run in the cluster first.

```sh
make docker-build docker-push IMG=<registry>/gvdb-operator:<tag>
make deploy IMG=<registry>/gvdb-operator:<tag>   # CRDs, role and Deployment
kubectl apply -k config/samples/                 # a small cluster

kubectl delete -k config/samples/
make undeploy
```

`make deploy` writes the image into `config/manager/kustomization.yaml`. Do not
commit that change.

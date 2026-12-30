# Installation

Choose a deployment option depending on how you plan to use GVDB.

## Docker (single-node)

The fastest way to get a GVDB server running locally.

```bash
docker run -d \
  --name gvdb \
  -p 50051:50051 \
  -v "$PWD/gvdb-data:/var/lib/gvdb" \
  ghcr.io/jonathanberhe/gvdb:latest \
  gvdb-single-node --port 50051 --data-dir /var/lib/gvdb
```

Check the server is up:

```bash
docker logs gvdb
```

The server listens on `localhost:50051`. Connect with the [Python SDK](../python-sdk/index.md) or any gRPC client.

## Helm (Kubernetes)

For distributed production deployments. Installs coordinator, data nodes, query nodes, and proxy as a single release. The chart needs [cert-manager](https://cert-manager.io) in the cluster: see [Deploy with Helm](../operations/deploy-helm.md#install).

```bash
helm install gvdb oci://ghcr.io/jonathanberhe/charts/gvdb \
  --namespace gvdb --create-namespace

kubectl port-forward -n gvdb svc/gvdb-proxy 50050:50050
```

See [Deploy with Helm](../operations/deploy-helm.md) for the full values reference and [Distributed cluster](distributed-cluster.md) for a walkthrough.

## Local kind cluster

For testing the distributed topology on your laptop:

```bash
git clone https://github.com/JonathanBerhe/gvdb.git
cd gvdb
make deploy   # builds image, creates kind cluster with cert-manager, installs via Helm
make status   # check pods
```

Requires Docker Desktop and [kind](https://kind.sigs.k8s.io/) on `PATH`.

## Build from source

For development or to target a platform without a prebuilt image.

**Prerequisites:**

- CMake 3.28+ and Ninja
- Linux: Clang 22 with libc++, from apt.llvm.org. `tools/ci/install-llvm.sh` installs it on Ubuntu or Debian. CI, the container image and the `ci`, `release-linux` and `cuda` presets use it. The `dev` preset uses the default compiler or the one in `CC` and `CXX`, and GCC 14 also works for local builds. GCC 13, the default of Ubuntu 24.04, is too old: install `g++-14` and run `CC=gcc-14 CXX=g++-14 make build`.
- macOS: Apple clang from Xcode, plus Homebrew `libomp` and `zlib` (`brew install libomp zlib`)
- Python 3.8+ (for proto generation)

```bash
git clone https://github.com/JonathanBerhe/gvdb.git
cd gvdb
make build          # Debug build with tests (preset dev)
make build-release  # Optimized build (preset release); the container image uses release-linux
make test           # Run the C++ test suite
```

`make` drives the configure, build and test presets in `CMakePresets.json`. Each preset builds into `build/<preset>/`, so the dev binaries land in `build/dev/bin/`:

```bash
./build/dev/bin/gvdb-single-node --port 50051 --data-dir /tmp/gvdb
```

Optional build flags:

| Flag | Enables |
|------|---------|
| `-DGVDB_WITH_S3=ON` | S3/MinIO tiered storage (requires libssl-dev, libcurl) |
| `-DGVDB_WITH_METAL=ON` | Apple Metal GPU acceleration (macOS only) |

Example:

```bash
make build CMAKE_EXTRA="-DGVDB_WITH_S3=ON"
```

## Python SDK

```bash
pip install gvdb                # base client
pip install gvdb[import]        # with Parquet/NumPy/Pandas bulk import
pip install gvdb[import-all]    # everything including h5ad for scRNA-seq
```

See [Python SDK overview](../python-sdk/index.md).

## Rust SDK

```bash
cargo add gvdb-client                      # base client
cargo add gvdb-client --features import    # with CSV/Parquet bulk import
```

The build needs `protoc`. See [Rust SDK overview](../rust-sdk/index.md).

## Next steps

- [Quickstart](quickstart.md): insert and search your first vectors
- [Distributed cluster](distributed-cluster.md): multi-node Helm walkthrough
- [Configuration](../operations/configuration.md): YAML schema and env vars

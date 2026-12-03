# Deploy with Docker

Run a single-node GVDB server in a container. Best for development and small workloads.

## Run

```bash
docker run -d \
  --name gvdb \
  -p 50051:50051 \
  -v "$PWD/gvdb-data:/var/lib/gvdb" \
  ghcr.io/jonathanberhe/gvdb:latest \
  gvdb-single-node --port 50051 --data-dir /var/lib/gvdb
```

The image publishes both GVDB binaries and supporting libraries. The same image is used for every node type — change the `CMD` to pick the role.

## Environment variables

The cluster programs read environment variables such as `GVDB_BIND_ADDRESS` and `GVDB_DATA_DIR`. A variable that is set and not empty replaces its flag. The [CLI reference](../reference/cli.md#environment-variables) lists each variable and the programs that read it.

`gvdb-single-node` reads no environment variable. Use the `--config`, `--port`, `--data-dir` and `--node-id` flags.

A cluster program also needs a config file with the cluster certificate (`cluster.internal_tls`). See [Security](security.md#mutual-tls-between-cluster-processes). The certificate must be valid for the advertised address of the node.

Example:

```bash
docker run -d \
  -e GVDB_BIND_ADDRESS=0.0.0.0:50060 \
  -e GVDB_ADVERTISE_ADDRESS=data-1.gvdb.svc:50060 \
  -e GVDB_DATA_DIR=/var/lib/gvdb \
  -v "$PWD/config.yaml:/etc/gvdb/config.yaml" \
  -v "$PWD/internal-tls:/etc/gvdb/internal-tls:ro" \
  -v "$PWD/gvdb-data:/var/lib/gvdb" \
  -p 50060:50060 \
  ghcr.io/jonathanberhe/gvdb:latest \
  gvdb-data-node --config /etc/gvdb/config.yaml --node-id 101 --coordinator coord.gvdb.svc:50051
```

## Config file

Mount a YAML config:

```bash
docker run -d \
  -v "$PWD/config.yaml:/etc/gvdb/config.yaml" \
  -v "$PWD/gvdb-data:/var/lib/gvdb" \
  -p 50051:50051 \
  ghcr.io/jonathanberhe/gvdb:latest \
  gvdb-single-node --config /etc/gvdb/config.yaml
```

Example `config.yaml`:

```yaml
server:
  bind_address: "0.0.0.0"
  grpc_port: 50051
  auth:
    enabled: true
    roles:
      - key: "admin-key"
        role: admin
        collections: ["*"]

storage:
  data_dir: /var/lib/gvdb

logging:
  level: info
```

See the [configuration reference](configuration.md) for every setting.

## docker-compose

```yaml title="docker-compose.yml"
services:
  gvdb:
    image: ghcr.io/jonathanberhe/gvdb:latest
    command: gvdb-single-node --port 50051 --data-dir /var/lib/gvdb
    ports:
      - "50051:50051"
    volumes:
      - gvdb-data:/var/lib/gvdb
    environment:
      GVDB_BIND_ADDRESS: "0.0.0.0:50051"

volumes:
  gvdb-data:
```

## Distributed deployments

For multi-node clusters, use the [Helm chart](deploy-helm.md). Running the distributed binaries directly with Docker is supported but requires manual coordination of node addresses, ports, and config.

## Metal GPU

The prebuilt image is Linux x86_64. Apple Metal acceleration is macOS-only and requires a [source build](../getting-started/installation.md#build-from-source) with `-DGVDB_WITH_METAL=ON`.

## See also

- [Installation](../getting-started/installation.md)
- [Helm deploy](deploy-helm.md) for clusters
- [Configuration](configuration.md)

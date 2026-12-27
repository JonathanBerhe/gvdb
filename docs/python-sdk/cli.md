# Command line

The Python package installs `gvdb`, a command for everyday operations on a running server.

```bash
pip install gvdb       # or, to run it without an install: uvx gvdb health
```

## First steps

```bash
gvdb health
gvdb create docs --dimension 3 --metric cosine

cat > vectors.jsonl <<'JSONL'
{"id": 1, "vector": [0.1, 0.2, 0.3], "metadata": {"color": "red"}}
{"id": 2, "vector": [0.9, 0.8, 0.7], "metadata": {"color": "blue"}}
JSONL
gvdb upsert docs vectors.jsonl

gvdb search docs '[0.1, 0.2, 0.3]' --top-k 1
```

## Connection

| Option | Environment variable | Description |
|--------|----------------------|-------------|
| `--address HOST:PORT` | `GVDB_ADDRESS` | Server address. Default `localhost:50051`. |
| `--api-key KEY` | `GVDB_API_KEY` | API key. Required if [RBAC](../features/rbac.md) is enabled. |
| `--tls` | | Connect with TLS and the system CAs. |

These options go before the command: `gvdb --address gvdb.example.com:50051 --tls stats`. An option replaces its environment variable. Prefer `GVDB_API_KEY` to `--api-key`, because other users of the machine can see the arguments of a command.

If your own CA signed the certificate of the server, set `GRPC_DEFAULT_SSL_ROOTS_FILE_PATH` to the file of the CA certificate.

## Commands

| Command | Description |
|---------|-------------|
| `gvdb health` | Check that the server answers. |
| `gvdb stats` | Show the server statistics. |
| `gvdb collections` | List the collections. |
| `gvdb create COLLECTION --dimension N` | Create a collection. `--metric` is `l2` (default), `ip` or `cosine`. `--index` is `hnsw` (default) or another [index type](client.md#collection-management). |
| `gvdb drop COLLECTION` | Delete a collection and all its vectors. The command does not ask for confirmation. |
| `gvdb upsert COLLECTION FILE` | Add vectors, or replace the ones with the same ID. |
| `gvdb get COLLECTION ID...` | Show vectors by ID. |
| `gvdb list COLLECTION` | List the IDs and the metadata, 20 vectors at a time. Use `--limit` and `--offset` for other pages, and `--vectors` to show the vectors too. |
| `gvdb search COLLECTION VECTOR` | Find the nearest vectors, closest first. `VECTOR` is a JSON array. Use `--top-k` for the number of results (default 10) and `--filter` for a [metadata filter](../features/metadata-filtering.md). |
| `gvdb delete COLLECTION ID...` | Delete vectors by ID. |

Run `gvdb COMMAND --help` to see the options of a command.

`upsert` reads one JSON object per line, with `id`, `vector` and, optionally, `metadata`. It sends 1,000 vectors at a time. If it stops at an error, it prints how many vectors it already sent, and you can run it again with the same file. For Parquet, NumPy, CSV or h5ad files, use [bulk import](bulk-import.md).

For `upsert` and `search`, `-` in place of the file or the vector reads it from standard input.

## Output

Each command prints its result as JSON, one object per line, so you can use it with tools such as `jq`:

```bash
gvdb search docs '[0.1, 0.2, 0.3]' --filter "color = 'red'" | jq .id
```

Errors go to standard error, and the exit code is then not 0. `get` prints the vectors that it finds, and fails if an ID is missing.

## See also

- [Client API](client.md)
- [Server programs](../reference/cli.md): the flags of `gvdb-single-node` and the cluster programs

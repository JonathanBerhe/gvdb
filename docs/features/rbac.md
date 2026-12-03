# RBAC

Role-based access control with per-collection scoping. You configure it in the server YAML. The server checks the API key and its role at the start of each request.

## Roles

| Role | Permissions |
|------|-------------|
| `admin` | All operations on all collections |
| `readwrite` | insert, search, get, delete, upsert, update, range_search, hybrid_search, list on assigned collections |
| `readonly` | search, get, range_search, hybrid_search, list on assigned collections |
| `collection_admin` | All ops **except** create/drop on assigned collections |

`HealthCheck` and `GetStats` are always allowed without authentication.

## YAML configuration

Auth is **not** a Helm value — configure it in the server config mounted from your own ConfigMap / Secret. See [Configuration](../operations/configuration.md) for the full schema.

```yaml
server:
  auth:
    enabled: true
    roles:
      - key: "admin-key-abc123"
        role: admin
        collections: ["*"]

      - key: "analyst-key-xyz789"
        role: readonly
        collections: ["products", "reviews"]

      - key: "writer-key-def456"
        role: readwrite
        collections: ["sessions"]
```

Wildcards (`["*"]`) grant access to every collection.

Each entry must have a `key` and a `role`. A role other than `admin` must also list its `collections`. If an entry breaks one of these rules, the server does not start and logs "Invalid auth config".

`ListCollections` returns only the collections that the role of the key reaches. `ListBackups` needs the `BACKUP` permission. `GetBackupStatus` and `CancelBackup` need the `BACKUP` permission on the collection of the backup. `GetRestoreStatus` needs the `RESTORE` permission on the target collection of the restore. `GetImportStatus` needs the `SEARCH` permission and `CancelImport` the `INSERT` permission, on the collection of the import.

## Connect with an API key

=== "Python"

    ```python
    from gvdb import GVDBClient
    client = GVDBClient("localhost:50051", api_key="analyst-key-xyz789")
    ```

The client sends `authorization: Bearer <key>` as gRPC metadata.

## Errors

If the request has no valid key, the server returns `UNAUTHENTICATED` with one of these messages:

| Message | Cause |
|---------|-------|
| `Missing authorization header. Use: authorization: Bearer <api-key>` | The request has no `authorization` metadata. |
| `Invalid authorization format. Expected: Bearer <api-key>` | The metadata does not start with `Bearer `, or has no key after it. |
| `Invalid API key` | The configuration has no such key. |

If the role of the key does not allow the operation or the collection, the server returns `PERMISSION_DENIED`.

## Where GVDB checks the role

Two programs authenticate the API key and check its role on each request:

- `gvdb-single-node`
- `gvdb-proxy`, before it forwards the request into the cluster

In a cluster, clients connect only to the proxy. The coordinators, the data nodes and the query nodes check no API key: they accept only the other cluster processes, with [mutual TLS](../operations/security.md#mutual-tls-between-cluster-processes). The coordinator ignores `server.auth` and writes a warning to its log.

## Legacy `api_keys` list

For backward compatibility, a flat list is still accepted. Keys declared this way are treated as `admin`:

```yaml
server:
  auth:
    enabled: true
    api_keys:
      - "legacy-key-1"
      - "legacy-key-2"
```

Migrate to `auth.roles` as soon as you can — legacy keys have no scoping.

## Audit logging

Enable structured JSON audit logs for every non-public RPC:

```yaml
logging:
  audit:
    enabled: true
    file_path: "/var/log/gvdb/audit.jsonl"
```

Each entry records `timestamp`, `api_key_id`, `operation`, `collection`, `status`, `grpc_code`, `latency_ms`, `item_count`.

## See also

- [Security](../operations/security.md) — TLS, API keys, and RBAC in production
- [Configuration](../operations/configuration.md) — full YAML schema

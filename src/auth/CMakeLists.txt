# Auth module: RBAC, the API key and the details of the current request, and
# the audit log.
gvdb_add_library(auth
  SOURCES
    rbac.cpp
    auth_context.cpp
    request_details.cpp
    audit_logger.cpp
  PUBLIC_DEPS
    absl::flat_hash_map
    absl::status
    absl::statusor
    absl::strings
  PRIVATE_DEPS
    gvdb::common
)

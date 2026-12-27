# Contributing

Thanks for your interest in GVDB. Contributions are welcome, from bug reports to typo fixes to full feature PRs.

## Repository

[github.com/JonathanBerhe/gvdb](https://github.com/JonathanBerhe/gvdb).

## Development setup

```bash
git clone https://github.com/JonathanBerhe/gvdb.git
cd gvdb
make build          # Debug build with tests (preset dev)
make test           # C++ unit + integration tests
```

The `.clangd` file in the repository root points clangd at `build/dev/compile_commands.json`, so run `make build` once before you open the code in an editor that uses clangd.

Python SDK:

```bash
cd clients/python
uv sync
make test-sdk       # from repo root
make lint-sdk
```

See [installation](getting-started/installation.md) for prerequisites.

## Branch workflow

- `main` is protected. All changes go through pull requests.
- Feature branches: `feature/<name>`
- Fixes: `fix/<name>`
- Chores (docs, CI, config): `chore/<name>`

## Commit messages

**Conventional commits**, parsed by release-please to compute version bumps.

```
<type>(<scope>): <subject>
```

Types: `feat`, `fix`, `docs`, `style`, `refactor`, `test`, `chore`.

Examples:

```
feat(cluster): add NodeRegistry with heartbeat protocol
fix(storage): correct segment state transitions
refactor(service): simplify gRPC service initialization
```

Subject-only commits: no body, no `Co-Authored-By` footer.

See the [changelog](changelog.md) for the version-bump rules.

## Pull requests

- Keep PRs focused. One topic per PR.
- CI builds and tests the `ci` preset (`cmake --preset ci`, `cmake --build --preset ci`, `ctest --preset ci`) and must pass.
- If you add a module or change the modules that a module uses, update the module order under Coding conventions.
- Add tests for new features and bug fixes (TDD welcome).
- Tests must be isolated, because CI runs the test cases in parallel, each in its own process. Use the helpers in `test/support` for temp folders, gRPC servers on free ports and bounded waits. Do not use a fixed path, a fixed port or a fixed sleep.
- A unit test file goes into `test/unit/<module>/`, the folder of the module that it tests, and into the `SOURCES` of that folder's `CMakeLists.txt`. The files of a folder share one binary, so keep the helpers and fixtures of a file in an anonymous namespace, and give each test case a name that is unique in the module.
- After a change to a file in `proto/`, run `make proto` and commit the regenerated stubs. CI fails when a stub differs from `proto/`.
- Before you commit C++ changes, run `make format`. CI runs `make check-format` and fails when a file in `src/` or `test/` does not match `.clang-format`.
- `.git-blame-ignore-revs` lists the commits that only reformat code. GitHub skips them in its blame view. For a local `git blame`, run `git config blame.ignoreRevsFile .git-blame-ignore-revs` once.
- CI also runs `make tidy` with clang-tidy 22 on the `ci` build and fails on any hit. The macOS job does the same for the files with Metal code, and it runs the Metal tests. To run clang-tidy locally, build a preset first, then run `make tidy PRESET=dev`. A local clang-tidy of another LLVM version can report a few hits that version 22 does not.

## Coding conventions

The C++ code follows these conventions:

- C++23, set in one place (`GVDB_CXX_STANDARD` in `cmake/GvdbCompilerSettings.cmake`). The fetched dependencies build at the same standard.
- Use a C++23 library feature only when the libc++ of LLVM 22 and the Apple libc++ of the CI macOS job (Apple clang 17) both ship it. CI builds both. In use: `std::to_underlying`, `contains()`, `std::ranges::to` with views, and `std::println`. Not in use:
  - `std::expected` and `std::flat_map`: absl::Status and the absl containers fill these roles.
  - `std::move_only_function`: Apple libc++ does not ship it.
  - `std::jthread`: each thread owner joins its threads in a set order, and an implicit join at member destruction depends on the order of the members. A server program starts its background loops through `server::BackgroundThreads`, which sets the shutdown flag and joins the loops on any exit, also after an exception.
  - `std::unreachable`: the enum switches can see values that come from disk or the network.
  - `std::byteswap`: the on-disk formats copy host-order bytes, and every supported host is little-endian.
  - `assign_range`, `insert_range` and the other range members of the containers: GCC 14, which also builds the `dev` preset, does not ship them.
  - `mdspan`, `generator` and `stacktrace`.
- The layout follows `.clang-format`: Google style with a limit of 100 columns. `make format` applies it with clang-format 22.1.8 from PyPI, which `uvx` downloads on first use.
- `.clang-tidy` enables the `bugprone`, `performance` and `modernize` checks, `readability-container-contains` and the naming check, minus the checks that it lists with a reason. `test/.clang-tidy` turns off two more checks for the tests. A `NOLINT` comment names the check and gives the reason, for example `// NOLINT(readability-identifier-naming): NuRaft name.`
- RAII + smart pointers (no raw `new`/`delete`)
- `absl::Status` and `absl::StatusOr<T>` for fallible operations, used directly. `core/status.h` includes both and adds `RETURN_IF_ERROR` and `ASSIGN_OR_RETURN`, which return an error to the caller.
- A class whose construction can fail has a private constructor and a static `Create()` that returns `absl::StatusOr` (for example `RaftNode::Create`). Constructors do not throw. Two exceptions stay: value types such as `core::Vector` throw on a precondition violation like a standard container, and the NuRaft log store throws from its overrides, because that interface has no other way to report an error.
- A class gets its collaborators in the constructor, not through setters. Required collaborators are constructor parameters. Optional ones go in an options struct that is the last parameter and defaults to `{}` (for example `service::VectorDBServiceOptions` and `cluster::CoordinatorOptions`), and callers fill it with designated initializers. Every member of an options struct has a default member initializer (`= nullptr`, `{}`), because Clang warns about a member that a designated initializer leaves out when it has none. A callback for an event, such as `ISegmentStore::SetSealCallback`, can stay a setter.
- Functions and methods have UpperCamel names (`ToProto`, `LoadFromFile`). Two kinds keep lower case: accessors that only return a member (`dimension()`, `is_negated()`), and overrides of a third-party interface, such as the NuRaft log store and state machine.
- Every source and test file starts with the two-line license header (`// Copyright 2026 jonathanberhe` and `// Licensed under the Apache License, Version 2.0`).
- `-Wall -Wextra -Wpedantic` on every GVDB target, and warnings are errors in every preset
- Each module is a folder in `src/`. Its headers sit next to its sources, and code includes a header by its path below `src/`, for example `#include "storage/segment/segment.h"`. Headers use `#pragma once`.
- A module includes and links only the modules before it in this order: `core`, `common`, `auth`, `index`, `storage`, `compute`, `meta`, `rpc`, `consensus`, `cluster`, `service`, `config`, `server`. The programs in `src/main` can use all of them. `make check-layers` (`tools/check_layers.py`) finds a forbidden include, and CI runs it.
- A connection between two GVDB processes uses mutual TLS: its channel comes from `rpc::InternalTls::MakeChannel`, and an internal listener gets `rpc::InternalTls::ServerCredentials` (`src/rpc/internal_tls.h`). Raft does not use gRPC: NuRaft gets its TLS contexts from `rpc::InternalTls::NewServerSslContext` and `NewClientSslContext`, through `cluster::MakeRaftTls`. A component gets the `rpc::InternalTls` object from its constructor. Only `src/rpc/internal_tls.cpp` creates gRPC channels, gRPC credentials or TLS contexts, and `src/server/bootstrap.cpp` the credentials of the listeners that clients connect to. `make check-layers` fails when other code does.
- A data node and a query node cache the metadata of a collection by name, and a name can name another collection after a drop and a create. So code that sends a request for a collection to a data node stamps the collection id from `RouteQuery` with `rpc::StampCollectionIdHeader` (`src/rpc/collection_id_header.h`). The proxy's route helpers in `src/rpc/replica_fallback.h` do it. The handler calls `ObserveRoutedCollection` before it resolves the name, and the resolver forgets a cached entry of another collection.
- A binary links one TLS library: the BoringSSL that gRPC builds, or the system OpenSSL in the GCS build, where gRPC uses it too. `cmake/GvdbDependencies.cmake` makes `find_package(OpenSSL)` find that library, so NuRaft and `src/rpc` use it.
- A program in `src/main` declares its flags with `server::FlagSet` and builds its parts with the builders in `src/server`. Code that two programs share goes in `src/server`, not in a second main.
- A lower module does not read the YAML configuration. It defines its own configuration struct (for example `storage::ObjectStoreConfig`), and `config` fills it from the YAML file.
- When a header of a module includes a header of another module, the `CMakeLists.txt` of the module lists that module in `PUBLIC_DEPS`. A module that only its sources include goes in `PRIVATE_DEPS`.

Python SDK follows `ruff` defaults. Run `make lint-sdk`.

## Documentation

This documentation site lives in `docs/` and is built with [Zensical](https://zensical.org). To preview locally:

```bash
make docs-serve
```

And to verify the strict build before committing:

```bash
make docs-build
```

Changes merged to `main` that touch `docs/`, `mkdocs.yml`, or the primary READMEs are auto-deployed to GitHub Pages.

## Reporting bugs

Open an issue on GitHub with:

- Version (`gvdb-single-node --version`)
- Deployment mode (Docker / Helm / source)
- Reproduction steps
- Logs with `--log-level debug` if possible

## Feature requests

Open an issue or discussion.

## See also

- [Changelog](changelog.md)

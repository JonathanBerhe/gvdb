#!/usr/bin/env python3
# Copyright 2026 jonathanberhe
# Licensed under the Apache License, Version 2.0
"""Fails when a module in src/ includes a module that comes after it, or when
code creates a gRPC channel, gRPC credentials or a TLS context outside
src/rpc/internal_tls.cpp.

Every GVDB module is a folder in src/, and all modules share one include root,
so the build cannot stop a forbidden include. This script does. A module can
include its own headers and the headers of the modules before it in LAYERS.
The programs in src/main can include every module.

Every connection between two GVDB processes must use the credentials of
rpc::InternalTls, so only that file can call the gRPC functions that create a
channel or its credentials, or the OpenSSL function that creates a TLS
context (for Raft). src/server/bootstrap.cpp can also create the server
credentials of the listeners that clients connect to.

Usage: python3 tools/check_layers.py
"""

import pathlib
import re
import sys

# Lower modules first. Keep docs/contributing.md in step with this list.
LAYERS = [
    "core",
    "common",
    "auth",
    "index",
    "storage",
    "compute",
    "meta",
    "rpc",
    "consensus",
    "cluster",
    "service",
    "config",
    "server",
]
PROGRAMS = "main"
SOURCE_SUFFIXES = {".h", ".cpp", ".mm", ".cu", ".cuh"}
INCLUDE = re.compile(r'^\s*#\s*include\s+"([^"/]+)/')
# Only rpc::InternalTls creates a gRPC channel or credentials. Server
# credentials for the listeners that clients connect to also come from
# server::MakeServerCredentials.
CHANNEL_FACTORY = "src/rpc/internal_tls.cpp"
CLIENT_LISTENER_CREDENTIALS = "src/server/bootstrap.cpp"
CHANNEL_CALL = re.compile(
    r"\bgrpc::(CreateChannel|CreateCustomChannel|InsecureChannelCredentials|SslCredentials"
    r"|experimental::TlsCredentials)\s*\(")
SERVER_CREDENTIALS_CALL = re.compile(
    r"\bgrpc::(InsecureServerCredentials|SslServerCredentials"
    r"|experimental::TlsServerCredentials)\s*\(")
SSL_CONTEXT_CALL = re.compile(r"\b(SSL_CTX_new)\s*\(")


def main() -> int:
    repo = pathlib.Path(__file__).resolve().parent.parent
    src = repo / "src"
    modules = set(LAYERS) | {PROGRAMS}
    problems = []

    for folder in sorted(p for p in src.iterdir() if p.is_dir()):
        if folder.name not in modules:
            problems.append(f"src/{folder.name}: the folder is not in LAYERS in tools/check_layers.py")
            continue
        if folder.name == PROGRAMS:
            allowed = set(LAYERS)
        else:
            allowed = set(LAYERS[: LAYERS.index(folder.name) + 1])
        for path in sorted(folder.rglob("*")):
            if path.suffix not in SOURCE_SUFFIXES:
                continue
            relative = path.relative_to(repo).as_posix()
            for number, line in enumerate(path.read_text().splitlines(), start=1):
                match = INCLUDE.match(line)
                if match and match.group(1) in modules and match.group(1) not in allowed:
                    problems.append(
                        f"{relative}:{number}: {folder.name} includes "
                        f"{match.group(1)}, which comes after it in the layer order")
                call = CHANNEL_CALL.search(line)
                if call and relative != CHANNEL_FACTORY:
                    problems.append(
                        f"{relative}:{number}: grpc::{call.group(1)} outside {CHANNEL_FACTORY}; "
                        "use rpc::InternalTls::MakeChannel")
                call = SERVER_CREDENTIALS_CALL.search(line)
                if call and relative not in (CHANNEL_FACTORY, CLIENT_LISTENER_CREDENTIALS):
                    problems.append(
                        f"{relative}:{number}: grpc::{call.group(1)} outside {CHANNEL_FACTORY} and "
                        f"{CLIENT_LISTENER_CREDENTIALS}; use rpc::InternalTls::ServerCredentials")
                call = SSL_CONTEXT_CALL.search(line)
                if call and relative != CHANNEL_FACTORY:
                    problems.append(
                        f"{relative}:{number}: {call.group(1)} outside {CHANNEL_FACTORY}; use "
                        "rpc::InternalTls::NewServerSslContext or NewClientSslContext")

    for problem in problems:
        print(problem, file=sys.stderr)
    if problems:
        print(f"check_layers: {len(problems)} problem(s). Layer order: {', '.join(LAYERS)}.",
              file=sys.stderr)
        return 1
    print(f"check_layers: every module includes only the modules before it ({', '.join(LAYERS)}), "
          f"only {CHANNEL_FACTORY} and {CLIENT_LISTENER_CREDENTIALS} create gRPC credentials, "
          f"and only {CHANNEL_FACTORY} creates TLS contexts.")
    return 0


if __name__ == "__main__":
    sys.exit(main())

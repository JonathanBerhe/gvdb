// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#include <doctest/doctest.h>

#include <csignal>
#include <iostream>
#include <sstream>

#include "server/bootstrap.h"

namespace {

using namespace gvdb;

// A signal handler can run in the middle of any code, also inside a write to
// std::cout. Only async-signal-safe work is allowed there, so the handler
// sets the shutdown flag and writes nothing. WaitForShutdown prints the
// message on the main thread.
TEST_CASE("A shutdown signal sets the flag and writes nothing") {
  server::InstallSignalHandlers();
  server::ShutdownFlag().store(false);

  std::ostringstream captured;
  auto* const original = std::cout.rdbuf(captured.rdbuf());
  REQUIRE_EQ(std::raise(SIGTERM), 0);
  const std::string during_signal = captured.str();
  server::WaitForShutdown();
  std::cout.rdbuf(original);

  CHECK(server::ShutdownFlag().load());
  CHECK(during_signal.empty());
  CHECK_NE(captured.str().find("Received a shutdown signal"), std::string::npos);

  server::ShutdownFlag().store(false);
  std::signal(SIGINT, SIG_DFL);
  std::signal(SIGTERM, SIG_DFL);
}

}  // namespace

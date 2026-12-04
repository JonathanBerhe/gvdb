// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0
//
// NumPy files for the bulk import tests.

#pragma once

#include <cstddef>
#include <cstdint>
#include <cstring>
#include <functional>
#include <string>

namespace gvdb::test {

// The bytes of a float32 .npy v1.0 file with shape (num_vectors, dimension).
// The value in row r and column d is value(r, d).
inline std::string BuildNpy(size_t num_vectors, size_t dimension,
                            const std::function<float(size_t, size_t)>& value) {
  std::string header = "{'descr': '<f4', 'fortran_order': False, 'shape': (" +
                       std::to_string(num_vectors) + ", " + std::to_string(dimension) + "), }";
  // The data starts on a 64 byte boundary. Before the header come the magic
  // (6 bytes), the version (2) and the header length (2). The header ends
  // with a newline.
  constexpr size_t kPreamble = 10;
  const size_t unpadded = kPreamble + header.size() + 1;
  header += std::string((64 - (unpadded % 64)) % 64, ' ');
  header += '\n';
  const auto header_length = static_cast<uint16_t>(header.size());

  std::string out;
  out.append("\x93NUMPY", 6);
  out.push_back(static_cast<char>(1));
  out.push_back(static_cast<char>(0));
  // The header length is a little-endian uint16.
  out.push_back(static_cast<char>(header_length % 256));
  out.push_back(static_cast<char>(header_length / 256));
  out += header;
  for (size_t r = 0; r < num_vectors; ++r) {
    for (size_t d = 0; d < dimension; ++d) {
      const float v = value(r, d);
      char bytes[sizeof(float)];
      std::memcpy(bytes, &v, sizeof(float));
      out.append(bytes, sizeof(float));
    }
  }
  return out;
}

}  // namespace gvdb::test

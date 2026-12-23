// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#pragma once

#include <doctest/doctest.h>

#include <algorithm>
#include <cstdint>
#include <memory>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#include "absl/status/status.h"
#include "core/filter.h"
#include "core/metadata.h"
#include "core/sparse_vector.h"
#include "core/status.h"
#include "core/types.h"
#include "core/vector.h"
#include "storage/segment/segment.h"

// A segment with six vectors, one change of each kind, and a check that every
// read of the segment sees these changes.
namespace gvdb::test {

inline constexpr core::Dimension kChangesDimension = 4;
// Vector 4 expires at this time, in the year 2100.
inline constexpr int64_t kChangesExpiry = 4102444800;

inline core::Vector ChangesVector(float x) {
  return core::Vector(std::vector<float>{x, 0.0F, 0.0F, 0.0F});
}

inline core::Metadata ChangesMetadata(const std::string& name, const std::string& text) {
  return {{"name", core::MetadataValue(name)}, {"text", core::MetadataValue(text)}};
}

// Vector i is at i on the first axis. It has the name "old", the text "apple"
// and a sparse vector.
inline absl::Status AddSixVectors(storage::Segment& segment) {
  std::vector<core::Vector> vectors;
  std::vector<core::VectorId> ids;
  std::unordered_map<uint64_t, core::SparseVector> sparse;
  vectors.reserve(6);
  ids.reserve(6);
  for (uint64_t id = 1; id <= 6; ++id) {
    vectors.push_back(ChangesVector(static_cast<float>(id)));
    ids.push_back(core::MakeVectorId(id));
    sparse.emplace(id, core::SparseVector({{7, static_cast<float>(id)}}));
  }
  return segment.AddVectorsWithSparse(
      vectors, ids, std::vector<core::Metadata>(6, ChangesMetadata("old", "apple")), sparse,
      {{4, kChangesExpiry}});
}

// Deletes vector 1, moves vector 2 to 200 with a new name and text and without
// a sparse vector, and gives vectors 3 and 4 a new name.
inline absl::Status ChangeFourVectors(storage::Segment& segment) {
  ASSIGN_OR_RETURN(const auto deleted, segment.DeleteVectors({core::MakeVectorId(1)}));
  if (deleted.deleted_count != 1) return absl::InternalError("vector 1 is not deleted");
  ASSIGN_OR_RETURN(const auto upserted,
                   segment.UpsertVectors({ChangesVector(200.0F)}, {core::MakeVectorId(2)},
                                         {ChangesMetadata("new", "pear")}));
  if (upserted.updated_count != 1) return absl::InternalError("vector 2 is not replaced");
  const core::Metadata name{{"name", core::MetadataValue(std::string("new"))}};
  RETURN_IF_ERROR(segment.UpdateMetadata(core::MakeVectorId(3), name, /*merge=*/true));
  return segment.UpdateMetadata(core::MakeVectorId(4), name, /*merge=*/true);
}

inline std::vector<uint64_t> IdsOf(const std::vector<core::SearchResultEntry>& entries) {
  std::vector<uint64_t> ids;
  ids.reserve(entries.size());
  for (const auto& entry : entries) ids.push_back(core::ToUInt64(entry.id));
  return ids;
}

inline void CheckFourChanges(const storage::Segment& segment) {
  using Ids = std::vector<uint64_t>;
  const auto query = ChangesVector(1.0F);
  const auto filter = [](const std::string& text) {
    auto parsed = core::FilterParser::parse(text);
    REQUIRE(parsed.ok());
    return std::move(*parsed);
  };

  CHECK_EQ(segment.GetVectorCount(), 5);
  auto listed = segment.GetAllVectorIds();
  std::ranges::sort(listed);
  CHECK_EQ(listed, std::vector{core::MakeVectorId(2), core::MakeVectorId(3), core::MakeVectorId(4),
                               core::MakeVectorId(5), core::MakeVectorId(6)});

  const auto found = segment.GetVectors(
      {core::MakeVectorId(1), core::MakeVectorId(2), core::MakeVectorId(3)}, true);
  CHECK_EQ(found.not_found_ids, std::vector{core::MakeVectorId(1)});
  REQUIRE_EQ(found.found_vectors.size(), 2);
  CHECK_EQ(found.found_vectors[0][0], 200.0F);
  CHECK_EQ(found.found_vectors[1][0], 3.0F);
  CHECK_EQ(found.found_metadata[0], ChangesMetadata("new", "pear"));
  CHECK_EQ(found.found_metadata[1], ChangesMetadata("new", "apple"));
  CHECK_FALSE(segment.GetMetadata(core::MakeVectorId(1)).ok());
  CHECK_FALSE(segment.ReadVectors({core::MakeVectorId(1)}).ok());
  CHECK_EQ(segment.HeldIds({1, 2, 5}).size(), 2);

  const auto all = segment.Search(query, 10);
  REQUIRE(all.ok());
  CHECK_EQ(IdsOf(all->entries), Ids{3, 4, 5, 6, 2});
  CHECK_EQ(all->expires_at, kChangesExpiry);
  const auto nearest = segment.Search(query, 2);
  REQUIRE(nearest.ok());
  CHECK_EQ(IdsOf(nearest->entries), Ids{3, 4});

  const auto old_name = filter("name = 'old'");
  const auto new_name = filter("name = 'new'");
  const auto with_old = segment.SearchWithFilter(query, 10, *old_name);
  REQUIRE(with_old.ok());
  CHECK_EQ(IdsOf(with_old->entries), Ids{5, 6});
  const auto with_new = segment.SearchWithFilter(query, 10, *new_name);
  REQUIRE(with_new.ok());
  CHECK_EQ(IdsOf(with_new->entries), Ids{3, 4, 2});

  const auto range = segment.SearchRange(query, 100.0F);
  REQUIRE(range.ok());
  CHECK_EQ(IdsOf(range->entries), Ids{3, 4, 5, 6});
  const auto two = segment.SearchRange(query, 100.0F, 2);
  REQUIRE(two.ok());
  CHECK_EQ(IdsOf(two->entries), Ids{3, 4});
  const auto range_new = segment.SearchRangeWithFilter(query, 100.0F, *new_name);
  REQUIRE(range_new.ok());
  CHECK_EQ(IdsOf(range_new->entries), Ids{3, 4});
  const auto range_old = segment.SearchRangeWithFilter(query, 100.0F, *old_name);
  REQUIRE(range_old.ok());
  CHECK_EQ(IdsOf(range_old->entries), Ids{5, 6});

  const storage::Segment::TextQuery pear{.field = "text", .text = "pear"};
  const core::SparseVector sparse({{7, 1.0F}});
  const auto hybrid = segment.SearchHybrid(&query, &pear, &sparse, 10);
  REQUIRE(hybrid.ok());
  CHECK_EQ(IdsOf(hybrid->dense), Ids{3, 4, 5, 6, 2});
  CHECK_EQ(IdsOf(hybrid->text), Ids{2});
  CHECK_EQ(IdsOf(hybrid->sparse), Ids{6, 5, 4, 3});
  const storage::Segment::TextQuery apple{.field = "text", .text = "apple"};
  const auto apples = segment.SearchHybrid(nullptr, &apple, nullptr, 10, new_name.get());
  REQUIRE(apples.ok());
  auto apple_ids = IdsOf(apples->text);
  std::ranges::sort(apple_ids);
  CHECK_EQ(apple_ids, Ids{3, 4});
}

}  // namespace gvdb::test

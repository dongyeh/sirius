/*
 * Copyright 2026, Sirius Contributors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#include <catch.hpp>
#include <duckdb.hpp>
#include <utils/gpu_execution_fixture.hpp>
#include <utils/transparent_execution_test_utils.hpp>

#include <string>

using NativeDeleteFixture = sirius::test::GpuExecutionFixture;

TEST_CASE_METHOD(NativeDeleteFixture,
                 "DuckDB native scans respect deletes on unpinned tables",
                 "[integration][gpu_execution][native_mvcc_delete]")
{
  run_ok("CREATE TABLE t AS SELECT i::BIGINT AS id, (17 * i + 3)::BIGINT AS payload "
         "FROM range(300000) r(i)");
  run_ok("CHECKPOINT");

  // Keep both deleted rows and their neighbors around word, vector and row group boundaries.
  std::string const erase = "DELETE FROM " + attach_alias +
                            ".t WHERE id IN (0, 31, 32, 2047, 2048, 122879, 122880, 299999)";
  auto check_scan = [&] {
    auto const before = sirius::test::get_transparent_execution_stats(*con);
    compare_gpu_vs_cpu("SELECT id, payload FROM t WHERE id < 35 OR id BETWEEN 2046 AND 2050 "
                       "OR id BETWEEN 122878 AND 122882 OR id >= 299997");
    auto const after = sirius::test::get_transparent_execution_stats(*con);
    CHECK(after.native_decoder_calls != before.native_decoder_calls);
  };

  SECTION("a commit changes the next snapshot but leaves an active reader unchanged")
  {
    run_ok("BEGIN TRANSACTION");
    check_scan();
    duckdb::Connection writer(*con->context->db);
    auto result = writer.Query(erase);
    REQUIRE(result);
    if (result->HasError()) { UNSCOPED_INFO(result->GetError()); }
    REQUIRE_FALSE(result->HasError());
    check_scan();
    run_ok("COMMIT");
    check_scan();
  }

  SECTION("the first scan after reattaching observes persisted deletes")
  {
    run_ok(erase);
    run_ok("CHECKPOINT");
    run_ok("USE memory");
    run_ok("DETACH " + attach_alias);
    run_ok("ATTACH '" + temp_db_path + "' AS " + attach_alias);
    run_ok("USE " + attach_alias);
    check_scan();
  }
}

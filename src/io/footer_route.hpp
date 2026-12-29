#pragma once
#include "io/scoped_object_store_configs.hpp"
#include "op/scan/parquet_scan_types.hpp"
#include <cucascade/cudf/datasource.hpp>
#include <duckdb/main/client_context.hpp>
#include <duckdb/main/client_context_state.hpp>
#include <duckdb/main/prepared_statement_data.hpp>

namespace sirius::footer_route {
using snapshot = io::scoped_object_store_configs::snapshot;
using pool = std::shared_ptr<cucascade::io::ioctx>;
using source = std::shared_ptr<cucascade::io::datasource>;

// The execution owns the recovery authority. Plans can only borrow it.
struct bound_file {
  std::string path;
  snapshot origin, data;
  pool context;
  source file;  // null for ordinary cache-side opens
  std::weak_ptr<void const> execution;

  void check(std::string_view uri) const
  {
    if (execution.expired() || uri != path ||
        (file && file->get_io_object().object_path() != path)) {
      throw std::runtime_error("invalid single-file handoff");
    }
  }
};

struct routed_scan final : op::scan::parquet_ingestible_table_info {
  std::shared_ptr<bound_file const> bound;
};

struct statement {
  std::string path;
  snapshot data;
  std::shared_ptr<void const> lifetime = std::make_shared<int>(0);
  std::shared_ptr<bound_file const> bound;
  bool bypass = false;
  bool published = false;
  ~statement() { lifetime.reset(); }
};

struct rule final : duckdb::ClientContextState {
  static constexpr char const* name = "sirius.footer_route";
  std::string path;
  snapshot data;
  std::string inner;
  bool closed = true;
  bool planning = false;
  std::unique_ptr<statement> current;

  rule(std::string key, snapshot cache) : path(std::move(key)), data(std::move(cache)) {}
  bool active() const { return planning && !current->bypass; }
  void StatementBegin(duckdb::ClientContext& ctx) override;
  void QueryEnd(duckdb::ClientContext& ctx, duckdb::optional_ptr<duckdb::ErrorData>) override;
  bool CanRequestRebind() override { return true; }
  duckdb::RebindQueryInfo OnFinalizePrepare(duckdb::ClientContext&, duckdb::PreparedStatementData&,
                                            duckdb::PreparedStatementMode) override
  {
    closed = true;
    return duckdb::RebindQueryInfo::DO_NOT_REBIND;
  }
  static auto find(duckdb::ClientContext& ctx)
  {
    return ctx.registered_state->Get<rule>(name);
  }
};

struct planning_scope {
  duckdb::shared_ptr<rule> state;
  bool previous;
  planning_scope(duckdb::ClientContext& ctx, std::string const& sql)
    : state(rule::find(ctx)), previous(state && state->planning)
  {
    if (state) state->planning = state->current && state->inner == sql;
  }
  ~planning_scope() { if (state) state->planning = previous; }
};
}  // namespace sirius::footer_route

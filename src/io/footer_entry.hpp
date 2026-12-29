#pragma once
#include "io/footer_open.hpp"
#include "io/rest/s3/endpoint.hpp"
#include "sirius_context.hpp"
#include "sirius_registration.hpp"
#include <cucascade/io/io_errors.hpp>
#include <charconv>
#include <tuple>
#include <duckdb/catalog/catalog_entry/schema_catalog_entry.hpp>
#include <duckdb/catalog/catalog_entry/table_function_catalog_entry.hpp>
#include <duckdb/catalog/catalog_entry_retriever.hpp>
#include <duckdb/catalog/entry_lookup_info.hpp>
#include <duckdb/parser/statement/select_statement.hpp>
#include <duckdb/parser/query_node/select_node.hpp>
#include <duckdb/parser/tableref/table_function_ref.hpp>
#include <duckdb/parser/expression/function_expression.hpp>
#include <duckdb/parser/expression/columnref_expression.hpp>
#include <duckdb/planner/binder.hpp>
#include <duckdb/planner/expression_binder.hpp>
#include <duckdb/planner/planner_extension.hpp>

namespace sirius::footer_route {
void rule::StatementBegin(duckdb::ClientContext& ctx)
{
  if (duckdb::SiriusContext::is_internal_query_active(ctx)) return;
  current.reset();
  inner.clear();
  planning = closed = false;
}
void rule::QueryEnd(duckdb::ClientContext& ctx, duckdb::optional_ptr<duckdb::ErrorData>)
{
  if (duckdb::SiriusContext::is_internal_query_active(ctx)) return;
  current.reset();
  planning = false;
  closed = true;
}

inline bool supported(duckdb::SQLStatement& sql, std::string const& uri)
{
  using namespace duckdb;
  auto* stmt = dynamic_cast<SelectStatement*>(&sql);
  if (!stmt || !uri.starts_with("s3://") || uri.find_first_of("*?[]#") != std::string::npos)
    return false;
  auto* node = dynamic_cast<SelectNode*>(stmt->node.get());
  if (!node || !node->cte_map.map.empty() || node->where_clause || node->having ||
      node->qualify || node->sample || !node->groups.group_expressions.empty() ||
      !node->groups.grouping_sets.empty() ||
      node->aggregate_handling == AggregateHandling::FORCE_AGGREGATES) return false;
  if (!node->modifiers.empty()) {
    auto* limit = dynamic_cast<LimitModifier*>(node->modifiers[0].get());
    if (node->modifiers.size() != 1 || !limit || limit->offset || !limit->limit ||
        limit->limit->ToString() != "0") return false;
  }
  auto* ref = dynamic_cast<TableFunctionRef*>(node->from_table.get());
  if (!ref || ref->subquery || !ref->function || ref->sample ||
      ref->with_ordinality != OrdinalityType::WITHOUT_ORDINALITY ||
      ref->function->ToString() != "sirius_read_parquet(" + Value(uri).ToSQLString() + ")")
    return false;
  for (auto& expr : node->select_list) {
    if (expr->GetExpressionClass() == ExpressionClass::COLUMN_REF) continue;
    if (expr->GetExpressionClass() == ExpressionClass::STAR && expr->ToString() == "*") continue;
    auto* fn = dynamic_cast<FunctionExpression*>(expr.get());
    if (!fn || fn->Filter() || fn->Distinct() || fn->ExportState() ||
        fn->GetArguments().size() != 1) return false;
    auto const& arg = fn->GetArguments().front().GetExpression();
    if (arg.GetExpressionClass() != ExpressionClass::COLUMN_REF) return false;
    auto name = fn->FunctionName().GetIdentifierName();
    if ((name != "min" && name != "max" && name != "sum") ||
        fn->ToString() != name + "(" + arg.ToString() + ")") return false;
  }
  return true;
}

// A macro can change the file or add another scan even when supported() matched the text.
// Check the inner planner's search path before binding the first file.
inline bool trusted_functions(duckdb::ClientContext& ctx, duckdb::Binder& binder,
                              duckdb::SQLStatement& sql)
{
  using namespace duckdb;
  auto& catalog = Catalog::GetSystemCatalog(ctx);
  auto tx       = catalog.GetCatalogTransaction(ctx);
  auto schema   = catalog.GetSchema(tx, DEFAULT_SCHEMA, OnEntryNotFound::RETURN_NULL);
  if (!schema) return false;
  auto lookup = [&](FunctionExpression const& fn, CatalogType kind) -> CatalogEntry* {
    auto const& name = fn.GetQualifiedName();
    if (name.Path().size() != 1) return nullptr;
    // Check registration first. A general lookup on a miss can autoload an extension.
    auto system = schema->GetEntry(tx, kind, fn.FunctionName());
    if (!system) return nullptr;
    auto visible = Catalog::GetEntry(binder.EntryRetriever(), EntryLookupInfo(kind, name),
                                     OnEntryNotFound::RETURN_NULL);
    return visible.get() == system.get() ? system.get() : nullptr;
  };

  auto& node  = static_cast<SelectNode&>(*static_cast<SelectStatement&>(sql).node);
  auto& table = static_cast<TableFunctionRef&>(*node.from_table);
  auto* call  = dynamic_cast<FunctionExpression*>(table.function.get());
  if (!call) return false;
  auto* entry = lookup(*call, CatalogType::TABLE_FUNCTION_ENTRY);
  if (!entry || entry->type != CatalogType::TABLE_FUNCTION_ENTRY) return false;
  auto const& overloads = entry->Cast<TableFunctionCatalogEntry>().functions.functions;
  if (overloads.size() != 1) return false;
  auto const& fn = *overloads.front();
  auto expected  = GetSiriusReadParquetFunction();
  if (fn.bind_replace || fn.bind_operator || fn.GetBindCallback() != expected.GetBindCallback() ||
      !fn.GetSignature().IsSameOverload(expected.GetSignature())) return false;

  // Without the schema, a column could bind to the whole row (struct_pack)
  // or a SQL value function. Either implicit call can resolve to a macro.
  auto const& alias = table.alias.empty() ? call->FunctionName() : table.alias;
  auto plain_column = [&](ParsedExpression const& expr) {
    auto const& col   = expr.Cast<ColumnRefExpression>();
    auto const& names = col.ColumnNames();
    if (names.size() == 1) {
      if (names.front() == alias) return false;
    } else if (names.size() != 2 || names.front() != alias) {
      return false;
    }
    if (!ExpressionBinder::IsPotentialAlias(col)) return true;
    // Leave custom resolution to DuckDB so admission never runs a callback.
    for (auto& ext : PlannerExtension::Iterate(ctx)) {
      if (ext.get_sql_value_function) return false;
    }
    return !binder.GetSQLValueFunction(names.back());
  };
  for (auto& expr : node.select_list) {
    if (expr->GetExpressionClass() == ExpressionClass::STAR) continue;
    auto* agg = dynamic_cast<FunctionExpression*>(expr.get());
    if (!plain_column(agg ? agg->GetArguments().front().GetExpression() : *expr)) return false;
    if (!agg) continue;
    // DuckDB resolves aggregates and scalar macros in the same namespace.
    auto* visible = lookup(*agg, CatalogType::SCALAR_FUNCTION_ENTRY);
    if (!visible || visible->type != CatalogType::AGGREGATE_FUNCTION_ENTRY || !visible->internal)
      return false;
    auto origin = agg->FunctionName().GetIdentifierName() == "sum" ? "core_functions" : "";
    if (visible->extension_name.GetIdentifierName() != origin) return false;
  }
  return true;
}

inline void admit(duckdb::ClientContext& ctx, duckdb::TableFunctionBindInput& input,
                  duckdb::SQLStatement& stmt, std::string const& original, std::string const& inner,
                  duckdb::Binder& binder)
{
  auto state = rule::find(ctx);
  if (!state || state->closed || state->current || !input.binder ||
      input.binder->GetBindingMode() != duckdb::BindingMode::STANDARD_BINDING ||
      duckdb::SiriusContext::is_internal_query_active(ctx)) return;
  state->closed = true;
  // The isolated host opts in only the direct, single-statement envelope.
  if (ctx.GetCurrentQuery() != "SELECT * FROM gpu_execution(" +
                                 duckdb::Value(original).ToSQLString() + ")" ||
      inner == original || !supported(stmt, state->path)) return;
  auto runtime = ctx.registered_state->Get<duckdb::SiriusContext>("sirius_state");
  if (!runtime || runtime->distributed()) return;
  // When the worker is set before its peers, the session may not exist at bind time.
  auto const peers = duckdb::current_operator_option(ctx, &sirius::operator_params::exchange_peers);
  if (!peers || peers->size() > 1) return;
  auto const& cfg = runtime->get_config().get_scan_manager_config().rest;
  if (!cfg.footer_resolve_max_inflight || !cfg.footer_probe_bytes ||
      cfg.footer_resolve_stash_budget < cfg.footer_probe_bytes) return;
  if (!trusted_functions(ctx, binder, stmt)) return;
  state->inner = inner;
  state->current = std::make_unique<statement>();
  state->current->path = state->path;
  state->current->data = state->data;
}

// Compare the service reached by the transport. Keep the original authority for signing
// and the exact config comparison when rebinding either side.
inline auto route_endpoint(std::string_view endpoint)
{
  try {
    auto [scheme, host] = io::rest::s3::parse_endpoint(endpoint);
    unsigned port = scheme == "https" ? 443 : 80;
    auto const colon = host.rfind(':');
    if (colon != std::string::npos && !host.ends_with(']')) {
      auto const end = host.data() + host.size();
      auto const [ptr, ec] = std::from_chars(host.data() + colon + 1, end, port);
      if (ec != std::errc{} || ptr != end || port == 0 || port > 65535)
        throw std::runtime_error("inconsistent footer route");
      host.resize(colon);
    }
    return std::tuple{std::move(scheme), std::move(host), port};
  } catch (cucascade::io::credential_error const&) {
    throw std::runtime_error("inconsistent footer route");
  }
}

inline auto describe(duckdb::ClientContext& ctx, scan_manager::sirius_scan_manager& sm,
                     std::string const& uri, snapshot const* original)
{
  auto state = rule::find(ctx);
  if (state && state->active()) {
    auto& st = *state->current;
    if ((st.published && !st.bound) || !original || !original->config || !st.data.config || st.path != uri ||
        route_endpoint(original->config->endpoint) == route_endpoint(st.data.config->endpoint) ||
        st.data.config->access_key.empty() || st.data.config->secret_key.empty() ||
        (st.bound && (!io::same_object_store_config(*original->config, *st.bound->origin.config) ||
                      !io::same_object_store_config(*st.data.config, *st.bound->data.config))))
      throw std::runtime_error("inconsistent footer route");
    auto data = st.bound ? st.bound->context : sm.io_ctx_for(uri, &st.data);
    if (!data) throw std::runtime_error("cache context unavailable");
    auto opened = open(st, *original, data, [&] { return sm.io_ctx_for(uri, original); });
    if (opened.parser) {
      auto result = sm.describe_open(uri, std::move(opened.parser));
      if (opened.pending) {
        st.bound = std::move(opened.pending);
        st.published = true;
      }
      return result;
    }
  }
  return sm.describe_parquet(uri, original);
}
}  // namespace sirius::footer_route

#pragma once
#include "io/footer_open.hpp"
#include "io/rest/s3/endpoint.hpp"
#include "sirius_context.hpp"
#include <cucascade/io/io_errors.hpp>
#include <charconv>
#include <tuple>
#include <duckdb/parser/statement/select_statement.hpp>
#include <duckdb/parser/query_node/select_node.hpp>
#include <duckdb/parser/tableref/table_function_ref.hpp>
#include <duckdb/parser/expression/function_expression.hpp>
#include <duckdb/parser/expression/constant_expression.hpp>
#include <duckdb/planner/binder.hpp>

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

inline void admit(duckdb::ClientContext& ctx, duckdb::TableFunctionBindInput& input,
                  duckdb::SQLStatement& stmt, std::string const& original, std::string const& inner)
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

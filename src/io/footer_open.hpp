#pragma once
#include "io/footer_route.hpp"
#include "io/path_utils.hpp"
#include <cucascade/io/rest/rest_ioctx.hpp>
#include <cucascade/io/rest/rest_reactor.hpp>
#include <cstring>
#include <future>

namespace sirius::footer_route {
namespace rest = cucascade::io::rest;
class tail_view final : public cucascade::io::datasource {
  rest::shared_byte_span bytes;
  size_t lo;
  bool copy(size_t pos, size_t n, uint8_t* dst)
  {
    if (pos < lo || pos > size() || n > size() - pos) return false;
    if (n) std::memcpy(dst, bytes->data() + (pos - lo), n);
    return true;
  }

 public:
  using datasource::host_read;
  using datasource::host_read_async;
  tail_view(pool const& ctx, rest::footer_resolve_result const& r)
    : datasource(ctx, r.object), bytes(r.footer), lo(r.window_lo)
  {
    if (lo > size() || bytes->size() != size() - lo)
      throw std::runtime_error("footer outside object");
  }
  size_t host_read(size_t pos, size_t n, uint8_t* dst) override
  {
    return copy(pos, n, dst) ? n : datasource::host_read(pos, n, dst);
  }
  std::future<size_t> host_read_async(size_t pos, size_t n, uint8_t* dst) override
  {
    if (!copy(pos, n, dst)) return datasource::host_read_async(pos, n, dst);
    std::promise<size_t> done;
    done.set_value(n);
    return done.get_future();
  }
};

struct opening {
  source parser;
  std::shared_ptr<bound_file> pending;
};

inline opening open(statement& st, snapshot const& origin, pool const& data,
                    std::function<pool()> make_origin)
{
  auto const& path = st.path;
  if (st.bound) {
    st.bound->check(path);
    if (st.bound->file) return {st.bound->file->duplicate(), {}};
  }
  auto const hint = data->metadata_store().has_path(path)
                      ? cucascade::io::open_hint::generic
                      : cucascade::io::open_hint::parquet_footer_probe;
  if (st.bound) return {io::open_datasource(data, path, hint), {}};
  auto pending = std::make_shared<bound_file>(bound_file{path, origin, st.data, data, {}, st.lifetime});
  if (hint == cucascade::io::open_hint::parquet_footer_probe) {
    auto o = std::dynamic_pointer_cast<rest::rest_ioctx>(make_origin());
    auto c = std::dynamic_pointer_cast<rest::rest_ioctx>(data);
    if (!o || !c || o == c) throw std::runtime_error("invalid footer endpoints");
    rest::footer_resolve_result r;
    size_t calls = 0;
    auto admitted = o->resolve_footer_for_conditional_read(
      path, *c, {st.lifetime, "latest-ver=true"}, [&](auto result) {
        ++calls;
        r = std::move(result);
      });
    if (!admitted && !calls) {
      st.bypass = true;
      return {};
    }
    if (!admitted || calls != 1 || r.index != 0 || r.path != path)
      throw std::runtime_error("invalid footer completion");
    if (r.error) std::rethrow_exception(r.error);
    if (!r.object || r.object->object_path() != path ||
        dynamic_cast<rest::rest_io_object const&>(*r.object).stash())
      throw std::runtime_error("invalid footer object");
    if (r.object->validation_tag_is_strong()) {
      pending->file = std::make_shared<cucascade::io::datasource>(data, r.object);
      if (r.footer) return {std::make_shared<tail_view>(data, r), pending};
      return {pending->file->duplicate(), pending};
    }
  }
  // No origin bytes or recovery authority escape a weak open.
  return {io::open_datasource(data, path, hint), pending};
}
}  // namespace sirius::footer_route

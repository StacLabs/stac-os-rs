# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added

- `stac-os-exporter`: `GET /export/status/{key}.{ext}` reports job
  state (`ready` / `building` with `progressPct` / `failed` /
  `unknown`) from the on-disk markers — the `.building` marker now
  carries live `{state, items, estimatedItems, startedSecs}` JSON and
  a `{key}.status` sidecar persists the final counts; the `202` poll
  body gains `statusPath`
- `stac-os-exporter`: a `f=geojson&limit=1` count preflight reads
  `numberMatched` before the dump opens — empty and oversized result
  sets now fail before streaming, and the count seeds
  `estimatedItems` progress
- `stac-os-exporter`: `?f=ndjson` materialized exports — verbatim
  passthrough of the API's ndjson stream to a durable cached file
  under `/exports/` (no `stac::Item` parse; same cap/empty policy)
- `stac-os-exporter`: `EXPORT_NULL_GEOMETRY=empty` (fgb only) writes
  null-geometry items as empty geometries with the spatial index
  disabled — GDAL's `SPATIAL_INDEX=NO` convention — instead of
  failing or dropping them; parquet still fails `422`
- `stac-os-exporter`: `GET /metrics` exposes Prometheus metrics with
  the same names as `sfeos-exporter` (`export_jobs_total`,
  `export_duration_seconds`, `export_items_total`,
  `export_file_size_bytes`, `export_active_jobs`), `X-Request-ID` is
  propagated/generated on every response, and `EXPORTER_LOG_FORMAT=json`
  switches logs to structured JSON
- `stac-os-exporter`: `/exports/` files now carry
  `ETag: "<key>"` (the content hash as validator) and a
  `stac-export-<key12>.<ext>` `Content-Disposition` filename; when
  `EXPORT_FILE_TTL` is set, `Cache-Control` advertises the remaining
  lifetime as `max-age` instead of `immutable`

## [0.12.1] - 2026-12-04

### Fixed

- `stac-os-exporter`: `.fgb` files are now served with the
  `application/flatgeobuf` media type instead of `ServeDir`'s generic
  `application/octet-stream` guess, so GIS clients can dispatch on
  `Content-Type`
- `stac-os-exporter`: GeoJSON positions carrying an m coordinate
  (`[x, y, z, m]`) are truncated to XYZ in a 3D FlatGeobuf export —
  the extra ordinate previously passed through into the geometry
- `stac-os-exporter`: `.failed` markers are written via a tmp file +
  rename (a partially written marker can't poison the failure cache),
  and non-2xx `src` error bodies are capped at 4 KB so a proxy can't
  turn an upstream failure into an unbounded read

### Changed

- `stac-os-exporter`: the FlatGeobuf `promote_to_multi` writer option
  is now only set for `Multi*` geometry headers — it was always inert
  for e.g. homogeneous `Point` sets since geozero only promotes
  `LineString`/`Polygon` singles

## [0.12.0] - 2026-12-04

### Added

- `?f=fgb` (alias `flatgeobuf`) on every item-search and
  items-listing route (GET only, like `?f=parquet`): the
  `stac-os-exporter` sidecar materializes the result set as a
  FlatGeobuf file — EPSG:4326 with the default Hilbert-packed spatial
  index, so remote clients (QGIS, GDAL) bbox-read it in place over
  HTTP `Range`. The column schema is inferred across the whole result
  set: `id`/`collection` string columns, one typed column per
  `properties.*` key (ints+floats promoting to `Double`, nested
  objects/arrays and cross-kind conflicts degrading to JSON-text
  `Json` columns), the RFC 3339 `datetime`/`start_datetime`/
  `end_datetime` keys as real `DateTime` columns, and `assets` as a
  `Json` column; property keys colliding with core column names are
  disambiguated as `properties.<key>`. Geometry layout is inferred
  across the result set: homogeneous geometry keeps a precise header
  type, incompatible mixed geometry uses heterogeneous `Unknown`,
  homogeneous 3D preserves z, and mixed 2D/3D exports pad missing z
  coordinates to `0.0`. POST `f=fgb` is the same
  `400` as parquet; `EXPORTER_URL` unset or a
  `STAC_ENABLED_FORMATS` exclusion is the not-enabled `400`.
- `stac-os-exporter` response hardening: `/exports/` files are served
  `Cache-Control: public, immutable` (content-addressed names can't
  change bytes) with an explicit `application/vnd.apache.parquet`
  media type, and `202` answers carry `Retry-After`. Deterministic
  build failures (empty result, null-geometry items, `EXPORT_MAX_ITEMS`
  cap) are cached in `{key}.failed` markers and replayed for
  `EXPORT_FAILED_TTL` seconds (default 300, `0` disables) instead of
  re-running a doomed build on every poll

### Changed

- `stac-os-exporter` cache keys are now computed over a canonicalized
  `src` (query params sorted; `limit` dropped — the ndjson replay
  ignores it; `collections`/`ids`/`fields` comma-lists and `bbox`
  numeric spellings normalized; `f` forced to `ndjson`), so
  equivalent spellings of one query dedupe to a single export.
  **Existing cached exports and `.failed` markers under the old raw
  `src` key are orphaned** — they remain on disk but are never hit
  (a `find -mtime` cleanup or `EXPORT_FILE_TTL` reclaims them)
- `stac-os-exporter` file retention is now bounded by
  `EXPORT_FILE_TTL` (seconds, unset = keep forever): a background
  sweep deletes finished files and `.failed` markers older than the
  TTL — previously retention was unbounded by design

## [0.11.0] - 2026-12-01

### Added

- `?f=parquet` (alias `geoparquet`) on every item-search and
  items-listing route (GET only): answers `303 See Other` to
  `{EXPORTER_URL}/export?src=<request path+query with f=ndjson>` —
  the new `stac-os-exporter` sidecar replays the `?f=ndjson` stream,
  writes a stac-geoparquet file to
  `EXPORT_DIR/files/{sha256(f|src)}.parquet`, and serves it under
  `/exports/` with HTTP `Range` support. Concurrent exports of the
  same query dedupe on a `.building` marker (`202` + `Location`
  poll). POST `f=parquet` is a `400` (a `303` can't carry the
  body); `EXPORTER_URL` unset is the same not-enabled `400` as a
  `STAC_ENABLED_FORMATS` exclusion
- `stac-os-exporter` binary (`src/bin/exporter.rs`, `exporter` cargo
  feature keeping arrow/parquet deps out of the API binary): env
  `API_BASE_URL`, `EXPORT_DIR`, `EXPORT_MAX_ITEMS` (413),
  `EXPORT_NULL_GEOMETRY` (`skip` drops `geometry: null` items —
  unencodable by `stac::geoparquet` today — vs. default `error`
  422), `EXPORT_MAX_BUILDS` (concurrent-build cap, default 4 —
  over-limit callers get the standard `202` poll), `EXPORT_REQUEST_TIMEOUT`
  (seconds, default 3600) + a 10 s connect timeout on the upstream
  replay, `EXPORTER_PORT`. Permissive CORS (same posture as the API)
  so browser clients can follow the redirect chain and fetch
  `/exports/` files. Ship as a second container of the same image
  (`command: ["stac-os-exporter"]`); the published image now
  carries both binaries and pre-creates a writable `/data/exports`

### Changed

- Batch item-create responses that fail admission on *every* member
  now carry an `errors` array naming each skipped item and the
  reason — previously the `400` body reported only
  `created_total: 0` / `skipped_total` with no diagnostics

### Fixed

- `scripts/ingest_sample_data.py` now ingests the root-level
  `sample_data/collection.json` + FeatureCollection files (the
  100-item `sentinel-s2-l2a-cogs` sample) alongside the catalogs
  tree — previously only 6 items landed. The sample collection id
  is aligned with the id its items declare

## [0.10.0] - 2026-11-28

### Added

- `?f=ndjson` (alias `geojsonseq`) on item search (`/search`,
  `/catalogs/{id}/search`, GET and POST) and items listings
  (`/collections/{id}/items` and the scoped variant): streams every
  matching item as newline-delimited JSON (`application/x-ndjson`)
  straight from `_source` bytes — unpaginated, O(page) memory,
  generated `links` merged per item like the FeatureCollection path.
  `f` is honored in POST bodies (body wins over the `?f=` query
  param); unknown or non-string `f` values are a 400
- `STAC_MAX_EXPORT_ITEMS` env var — ceiling on the result set a
  single `?f=ndjson` request may stream. Exceeding it fails fast
  with `413` (the matched count is known from the first page, so no
  truncated stream is ever emitted); unset = unlimited. Only applies
  to `?f=ndjson` — FeatureCollection responses are unaffected
- `STAC_ENABLED_FORMATS` env var — comma-separated allowlist of
  `?f=` output formats (unset = all). A disabled format answers
  `400` on every item-search/items surface; `geojson` can't be
  disabled (it's the wire format), and unknown names fail startup

### Changed

- A root `/search` (or `/catalogs/search`) naming only unknown
  collections no longer short-circuits before extension-param
  parsing — malformed `query`/`filter`/`intersects`/`q` now surface
  their `400`s (#935 ordering) before the empty result, and
  `?f=ndjson` answers an empty stream instead of a FeatureCollection
- Item read paths (`/search`, `/catalogs/{id}/search`, both items
  listings) now decode OpenSearch hits as
  `serde_json::value::RawValue` envelopes — `geometry`/`properties`/
  `assets` are never DOM-parsed on reads. Docs with no stored
  `links`, no `fields` filter, and no excluded fields get their
  generated `links` spliced in textually (~35% faster handler-side
  on ~100 KB items, release build); stored `links`, `fields`, and
  field exclusions fall back to the map path per doc, which merges
  stored user links exactly as before

### Fixed

- Items listings (`GET /collections/{id}/items` and the scoped
  `/catalogs/{id}/collections/{id}/items`) previously *overwrote*
  `links` with the generated set, silently dropping stored user
  links (`license`, `derived_from`, …); they now merge like
  `/search` does

## [0.9.0] - 2026-11-19

### Added

- `FREE_TEXT_FIELDS` env var (upstream parity): comma-separated
  `multi_match` field list for item free-text `q`, boost syntax
  allowed. When unset, `q` now uses upstream's default fields — `id`,
  `collection`, `properties.title^3`, `properties.description`,
  `properties.keywords` — instead of the previous broader
  `id, collection, properties.*` (behavior change: terms in arbitrary
  custom properties no longer match unless the field is listed)

### Changed

- Item paging (`/search`, `/catalogs/{id}/search`, both items
  listings) moved from `from`/`size` offset paging to `search_after`
  cursors (upstream `execute_search` semantics): the `token` carries
  the page edge's sort values as a base64 JSON list, a `limit + 1`
  lookahead detects the next page — a full page stands in when the
  lookahead slot can't fit the result window, so an exact-boundary
  final page can emit a `next` link that resolves empty — and
  paging past OpenSearch's 10k `index.max_result_window` now works.
  Tokens are strict — any payload that is not a list of exactly the
  current sort's arity is a 400 `Invalid pagination token.`,
  including on an empty scope (upstream #935); they carry positional
  sort values, so a token replayed under a different sort of the
  same arity is accepted but paginates on the wrong fields (same
  caveat as upstream). `{"token": n}`/legacy numeric values still
  act as raw `from` offsets on POST `/search` bodies (local sugar —
  `size` clamps to the result window, so the edge yields a short
  page, not an error); catalog/collection/children listings keep
  lenient offset tokens
- `prev` links on item search and item listings are now stateless
  reverse-direction cursors: the `prev` token carries the page's
  first sort values plus a reverse marker; the server replays the
  query with every sort order flipped (`missing` remapped
  `_last`<->`_first`), reverses the hits back, and emits forward
  tokens from the page's endpoints, so `prev` chains recurse
  correctly. Upstream's `prev` needs Redis; this needs nothing

### Fixed

- Plain `cargo test` runs no longer leak `it-*` test indices — each
  test binary now sweeps stale indices once at startup, deleting only
  those whose `it-<nanos>` prefix predates the process (a wholesale
  `DELETE it-*` would race sibling tests' fresh indices; deletes are
  chunked under OpenSearch's 4KB initial-line limit). Previously only
  `make test*` and CI swept, so direct runs accumulated thousands of
  indices until the cluster choked on shard count
- Tests against an unreachable OpenSearch now actually skip: the
  documented `None` path was dead — `Store::connect` only builds a
  client (no I/O), so tests panicked at `ensure_indices` instead;
  `test_state_opts` now probes the cluster first
- `q` on the item listings (`GET /collections/{id}/items` and the
  scoped `/catalogs/{id}/collections/{id}/items`) — the param was
  declared on `ListQuery` but silently dropped;
  `v1.0.0-rc.1/ogcapi-features#free-text` is now advertised
- Item-listing `next` links now echo all request params (upstream
  `_next_query`), not just `filter`/`filter-lang` — `q`, `bbox`,
  `datetime`, `ids`, `sortby`, `fields`, and `query` were previously
  dropped from page 2 onward

## [0.8.1] - 2026-11-15

### Fixed

- `filter-crs` is now validated: only
  `http://www.opengis.net/def/crs/OGC/1.3/CRS84` is accepted —
  anything else returns 400 on `/search`, `/catalogs/**/search`, and
  both items listings (OGC Features Part 3; upstream declares the
  param but never validates it). It was previously silently ignored
- Reserved catalog ids are rejected with 400 on create and
  link-by-id: `search` (collides with the static `/catalogs/search`
  route — the doc would be unreachable) and `root` (the implicit
  root node's id)
- CONFORMANCE.md no longer lists `startsWith`/`endsWith` under the
  `item-search#query` operators — they return 400 (unimplemented
  upstream too, where they're commented out of the `Operator` enum)
- README catalog routes table gains the missing
  `GET /catalogs/{id}/queryables` row
- README GET search param list now includes `intersects`, `token`,
  `query`, `filter-lang`, and `filter-crs`
- README `ENABLE_CATALOGS_ROUTE` description corrected: `v1.0.0/children`
  and `GET /children` stay mounted with catalogs off — only
  `children#type-filter` is catalogs-gated
- README OpenAPI note pointed at `src/handlers.rs` — it's the
  `src/handlers/` directory
- README "Extending" section now mentions the
  `catalogs_read_router()`/`catalogs_transaction_router()` seams

## [0.8.0] - 2026-11-11

### Added

- `GET /children` — the Children extension's landing-page endpoint,
  **always mounted** (not gated by `ENABLE_CATALOGS_ROUTE`): returns
  root-level catalogs and collections with `?type=` filtering,
  `?limit=&token=` paging, and `filter` + `filter-lang`, in the same
  `{children, links}` shape as `/catalogs/{id}/children`. With the
  catalogs route off, the listing is collections-only — catalog child
  hrefs wouldn't resolve. The landing page emits a `rel=children`
  link in both modes, and `v1.0.0/children` is now in the
  unconditional `conformsTo` set (`children#type-filter` stays
  catalogs-gated)
- Free-text `q` on item search (`/search`, `/catalogs/search`,
  `/catalogs/{id}/search`, GET and POST) — comma-separated terms
  OR'd via a lenient `multi_match` (`best_fields`, `fuzziness=AUTO`)
  over `id`, `collection`, and `properties.*`. Advertises
  `v1.0.0-rc.1/item-search#free-text`; the param was previously
  documented in OpenAPI but silently dropped
- `Location` header on item create 201s (Transaction extension MUST)
  — canonical URI on `/collections/{id}/items`, scoped URI on the
  scoped path
- Conformance URIs: stable `v1.0.0/item-search#filter` alongside the
  legacy rc.2 URI, and `v1.0.0-rc.3/browseable` alongside `v1.0.0` —
  both variants advertised so validators resolve either
- [CONFORMANCE.md](CONFORMANCE.md) — per-requirement audit of every
  advertised conformance class against the official spec tables

### Changed

- `stac-validate` 0.6.15 → 0.6.16 (upstream adopted the issues we
  filed): `Validator::validate` now takes `&self` over a shared
  `Arc<Mutex<HashMap<Uri, OnceCell>>>` schema cache, so one instance
  validates batch members concurrently and concurrent fetches of the
  same extension schema are deduplicated — the local validator pool,
  round-robin cursor, per-instance caches, and the `stac_version`
  guard are all deleted. URI-invalid `stac_version` strings now fail
  with `CannotValidateVersion` instead of panicking inside
  `Uri::parse`; the fetch timeout is applied via
  `Validator::with_client_builder` with our own reqwest client, and
  `VALIDATION_TIMEOUT` (30s) bounds both each fetch and the whole
  validation call (extension schemas are fetched sequentially, so a
  per-fetch bound alone wouldn't cap the total). `VALIDATOR_POOL_SIZE`
  is kept under its shipped env name but now bounds batch-validation
  concurrency only
- A 404 on a schema fetch now maps to `400` (the document references a
  schema that doesn't exist — e.g. a URI-valid but unhosted
  `stac_version` like `2.0.0`, or a dead `stac_extensions` URI) instead
  of `502`; other fetch/compile failures remain `502`

### Fixed

- `items` link on global collection reads now reports
  `application/geo+json` (was `application/json`; scoped reads were
  already correct)
- Collections `q` now splits comma-separated terms (`q=EO,Earth` is
  OR over two terms, not the literal `"EO,"`) on `GET /collections`,
  `POST /collections-search`, and the scoped listing
- `q` is preserved in POST `/search` `next`/`prev` link bodies —
  pages after the first were silently unfiltered
- Malformed `q` (`{"q": 5}`, non-string array elements) and an
  unrecognized `?type=` on the children endpoints now return 400
  instead of being silently ignored
- `conformsTo` no longer advertises OAFeat `conf/oas30` — the served
  document is OpenAPI 3.1, which has no Part-1 conformance URI. The
  `service-desc` link and `/api` Content-Type now report
  `application/vnd.oai.openapi+json;version=3.1`

## [0.7.0] - 2026-11-09

### Added

- `ENABLE_CATALOGS_ROUTE` — opt-out flag (default `true`) gating the
  whole `/catalogs/**` surface: registry and scoped collection/item/
  search reads, catalog and scoped writes (when transactions are on),
  and the scoped `conformance`/`queryables` routes. When `false` the
  landing page drops the `catalogs` link and catalog `child` links,
  `conformsTo` loses the `multi-tenant-catalogs`/`children` URIs,
  `related`/`duplicate` scoped links are suppressed on global
  collection reads, and the OpenAPI doc prunes the `/catalogs` paths.
  Upstream's same-named flag is opt-in (`false` default) — this port
  keeps catalogs on by default
- `ENABLE_TOPOLOGY_VALIDATION` — geometry checks beyond the item JSON
  schema: WGS84 bounds on every coordinate (lon ±180, lat ±90),
  Polygon/MultiPolygon ring minimum of 4 vertices, the
  `MAX_TOPOLOGY_VERTICES` ceiling (default 5000), and antimeridian
  detection (>180° longitude jumps between consecutive ring vertices).
  Failures return `400` with `Invalid item geometry: ...`
  (`Topology Error: ...` inside batch `errors[]`). Mirrors upstream
  `validate_item_topology_lightweight`
- `RAISE_ON_BULK_ERROR` — strict batch writes (upstream parity). `true`:
  a FeatureCollection POST or `bulk_items` insert with any malformed
  member, schema failure, or conflict rejects the whole batch with
  `400`/`409`. `false` (default): partial semantics — valid members are
  written, failures are reported per-item
- `MAX_BATCH_ERROR_SIZE` — validation-error ceiling for batch members:
  once exceeded, the whole batch is rejected with `400` regardless of
  `RAISE_ON_BULK_ERROR` (`Validation error threshold exceeded`)
- `VALIDATOR_POOL_SIZE` — number of `stac-validate` instances kept warm
  for concurrent validation (default 4)
- `MAX_TOPOLOGY_VERTICES` — maximum vertices per polygon ring under
  `ENABLE_TOPOLOGY_VALIDATION` (default 5000)
- `make test-upstream-validated` — spins up its own API instance with
  `ENABLE_STAC_VALIDATOR=true ENABLE_TOPOLOGY_VALIDATION=true
  REQUIRE_IF_MATCH=true` and runs the validation-gated vendored
  upstream tests (`test_api_stac_validator.py` + the `require_if_match`
  tests) with `UPSTREAM_VALIDATED=1`

### Changed

- FeatureCollection batch POST now uses upstream partial semantics:
  non-strict mode writes valid members and reports failures in the
  response (`errors[]` per member, `conflict_errors` mapping id →
  message, processed-count `message`) — was all-or-nothing 400/409.
  A batch where every member fails returns 409 (all conflicts) or 400
- `bulk_items` and FeatureCollection member validation now validates
  the raw member document (serde normalization previously healed some
  schema violations before the validator saw them) and reports upstream
  message formats: `STAC validation failed for '{id}': ...`,
  `Invalid item datetime: ...`, `Topology Error: ...`
- Item write validation errors now use upstream message formats:
  `Invalid item: STAC validation failed for '{id}': ...`,
  `Invalid item datetime: ...`, `Invalid item geometry: ...` — and the
  bulk-upsert-under-`REQUIRE_IF_MATCH` 428 detail now reads
  `use method 'insert'` like upstream
- `ENABLE_STAC_VALIDATOR` also enables upstream `validate_datetime_range`
  checks: `start_datetime`/`end_datetime` must be supplied together,
  `start <= end`, and `datetime` must fall inside the bounds when they
  exist (`Invalid item datetime: ...`)

## [0.6.0] - 2026-11-08

### Added

- Permissive CORS middleware (`tower_http::cors::CorsLayer::permissive()`)
  applied outermost in `build_app` — OPTIONS preflights and cross-origin
  requests from browser SPAs (e.g. STAC Browser) now succeed; matches
  upstream sfeos's default `CORSMiddleware` configuration
- `tests/cors.rs` — OpenSearch-free smoke test asserting preflight
  `Access-Control-Allow-*` headers
- `ENABLE_STAC_VALIDATOR` — write bodies validated against STAC JSON
  schemas via `stac-validate` before reaching OpenSearch: item,
  collection, and catalog POST/PUT bodies, every member of a
  FeatureCollection or `bulk_items` batch, and the merged result of
  PATCH. Items are validated in read shape (server-injected
  `collection`/`assets`/generated links — the stored doc alone never
  satisfies the schema's `collection` ⇔ `rel=collection` link rule).
  Off by default (upstream parity); invalid docs return 400 with the
  `STAC validation failed:` detail, unknown `stac_version` values are
  rejected up front, and schema fetch failures/timeouts return 502

### Changed

- `stac` 0.14 → 0.17.7 (`geojson` 1.0, `cql2` 0.5.5 along with it). The
  `stac-api` crate is replaced by an in-tree `api_types` module vendoring
  the types we used (`Search`/`GetSearch`, `Items`/`GetItems`,
  `Filter`, `Fields`, `Sortby`, `ItemCollection`/`Context`) — `stac-api`
  0.8.2 is unmaintained upstream and pins `stac` 0.14, which blocked the
  upgrade and `stac-validate` adoption

## [0.5.0] - 2026-11-04

### Added

- `DATABASE_REFRESH` env var controls the write refresh policy
  (`true`/`false`/`wait_for`), replacing the hardcoded `wait_for` that
  parked every write until the index's next refresh tick. Default is
  `false`, matching upstream sfeos — hierarchy link/unlink and PATCH
  writes force `true` like upstream's `patch_item`; `compose.yml` sets
  `true` mirroring sfeos's own compose override
- FeatureCollection batch POST on the catalog-scoped items route
  (`POST /catalogs/{id}/collections/{col}/items`), matching the root
  route's existing behavior

### Changed

- `/search` default page size now honors `STAC_DEFAULT_ITEM_LIMIT`
  (default 10) instead of a hardcoded 100 — the env var already
  documented as covering `/search` and used by the items listing
- Batch item ingest (`POST .../items` with a FeatureCollection body, and
  `POST /collections/{id}/bulk_items`) now issues a single OpenSearch
  `_bulk` request plus one `mget` existence preflight — was N sequential
  `get`+`create` round-trips each waiting for an index refresh

## [0.4.0] - 2026-11-03

### Added

- `/docs` — FastAPI-style Swagger UI endpoint (same page as `/api.html`)
- `STAC_PORT` env var sets the API bind port (was hardcoded `3000`)
- `GET /catalogs/{catalog_id}/queryables` — catalog-scoped queryables
  JSON Schema (404 for missing catalogs), matching the upstream
  catalogs-extension route surface
- Invariant validation on `/catalogs/{catalog_id}/children` responses:
  response links must carry `root`/`parent`/`self` and every child must
  have a `self` link (violations surface as 500, matching the upstream
  `Children` model contract)

### Changed

- `src/handlers.rs` (~5,200 lines) split into `src/handlers/` modules by
  resource domain — `catalogs.rs`, `collections.rs`, `items.rs`,
  `search.rs`, `metadata.rs`, plus `common.rs` for the shared plumbing
  (state, query structs, link/etag helpers, patch utilities, `ApiError`).
  No behavior change
- The `/api` OpenAPI document is now generated at runtime from
  `#[utoipa::path]` annotations on the handlers (`src/docs.rs`),
  replacing the hand-maintained `src/openapi.json`. The generated spec
  is more accurate than the static file ever was: `info.version` tracks
  `Cargo.toml`, previously-missing routes (`/collections-search`,
  `/collections-sortables`, `/api`, `/_mgmt/ping`) are documented, path
  params and `If-Match` headers are declared everywhere they apply,
  `token` replaces the stale `offset` param on GET search, and listing
  routes declare only the params they actually consume

## [0.3.0] - 2026-11-02

### Added

- `/api.html` — Swagger UI service documentation, linked from the
  landing page as `service-doc`
- `/_mgmt/ping` health endpoint returning `{"message":"PONG"}`
- `filter`/`filter-lang` query params declared in the OpenAPI document
  for the catalog/collection listing routes that accept them
- `sortby`, `fields`, and `q` on `GET /catalogs/{id}/collections` —
  same semantics as the collections-search binding, restricted to
  catalog members; sortable fields come from the collections index
  mapping (`sortby=description` → 400, excluded fields → 400
  "not sortable")
- Catalog write responses emit strong `ETag`s; `If-Match` is honored on
  catalog PUT/DELETE (412 on mismatch, 428 when `REQUIRE_IF_MATCH` is
  set and the header is absent)
- Upstream `sfeos` test coverage: `tests/extensions/test_catalogs*`,
  `test_bulk_transactions`, `test_catalog_parent_cleanup`, and the
  `tests/resources/` batch (item, collection, conformance, mgmt) run
  against the live server via an HTTP-backed `txn_client`/`ctx` adapter
  in `tests/upstream/conftest.py`; `test_aggregation*` is vendored but
  ignored via `collect_ignore` until the `/aggregate` extension lands

### Changed

- `filter`/`filter-lang` are now *applied* (previously only validated)
  on `/catalogs`, `/catalogs/{id}/children`, `/catalogs/{id}/catalogs`,
  `/catalogs/{id}/collections`, and `/collections` — listings run a
  scoped OpenSearch query so filtered results paginate correctly
- `GET /catalogs` is now a flat list of every catalog in the registry
  (upstream `get_catalogs`); nested catalogs carry their `parent` links
- Pagination `next` links on listing endpoints now preserve every
  original query parameter (upstream `_next_query`), not only
  `filter`/`filter-lang`
- Generated link titles and rels match upstream
  `generate_poly_hierarchy_links`: `parent` links are titled
  `Root Catalog` or the parent id, global collection reads expose
  catalog memberships as `related`/`duplicate` links with a single
  `parent` to the landing page, and `rel=child` hrefs are scoped under
  the listing catalog (`/catalogs/{id}/catalogs/{child}`)
- JSON-Patch ops addressing `/parent_ids` (including `from` and root
  replacement) are rejected with 400 before any document lookup —
  memberships only change via the catalog link/unlink routes
- The collections index maps `description` as plain `text` (no keyword
  sub-field), matching upstream: it is full-text searchable via `q`
  but not sortable
- Link persistence matches upstream `resolve_links`/`db_to_stac`
  semantics: inferred rels (`self`, `item`, `parent`, `collection`,
  `root`, `items`) are stripped on write and user links are stored;
  on read, stored user links merge with generated structural links
  while API-owned rels (`queryables`, `aggregate(s)`, `canonical`,
  `duplicate`, `sortables`) and in-API `related` hrefs are filtered —
  a GET→PUT round-trip no longer duplicates generated links
- Explicit `POST /search {"collections": []}` now matches zero
  features; `GET /search?collections=` remains unconstrained, matching
  upstream's str2list semantics
- Search request validation (malformed bbox/datetime/filter) runs
  before catalog-scope resolution, so bad params on a missing catalog
  return 400 rather than 404

### Fixed

- Item listing `next` pagination links dropped `filter`/`query` params
- Empty datetime intervals (`""`, `/`, `../..`) and out-of-range bbox
  latitude/longitude now return 400 instead of 200/500
- Scoped search on a nonexistent catalog returns 404 (was empty 200)
- cql2-text filters on listing routes were serialized to JSON before
  translation, losing text-mode semantics — `IN ('x')` single-element
  lists and LIKE escaping now behave correctly; translation errors
  surface as `Error with cql2 filter: …`

## [0.2.0] - 2026-10-31

### Added

- `STAC_BASE_URL` env var sets the externally advertised link host,
  separate from the bind address
- `/collections-sortables` endpoint (mounted when either
  collections-search flag is on) plus the matching link on
  `/collections` and the OGC sortables conformance URI
- `queryables` links (Filter extension) on the landing page and on
  collection resources
- `CONTRIBUTING.md` — dev setup, test workflow, PR requirements, and
  upstream-compat conventions for new contributors
- Upstream `sfeos` test coverage: `tests/api/test_datetime_range.py`
  plus the `tests/extensions/` batch (CQL2 text/JSON-literals, filter,
  queryables-root, sortables) — 105p/208s/0F on the extensions suite

### Changed

- Root `/queryables` now returns upstream's `DEFAULT_QUERYABLES`
  verbatim; per-collection queryables merge defaults with the items
  index mapping and populate `platform.enum` via a terms aggregation
- CQL2 `LIKE` now honors escape sequences (`\%`, `\_`, `\\` literal;
  `%`/`_` → `*`/`?` wildcards), targets the analyzed field, and runs
  `case_insensitive`, matching upstream `cql2_like_to_es`
- CQL2 `in` with a non-list rhs returns upstream's exact 400
  (`Error with cql2 filter: Arg {v} is not a list`); cql2-text
  `IN ('x')` counts as a 1-element list
- `created`/`updated` CQL2 terms on collections no longer target a
  nonexistent `.keyword` sub-field

### Fixed

- GET search `next` pagination links dropped the original query
  parameters; POST `next` links hardcoded `/catalogs/search` —
  both now preserve the request URL/params and method
- Default item sort placed undated (`start_datetime`/`end_datetime`
  range) items mid-list instead of last; explicit `sortby` now gets a
  deterministic `_id` tiebreaker
- CQL2 `date`/`timestamp`/`interval` literals are validated as RFC 3339
  on search and listing routes (incl. `TIMESTAMP()`/`INTERVAL()` args
  scanned from cql2-text) — previously invalid literals could return
  200/empty instead of 400
- cql2-text `x [NOT] BETWEEN a AND b AND <rest>` silently dropped the
  trailing predicate — cql2-rs 0.4 parser bug, worked around by
  rewriting to the `BETWEEN(x, a, b)` function form pre-parse
- Negative `BETWEEN` bounds (`BETWEEN -37.3 AND -37.2`) returned 400 —
  the parser encodes unary minus as `*(-1, x)`; now folded back

## [0.1.1] - 2026-10-30

### Added

- Published multi-arch image (`ghcr.io/jonhealy1/stac-os-rs`) on `v*.*.*`
  tags via `.github/workflows/publish.yml`; `compose.release.yml` runs the
  released image without building from source

### Fixed

- Published image crashed on start (`GLIBC_2.38 not found`) — the
  cross-compiled binary needed a newer glibc than the `debian:bookworm-slim`
  runtime provided; CI image now runs on `ubuntu:24.04` matching the pinned
  build runner

## [0.1.0] - 2026-10-29

Initial release — a STAC API server in Rust (axum) backed by OpenSearch,
implementing the core spec plus the multi-tenant-catalogs extension.

### Added

**Core STAC API**
- Landing page, `/conformance`, `/api` (hand-maintained OpenAPI),
  `/sortables`, `/queryables` (root + per-collection)
- `/collections` + `/collections/{id}` and `/collections/{id}/items` +
  item reads, with generated dynamic links and `limit`/`token` paging
- Item search — `GET`/`POST /search`, `/catalogs/search`, and
  `/catalogs/{id}/search`: `collections`, `ids`, `bbox` (incl.
  antimeridian crossing via ±180° MultiPolygon split), `intersects`,
  `datetime`, `sortby`, `limit`, `fields`, `query`, `filter`, and
  opaque-token pagination

**STAC API extensions**
- Fields — include/exclude with nested paths and `*` wildcards
- Query — STACQL `eq`/`ne`/`gt`/`gte`/`lt`/`lte`/`in`/`contains`
- Filter — CQL2 JSON + text (basic-cql2, advanced comparisons, basic
  spatial predicates)
- Sort — `sortby` on search, item listings, and collections; Sortables
  endpoints (root + per-collection)
- Queryables — JSON Schema generated from the items index mapping
- Collections-search — `GET`/`POST /collections-search` and search
  params on `/collections`: `sortby`, `fields`, free-text `q`, CQL2
  `filter`, `query`, `datetime` (temporal-extent overlap), and `bbox`
  (geo_shape on the write-time-derived `bbox_shape` field)

**Multi-tenant catalogs**
- Poly-hierarchy DAG persisted in a dedicated `stac-hierarchy` index —
  `{kind, parents}` per node; link/unlink is a single-document write,
  orphans are auto-adopted under `root`
- Scoped catalog/collection/item read routes under `/catalogs/{id}`
  with contextual links (`parent` per parent, alternates as
  `related`/`duplicate`)
- Scoped search intersected with a catalog's descendant collections;
  explicitly-named out-of-scope collections return 403

**Transactions**
- Full create/update/PATCH/delete on catalogs, collections, and items
  on both the canonical `/collections` surface and the `/catalogs` scope
- PATCH supports JSON Merge Patch and RFC 6902 JSON Patch (copy/move
  deduplication, immutable `id`/`collection` guards)
- `FeatureCollection` batch POST to `.../items` (all-or-nothing) and
  `/collections/{id}/bulk_items` (`{received, success, skipped, errors}`)
- All mutating routes gated behind `ENABLE_TRANSACTIONS_EXTENSIONS`

**Optimistic concurrency**
- Strong ETags (`"<primary_term>-<seq_no>-<indexhash>"`, per-coding
  suffix for compressed bodies) on single-resource reads and writes
- `If-Match` on PUT/PATCH/DELETE — `*` and tag lists honored, checked
  version conditions the write itself (atomic, RFC 9110)

**Configuration** (env vars, read at startup)
- `OPENSEARCH_URL`, `ENABLE_TRANSACTIONS_EXTENSIONS`,
  `CATALOGS_HIDE_ALTERNATE_PARENTS`, `ENABLE_COLLECTIONS_SEARCH`,
  `ENABLE_COLLECTIONS_SEARCH_ROUTE`, `STAC_DEFAULT_*`/`STAC_GLOBAL_*`
  limit knobs, `EXCLUDED_FROM_ITEMS`, `EXCLUDED_FROM_QUERYABLES`,
  `USE_DATETIME` — see the README Configuration Reference

**Library surface**
- `read_router()` / `transaction_router()` / `build_app(state)` for
  composable axum routing; public `AppState` fields so extension
  handlers share store/link-engine/config

**Ops & testing**
- Dockerfile, `compose.yml` (API + OpenSearch + Dashboards), Makefile,
  `sample_data/` + ingest script
- CI: fmt + clippy + tests, advisory `stac-api-validator` job
- ~150 Rust tests (incl. a port of upstream's `test_catalogs.py`) and a
  vendored sfeos API suite under `tests/upstream/` running over HTTP

[Unreleased]: https://github.com/StacLabs/stac-os-rs/compare/v0.12.1...main
[0.12.1]: https://github.com/StacLabs/stac-os-rs/compare/v0.12.0...v0.12.1
[0.12.0]: https://github.com/StacLabs/stac-os-rs/compare/v0.11.0...v0.12.0
[0.11.0]: https://github.com/StacLabs/stac-os-rs/compare/v0.10.0...v0.11.0
[0.10.0]: https://github.com/StacLabs/stac-os-rs/compare/v0.9.0...v0.10.0
[0.9.0]: https://github.com/StacLabs/stac-os-rs/compare/v0.8.1...v0.9.0
[0.8.1]: https://github.com/StacLabs/stac-os-rs/compare/v0.8.0...v0.8.1
[0.8.0]: https://github.com/StacLabs/stac-os-rs/compare/v0.7.0...v0.8.0
[0.7.0]: https://github.com/StacLabs/stac-os-rs/compare/v0.6.0...v0.7.0
[0.6.0]: https://github.com/StacLabs/stac-os-rs/compare/v0.5.0...v0.6.0
[0.5.0]: https://github.com/StacLabs/stac-os-rs/compare/v0.4.0...v0.5.0
[0.4.0]: https://github.com/StacLabs/stac-os-rs/compare/v0.3.0...v0.4.0
[0.3.0]: https://github.com/StacLabs/stac-os-rs/compare/v0.2.0...v0.3.0
[0.2.0]: https://github.com/StacLabs/stac-os-rs/compare/v0.1.1...v0.2.0
[0.1.1]: https://github.com/StacLabs/stac-os-rs/compare/v0.1.0...v0.1.1
[0.1.0]: https://github.com/StacLabs/stac-os-rs/releases/tag/v0.1.0

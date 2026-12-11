// src/bin/exporter.rs — `stac-os-exporter`: materialized export
// sidecar for `?f=` formats the API can't stream (parquet,
// flatgeobuf).
//
// The API answers `?f=parquet`/`?f=fgb` with a `303` here. `/export`
// replays `src` (an API path+query whose `f` was rewritten to
// `ndjson`) against `API_BASE_URL`, parses each newline-delimited
// STAC Item, and writes stac-geoparquet / flatgeobuf to
// `EXPORT_DIR/{sha256(f|canonical src)}.{ext}` — `src` is
// canonicalized first (see `canonical_src`) so equivalent spellings
// of one query build exactly one export. Finished files are served under
// `/exports/` with HTTP `Range` support. `src` is a path+query only —
// never a full URL — so this can't be turned into an open proxy.
//
// Concurrent `/export` calls for the same `src` dedupe on a
// `{key}.building` marker: the loser gets `202` + a `Location` back
// here to poll (which 303s once the file exists). The marker carries
// JSON job state (`{state, items, estimatedItems, startedSecs}`)
// refreshed as the build streams — `GET /export/status/{key}.{ext}`
// turns that into a `ready`/`building`/`failed`/`unknown` status
// report (a completed build leaves a `{key}.status` sidecar for the
// final item/size counts). Before streaming, one
// `f=geojson&limit=1` replay reads `numberMatched` — `Empty`/
// `TooLarge` fail before the dump opens and the count seeds
// `estimatedItems` progress. Deterministic build failures (4xx —
// empty result, null-geometry, item cap) are cached in a
// `{key}.failed` marker and replayed for `EXPORT_FAILED_TTL`
// seconds instead of rebuilding on every poll. Builds run
// synchronously — a huge export can outlive a client, but the file
// still lands in `EXPORT_DIR` so the retry is a cache hit.

use axum::{
    extract::{Path, Query, State},
    http::{header, StatusCode},
    response::{IntoResponse, Redirect, Response},
    routing::get,
    Json, Router,
};
use futures_util::StreamExt;
use serde::Deserialize;
use serde_json::json;
use sha2::{Digest, Sha256};
use std::path::PathBuf;
use std::sync::Arc;
use tower_http::services::ServeDir;

struct ExporterState {
    /// `API_BASE_URL` — the API `src` path+query is replayed against
    /// (e.g. `http://api:3000` in compose).
    api_base_url: String,
    /// `EXPORT_DIR` — `.building` markers and `.parquet.tmp` work
    /// files live here; finished files land in `files/`, which is the
    /// only subtree `/exports` serves.
    export_dir: PathBuf,
    /// `EXPORT_DIR/files/` — the `ServeDir` root; only completed
    /// exports ever live here, so in-progress artifacts are never
    /// reachable over HTTP.
    files_dir: PathBuf,
    /// `EXPORT_MAX_ITEMS` — build aborts with a 413 past this many
    /// items. `None` = unbounded (the API's `STAC_MAX_EXPORT_ITEMS`
    /// may already bound the `src` stream).
    max_items: Option<u64>,
    /// `EXPORT_NULL_GEOMETRY` — `error` (default): a null-geometry
    /// item fails the build loudly rather than silently shrinking
    /// the export; `skip`: drop them with a warn; `empty` (fgb
    /// only): write them as empty-geometry features with the spatial
    /// index disabled — GDAL's `SPATIAL_INDEX=NO` convention —
    /// while parquet still errors since `stac::geoparquet`
    /// hard-parses `geometry` as a `geojson::Geometry`.
    null_geometry: NullGeometryMode,
    /// `EXPORT_MAX_BUILDS` (default 4) — concurrent build cap;
    /// callers over the limit get the same 202+`Location` poll as an
    /// in-flight export.
    builds: tokio::sync::Semaphore,
    /// `EXPORT_FAILED_TTL` (default 300 s) — how long a deterministic
    /// build failure (4xx: `Empty`, `NullGeometry`, `TooLarge`) is
    /// cached in a `{key}.failed` marker and replayed instead of
    /// re-running a build that can't succeed.
    failed_ttl: std::time::Duration,
    /// `EXPORT_FILE_TTL` (seconds, unset = keep forever) — a
    /// background sweep deletes finished files and `.failed` markers
    /// older than this. `EXPORT_DIR` otherwise grows without bound.
    file_ttl: Option<std::time::Duration>,
    client: reqwest::Client,
}

#[derive(Deserialize)]
struct ExportQuery {
    /// API path+query to replay — e.g. `/search?f=ndjson&collections=x`.
    src: String,
    /// Materialized output format — `parquet` or `fgb` (canonical).
    f: Option<String>,
}

/// `EXPORT_NULL_GEOMETRY` policy for legal-STAC `geometry: null`
/// items.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum NullGeometryMode {
    /// Default — fail the build with a 422.
    Error,
    /// Drop null-geometry items with a warn.
    Skip,
    /// fgb only — encode them as empty geometries and disable the
    /// spatial index (GDAL's `SPATIAL_INDEX=NO` degrade). Parquet
    /// treats this as `Error`: stac-geoparquet can't encode a
    /// missing geometry.
    Empty,
}

/// A materialized output format this sidecar can build.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum ExportFormat {
    Parquet,
    FlatGeobuf,
    /// Verbatim ndjson passthrough — durable file form of the API's
    /// own stream, no re-encoding.
    NdJson,
}

impl ExportFormat {
    /// Parse the `/export` `f` — canonical name or alias, `None`
    /// defaulting to parquet.
    fn from_name(name: Option<&str>) -> Option<Self> {
        match name {
            None | Some("parquet") | Some("geoparquet") => Some(Self::Parquet),
            Some("fgb") | Some("flatgeobuf") => Some(Self::FlatGeobuf),
            Some("ndjson") | Some("jsonl") => Some(Self::NdJson),
            Some(_) => None,
        }
    }

    /// Canonical `f` — the cache-key component the API's redirect
    /// already carries, so aliases share one cache entry.
    fn canonical(self) -> &'static str {
        match self {
            Self::Parquet => "parquet",
            Self::FlatGeobuf => "fgb",
            Self::NdJson => "ndjson",
        }
    }

    /// Output file extension (and tmp-file stem).
    fn extension(self) -> &'static str {
        match self {
            Self::Parquet => "parquet",
            Self::FlatGeobuf => "fgb",
            Self::NdJson => "ndjson",
        }
    }
}

/// Cache key for one (format, src) export job — the output filename.
fn export_key(src: &str, f: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(f.as_bytes());
    hasher.update(b"|");
    hasher.update(src.as_bytes());
    format!("{:x}", hasher.finalize())
}

/// Normalize a `src` path+query so requests that produce the same
/// ndjson replay hash to one export: params are decoded and
/// re-encoded canonically, sorted by (key, value); `limit` is
/// dropped (the ndjson stream ignores it); `f` is forced to `ndjson`
/// (the only replay the sidecar understands — `f=geojson` in a
/// hand-rolled `src` previously failed the build); `collections`,
/// `ids`, and `fields` comma-lists are order-insensitive and sorted;
/// `bbox` number spellings normalize (`10.0`/`1e2`/`10` hash alike).
/// Order-sensitive params (`sortby`, `bbox` part order, `token`) are
/// left alone — they change the output. Structured params whose
/// semantics live inside a single value (`filter`, `query`,
/// `intersects`, `datetime`, `q`) stay byte-exact.
fn canonical_src(src: &str) -> String {
    let (path, query) = src.split_once('?').unwrap_or((src, ""));
    let mut pairs: Vec<(String, String)> = url::form_urlencoded::parse(query.as_bytes())
        .filter(|(k, _)| k != "limit")
        .map(|(k, v)| {
            let key = k.into_owned();
            let value = match key.as_str() {
                // Order-insensitive comma lists — set semantics.
                "collections" | "ids" | "fields" => {
                    let mut parts: Vec<&str> = v.split(',').collect();
                    parts.sort_unstable();
                    parts.join(",")
                }
                "bbox" => v
                    .split(',')
                    .map(canonical_number)
                    .collect::<Vec<_>>()
                    .join(","),
                // The replay only understands ndjson — normalize so
                // `/export?src=...f=parquet` (or a missing f) can't
                // poison the build with a FeatureCollection body.
                "f" => "ndjson".to_string(),
                _ => v.into_owned(),
            };
            (key, value)
        })
        .collect();
    if !pairs.iter().any(|(k, _)| k == "f") {
        pairs.push(("f".to_string(), "ndjson".to_string()));
    }
    pairs.sort();
    format!(
        "{path}?{}",
        url::form_urlencoded::Serializer::new(String::new())
            .extend_pairs(pairs)
            .finish()
    )
}

/// Canonical numeric spelling for one `bbox` component: `10.0`,
/// `1e2`, `-0.0`, and `10` all mean the same ordinate. Non-numeric
/// input passes through untouched.
fn canonical_number(s: &str) -> String {
    match s.parse::<f64>() {
        Ok(f) if f.fract() == 0.0 && f >= i64::MIN as f64 && f <= i64::MAX as f64 => {
            (f as i64).to_string()
        }
        Ok(f) => f.to_string(),
        Err(_) => s.to_string(),
    }
}

#[derive(Debug)]
enum ExportError {
    /// The `src` replay against the API failed.
    Upstream(String),
    /// `EXPORT_MAX_ITEMS` exceeded mid-stream.
    TooLarge { max: u64 },
    /// The `src` stream produced no items — a parquet file needs a
    /// schema, which an empty item set can't provide.
    Empty,
    /// Null-geometry items can't be encoded (`EXPORT_NULL_GEOMETRY`
    /// not set to `skip`).
    NullGeometry { count: usize },
    /// Client-supplied input is wrong — unknown `f` or an `src` that
    /// isn't a path.
    BadRequest(String),
    /// Item decode or parquet write failure.
    Build(String),
}

impl ExportError {
    /// HTTP status + client-facing detail (also the `.failed` marker
    /// payload).
    fn status_detail(&self) -> (StatusCode, String) {
        match self {
            ExportError::Upstream(m) => (
                StatusCode::BAD_GATEWAY,
                format!("export source fetch failed: {m}"),
            ),
            ExportError::TooLarge { max } => (
                StatusCode::PAYLOAD_TOO_LARGE,
                format!("export exceeds EXPORT_MAX_ITEMS ({max} items)"),
            ),
            ExportError::Empty => (
                StatusCode::UNPROCESSABLE_ENTITY,
                "export produced no items".to_string(),
            ),
            ExportError::NullGeometry { count } => (
                StatusCode::UNPROCESSABLE_ENTITY,
                format!(
                    "{count} item(s) have geometry:null, which the export formats can't encode — set EXPORT_NULL_GEOMETRY=skip to drop them"
                ),
            ),
            ExportError::BadRequest(m) => (StatusCode::BAD_REQUEST, m.clone()),
            ExportError::Build(m) => (StatusCode::INTERNAL_SERVER_ERROR, m.clone()),
        }
    }

    /// Client-input (4xx) failures are deterministic — the same `src`
    /// replays the same error — so they're worth caching in a
    /// `.failed` marker. `Upstream`/`Build` may be transient
    /// (unreachable API, full disk) and retry on the next poll.
    fn deterministic(&self) -> bool {
        matches!(
            self,
            ExportError::TooLarge { .. } | ExportError::Empty | ExportError::NullGeometry { .. }
        )
    }
}

impl IntoResponse for ExportError {
    fn into_response(self) -> Response {
        let (status, detail) = self.status_detail();
        (status, Json(json!({ "detail": detail }))).into_response()
    }
}

/// Delete finished exports, their `{stem}.status` sidecars, and
/// `.failed` markers older than the file TTL. `.building` markers
/// and `.tmp` work files are untouched — they belong to in-flight
/// builds (a build outliving the TTL is a misconfiguration, not a
/// reason to break its marker).
fn sweep_expired(
    export_dir: &std::path::Path,
    files_dir: &std::path::Path,
    ttl: std::time::Duration,
) {
    let expired = |path: &std::path::Path| {
        std::fs::metadata(path)
            .and_then(|m| m.modified())
            .ok()
            .and_then(|t| t.elapsed().ok())
            .is_some_and(|age| age > ttl)
    };
    if let Ok(entries) = std::fs::read_dir(files_dir) {
        for entry in entries.flatten() {
            if expired(&entry.path()) {
                // The `{stem}.status` sidecar ages out with its file.
                if let Some(stem) = entry
                    .file_name()
                    .to_str()
                    .and_then(|n| n.rsplit_once('.').map(|(s, _)| s.to_string()))
                {
                    let _ = std::fs::remove_file(export_dir.join(format!("{stem}.status")));
                }
                let _ = std::fs::remove_file(entry.path());
            }
        }
    }
    if let Ok(entries) = std::fs::read_dir(export_dir) {
        for entry in entries.flatten() {
            if entry
                .file_name()
                .to_str()
                .is_some_and(|n| n.ends_with(".failed") || n.ends_with(".status"))
                && expired(&entry.path())
            {
                let _ = std::fs::remove_file(entry.path());
            }
        }
    }
}

/// Replay a cached deterministic failure while its `.failed` marker
/// is younger than `EXPORT_FAILED_TTL`. Stale or corrupt markers are
/// removed so the build retries.
fn read_failed(path: &std::path::Path, ttl: std::time::Duration) -> Option<Response> {
    let meta = std::fs::metadata(path).ok()?;
    let fresh = meta
        .modified()
        .ok()
        .and_then(|mtime| mtime.elapsed().ok())
        .is_some_and(|age| age < ttl);
    if !fresh {
        let _ = std::fs::remove_file(path);
        return None;
    }
    let body: serde_json::Value = serde_json::from_slice(&std::fs::read(path).ok()?).ok()?;
    let status = StatusCode::from_u16(body["status"].as_u64()? as u16).ok()?;
    let detail = body["detail"].as_str()?;
    Some((status, Json(json!({ "detail": detail }))).into_response())
}

/// Persist a deterministic failure so subsequent `/export` calls for
/// the same key replay it instead of re-running a doomed build.
fn write_failed(path: &std::path::Path, error: &ExportError) {
    let (status, detail) = error.status_detail();
    let Ok(body) = serde_json::to_vec(&json!({ "status": status.as_u16(), "detail": detail }))
    else {
        return;
    };
    // tmp + rename — a partially-written marker would replay as
    // corrupt (harmless, but it forfeits the failure cache).
    let tmp = path.with_extension("failed.tmp");
    if std::fs::write(&tmp, body).is_ok() {
        let _ = std::fs::rename(&tmp, path);
    }
}

fn unix_secs() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

/// Refresh the `{key}.building` marker with live job state
/// (tmp+rename — the marker is also the singleflight lock, so it
/// is never absent mid-build). `queued` never reaches disk: a
/// marker exists only while a build permit is held, i.e. the job
/// is really `building`.
fn write_status(marker: &std::path::Path, items: u64, estimated: Option<u64>, started_secs: u64) {
    let Ok(body) = serde_json::to_vec(&json!({
        "state": "building",
        "items": items,
        "estimatedItems": estimated,
        "startedSecs": started_secs,
    })) else {
        return;
    };
    let tmp = marker.with_extension("building.tmp");
    if std::fs::write(&tmp, body).is_ok() {
        let _ = std::fs::rename(&tmp, marker);
    }
}

/// Terminal sidecar `{key}.status` — lets `/export/status` report
/// the final item count + file size after the build marker is gone.
fn write_ready(path: &std::path::Path, items: u64, size: u64) {
    let Ok(body) = serde_json::to_vec(&json!({
        "state": "ready",
        "items": items,
        "fileSizeBytes": size,
        "finishedSecs": unix_secs(),
    })) else {
        return;
    };
    let tmp = path.with_extension("status.tmp");
    if std::fs::write(&tmp, body).is_ok() {
        let _ = std::fs::rename(&tmp, path);
    }
}

/// Preflight src: same canonical query but `f=geojson&limit=1` —
/// reads `numberMatched` off the FeatureCollection without pulling
/// the dump.
fn preflight_src(src: &str) -> String {
    let (path, query) = src.split_once('?').unwrap_or((src, ""));
    let mut kept: Vec<&str> = Vec::new();
    for pair in query.split('&').filter(|s| !s.is_empty()) {
        let key = pair.split('=').next().unwrap_or("");
        if key != "f" && key != "limit" {
            kept.push(pair);
        }
    }
    if kept.is_empty() {
        format!("{path}?f=geojson&limit=1")
    } else {
        format!("{path}?{}&f=geojson&limit=1", kept.join("&"))
    }
}

/// One cheap replay for `numberMatched`: `Empty`/`TooLarge` can
/// fail before the ndjson stream opens, and the count seeds the
/// `estimatedItems` progress denominator. `None` = the endpoint
/// didn't report a match count (streaming policy decides as before).
async fn preflight_count(state: &ExporterState, src: &str) -> Result<Option<u64>, ExportError> {
    let url = format!(
        "{}{}",
        state.api_base_url.trim_end_matches('/'),
        preflight_src(src)
    );
    let resp = state
        .client
        .get(&url)
        .header(header::ACCEPT_ENCODING, "identity")
        .send()
        .await
        .map_err(|e| ExportError::Upstream(e.to_string()))?;
    if !resp.status().is_success() {
        return Err(ExportError::Upstream(format!(
            "{} from src preflight",
            resp.status()
        )));
    }
    let body = resp
        .bytes()
        .await
        .map_err(|e| ExportError::Upstream(e.to_string()))?;
    Ok(serde_json::from_slice::<serde_json::Value>(&body)
        .ok()
        .and_then(|v| v.get("numberMatched").and_then(|n| n.as_u64())))
}

async fn export(
    State(state): State<Arc<ExporterState>>,
    Query(query): Query<ExportQuery>,
) -> Result<Response, ExportError> {
    let Some(format) = ExportFormat::from_name(query.f.as_deref()) else {
        return Err(ExportError::BadRequest(format!(
            "format '{}' is not supported by this exporter",
            query.f.as_deref().unwrap_or("")
        )));
    };
    let src = query.src.trim();
    // Path+query only — `//host/...` or a full URL would turn this
    // into an SSRF relay.
    if !src.starts_with('/') || src.starts_with("//") {
        return Err(ExportError::BadRequest(
            "src must be an API path (e.g. /search?f=ndjson)".to_string(),
        ));
    }

    // Canonicalize once — it becomes both the cache key input and
    // the replayed src, so equivalent spellings of one query build
    // exactly one export.
    let src = canonical_src(src);
    let key = export_key(&src, format.canonical());
    let ext = format.extension();
    let dst = state.files_dir.join(format!("{key}.{ext}"));
    let marker = state.export_dir.join(format!("{key}.building"));
    let failed = state.export_dir.join(format!("{key}.failed"));
    let file_uri = format!("/exports/{key}.{ext}");

    if dst.exists() {
        return Ok(Redirect::to(&file_uri).into_response());
    }
    // A fresh `.failed` marker replays the deterministic error —
    // without it every poll would re-run a build that can't succeed.
    if let Some(cached) = read_failed(&failed, state.failed_ttl) {
        return Ok(cached);
    }
    let status_uri = format!("/export/status/{key}.{ext}");
    let poll = format!(
        "/export?{}",
        url::form_urlencoded::Serializer::new(String::new())
            .extend_pairs([("src", src.as_str()), ("f", format.canonical())])
            .finish()
    );
    let queued = |status: &str| {
        (
            StatusCode::ACCEPTED,
            [
                (header::LOCATION, poll.as_str()),
                (header::RETRY_AFTER, "5"),
            ],
            Json(json!({ "status": status, "file": file_uri, "statusPath": status_uri })),
        )
            .into_response()
    };
    // Atomic claim: only one task builds a given key.
    let started_secs = unix_secs();
    let claimed_at = std::time::Instant::now();
    match std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&marker)
    {
        Ok(_) => write_status(&marker, 0, None, started_secs),
        Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
            return Ok(queued("building"));
        }
        Err(e) => return Err(ExportError::Build(format!("export marker: {e}"))),
    }
    let _active = ActiveJob::acquire();
    let _permit = match state.builds.try_acquire() {
        Ok(permit) => permit,
        Err(_) => {
            let _ = std::fs::remove_file(&marker);
            return Ok(queued("queued"));
        }
    };

    let result = build_export(&state, &src, &key, format, &marker, started_secs).await;
    let _ = std::fs::remove_file(&marker);
    let duration = claimed_at.elapsed().as_secs_f64();
    match result {
        Ok(items) => {
            let size = std::fs::metadata(&dst).map(|m| m.len()).unwrap_or(0);
            write_ready(&state.export_dir.join(format!("{key}.status")), items, size);
            metrics::counter!("export_jobs_total", "format" => format.canonical(), "state" => "ready")
                .increment(1);
            metrics::histogram!("export_duration_seconds", "format" => format.canonical(), "state" => "ready")
                .record(duration);
            metrics::counter!("export_items_total", "format" => format.canonical())
                .increment(items);
            metrics::histogram!("export_file_size_bytes", "format" => format.canonical())
                .record(size as f64);
            tracing::info!(
                key,
                format = format.canonical(),
                items,
                bytes = size,
                "export built"
            );
            Ok(Redirect::to(&file_uri).into_response())
        }
        Err(e) => {
            metrics::counter!("export_jobs_total", "format" => format.canonical(), "state" => "failed")
                .increment(1);
            metrics::histogram!("export_duration_seconds", "format" => format.canonical(), "state" => "failed")
                .record(duration);
            let _ = std::fs::remove_file(state.export_dir.join(format!("{key}.{ext}.tmp")));
            if e.deterministic() && !state.failed_ttl.is_zero() {
                write_failed(&failed, &e);
            }
            Err(e)
        }
    }
}

/// `export_active_jobs{state="building"}` accounting — incremented
/// on claim, decremented on drop so every early return out of
/// `export()` stays balanced.
struct ActiveJob;

impl ActiveJob {
    fn acquire() -> Self {
        metrics::gauge!("export_active_jobs", "state" => "building").increment(1.0);
        Self
    }
}

impl Drop for ActiveJob {
    fn drop(&mut self) {
        metrics::gauge!("export_active_jobs", "state" => "building").decrement(1.0);
    }
}

/// Replay `src` against the API, parse the ndjson stream into
/// `stac::Item`s, and write `{key}.{ext}` (via a `.tmp` + rename so
/// readers never see a partial file). A `f=geojson&limit=1`
/// preflight reads `numberMatched` first — `Empty`/`TooLarge` fail
/// before the dump opens and the count drives progress updates
/// written into the `.building` marker (~1/s).
async fn build_export(
    state: &ExporterState,
    src: &str,
    key: &str,
    format: ExportFormat,
    marker: &std::path::Path,
    started_secs: u64,
) -> Result<u64, ExportError> {
    let estimated = preflight_count(state, src).await?;
    if estimated == Some(0) {
        return Err(ExportError::Empty);
    }
    if let (Some(count), Some(max)) = (estimated, state.max_items) {
        if count > max {
            return Err(ExportError::TooLarge { max });
        }
    }
    let mut last_status = std::time::Instant::now();

    let resp = fetch_stream(state, src).await?;
    let mut stream = resp.bytes_stream();
    let mut buf: Vec<u8> = Vec::new();
    let ext = format.extension();
    let tmp = state.export_dir.join(format!("{key}.{ext}.tmp"));
    let dst = state.files_dir.join(format!("{key}.{ext}"));

    // Verbatim passthrough — the API's ndjson stream lands on disk
    // line-for-line; no `stac::Item` parse, so only the item cap and
    // empty-set policy apply.
    if format == ExportFormat::NdJson {
        let mut file = tokio::io::BufWriter::new(
            tokio::fs::File::create(&tmp)
                .await
                .map_err(|e| ExportError::Build(format!("create tmp: {e}")))?,
        );
        let mut count = 0u64;
        while let Some(chunk) = stream.next().await {
            let chunk = chunk.map_err(|e| ExportError::Upstream(e.to_string()))?;
            buf.extend_from_slice(&chunk);
            while let Some(pos) = buf.iter().position(|&b| b == b'\n') {
                let line: Vec<u8> = buf.drain(..=pos).collect();
                push_ndjson_line(&mut file, &line, &mut count, state.max_items).await?;
                if last_status.elapsed() >= std::time::Duration::from_secs(1) {
                    write_status(marker, count, estimated, started_secs);
                    last_status = std::time::Instant::now();
                }
            }
        }
        push_ndjson_line(&mut file, &buf, &mut count, state.max_items).await?;
        tokio::io::AsyncWriteExt::flush(&mut file)
            .await
            .map_err(|e| ExportError::Build(format!("flush tmp: {e}")))?;
        file.get_mut()
            .sync_all()
            .await
            .map_err(|e| ExportError::Build(format!("sync tmp: {e}")))?;
        if count == 0 {
            return Err(ExportError::Empty);
        }
        std::fs::rename(&tmp, &dst).map_err(|e| ExportError::Build(format!("rename: {e}")))?;
        return Ok(count);
    }

    // Stream the ndjson body line by line — memory is O(items), which
    // stac-geoparquet needs anyway for whole-file schema inference.
    let mut items: Vec<stac::Item> = Vec::new();
    let mut null_geometry = 0usize;
    // `empty` keeps null-geometry items in the row set — only fgb
    // can encode them (as empty geometries); parquet resolves to
    // `error` below.
    let keep_nulls =
        state.null_geometry == NullGeometryMode::Empty && format == ExportFormat::FlatGeobuf;
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.map_err(|e| ExportError::Upstream(e.to_string()))?;
        buf.extend_from_slice(&chunk);
        while let Some(pos) = buf.iter().position(|&b| b == b'\n') {
            let line: Vec<u8> = buf.drain(..=pos).collect();
            push_line(
                &line,
                &mut items,
                state.max_items,
                &mut null_geometry,
                keep_nulls,
            )?;
            if last_status.elapsed() >= std::time::Duration::from_secs(1) {
                write_status(
                    marker,
                    items.len() as u64 + null_geometry as u64,
                    estimated,
                    started_secs,
                );
                last_status = std::time::Instant::now();
            }
        }
    }
    if !buf.is_empty() {
        push_line(
            &buf,
            &mut items,
            state.max_items,
            &mut null_geometry,
            keep_nulls,
        )?;
    }
    if null_geometry > 0 {
        match state.null_geometry {
            NullGeometryMode::Skip => {
                tracing::warn!(null_geometry, "export: dropped null-geometry items");
            }
            _ => {
                return Err(ExportError::NullGeometry {
                    count: null_geometry,
                })
            }
        }
    }
    if items.is_empty() {
        return Err(ExportError::Empty);
    }

    let n = items.len() as u64;
    // Arrow/parquet and flatbuffer encoding is CPU-bound — keep it
    // off the async executor.
    tokio::task::spawn_blocking(move || {
        let mut file = std::fs::File::create(&tmp)
            .map_err(|e| ExportError::Build(format!("create tmp: {e}")))?;
        match format {
            ExportFormat::Parquet => stac::geoparquet::into_writer(&mut file, items)
                .map_err(|e| ExportError::Build(format!("geoparquet write: {e}")))?,
            ExportFormat::FlatGeobuf => write_fgb(items, &mut file)?,
            // ndjson streams verbatim to tmp and returns early.
            ExportFormat::NdJson => unreachable!("ndjson writes during the stream"),
        }
        file.sync_all()
            .map_err(|e| ExportError::Build(format!("sync tmp: {e}")))?;
        // tmp and dst share the EXPORT_DIR tree — same filesystem, so
        // rename stays atomic (mounting `files/` elsewhere → EXDEV).
        std::fs::rename(&tmp, &dst).map_err(|e| ExportError::Build(format!("rename: {e}")))
    })
    .await
    .map_err(|e| ExportError::Build(format!("build task: {e}")))??;
    Ok(n)
}

/// GET `src` off the API — `identity` encoding only, since a
/// compressed `?f=ndjson` reply needs decoder features reqwest
/// isn't built with and a same-network hop doesn't want the
/// compress/decompress round trip anyway. A non-2xx answer gets
/// its body bounded to 4 KB — a proxy in front of the API could
/// reply with an unbounded HTML error page.
async fn fetch_stream(state: &ExporterState, src: &str) -> Result<reqwest::Response, ExportError> {
    let url = format!("{}{}", state.api_base_url.trim_end_matches('/'), src);
    let resp = state
        .client
        .get(&url)
        .header(header::ACCEPT_ENCODING, "identity")
        .send()
        .await
        .map_err(|e| ExportError::Upstream(e.to_string()))?;
    let status = resp.status();
    if !status.is_success() {
        let mut body = Vec::new();
        let mut resp = resp;
        while body.len() < 4096 {
            match resp.chunk().await {
                Ok(Some(chunk)) => body.extend_from_slice(&chunk),
                _ => break,
            }
        }
        let body = String::from_utf8_lossy(&body);
        return Err(ExportError::Upstream(format!("{status} from src: {body}")));
    }
    Ok(resp)
}

/// Write one stream line verbatim to the materialized ndjson file —
/// blank lines skipped, item cap enforced, `count` = lines written.
async fn push_ndjson_line(
    file: &mut (impl tokio::io::AsyncWrite + Unpin),
    line: &[u8],
    count: &mut u64,
    max_items: Option<u64>,
) -> Result<(), ExportError> {
    if line.iter().all(|b| b.is_ascii_whitespace()) {
        return Ok(());
    }
    if let Some(max) = max_items {
        if *count >= max {
            return Err(ExportError::TooLarge { max });
        }
    }
    tokio::io::AsyncWriteExt::write_all(file, line)
        .await
        .map_err(|e| ExportError::Build(format!("write tmp: {e}")))?;
    tokio::io::AsyncWriteExt::write_all(file, b"\n")
        .await
        .map_err(|e| ExportError::Build(format!("write tmp: {e}")))?;
    *count += 1;
    Ok(())
}

fn push_line(
    line: &[u8],
    items: &mut Vec<stac::Item>,
    max_items: Option<u64>,
    null_geometry: &mut usize,
    keep_nulls: bool,
) -> Result<(), ExportError> {
    if line.iter().all(|b| b.is_ascii_whitespace()) {
        return Ok(());
    }
    if let Some(max) = max_items {
        if items.len() as u64 >= max {
            return Err(ExportError::TooLarge { max });
        }
    }
    let item: stac::Item = serde_json::from_slice(line)
        .map_err(|e| ExportError::Build(format!("src line is not a STAC item: {e}")))?;
    // `stac::geoparquet` hard-parses `geometry` as a
    // `geojson::Geometry` — a legal-STAC `geometry: null` can't
    // encode. Counted out of `items` here; `build_export` decides
    // (error vs. warn+skip) once the stream is done. `keep_nulls`
    // (EXPORT_NULL_GEOMETRY=empty, fgb only) instead keeps the
    // item for empty-geometry encoding.
    if item.geometry.is_none() {
        if keep_nulls {
            items.push(item);
        } else {
            *null_geometry += 1;
        }
        return Ok(());
    }
    items.push(item);
    Ok(())
}

// --- FlatGeobuf encoding ---
//
// FGB needs a fixed column schema in the header, so the whole item
// set is scanned once (rows are already buffered for parquet anyway):
// `id`/`collection` are plain string columns, every `properties.*`
// key becomes a typed column (Bool/Long/Double/String — merged across
// rows, int+float promoting to Double), the RFC 3339 `datetime`/
// `start_datetime`/`end_datetime` keys become FGB DateTime columns,
// and nested objects/arrays or cross-kind type conflicts degrade to
// Json columns (value serialized to JSON text). `assets` rides along
// as a Json column when any row has them. A property key colliding
// with a core column name is disambiguated as `properties.<key>`.

/// One item flattened for FGB encoding — geometry/properties/
/// assets pre-serialized so inference and writing share one pass.
struct FgbRow {
    id: String,
    collection: Option<String>,
    /// Serialized GeoJSON geometry — the `geozero` reader input.
    geometry_json: String,
    properties: serde_json::Map<String, serde_json::Value>,
    /// Serialized assets object — only when the item has any.
    assets_json: Option<String>,
}

fn into_rows(items: Vec<stac::Item>) -> Result<Vec<FgbRow>, ExportError> {
    items
        .into_iter()
        .map(|item| {
            let geometry_json = match item.geometry.as_ref() {
                Some(geometry) => serde_json::to_string(geometry)
                    .map_err(|e| ExportError::Build(format!("item '{}' geometry: {e}", item.id)))?,
                // EXPORT_NULL_GEOMETRY=empty (fgb): an empty
                // GeometryCollection yields zero parts — the writer
                // emits an empty geometry, GDAL's null-geometry
                // convention.
                None => "{\"type\":\"GeometryCollection\",\"geometries\":[]}".to_string(),
            };
            let properties = match serde_json::to_value(&item.properties) {
                Ok(serde_json::Value::Object(map)) => map,
                _ => serde_json::Map::new(),
            };
            let assets_json = if item.assets.is_empty() {
                None
            } else {
                serde_json::to_string(&item.assets).ok()
            };
            Ok(FgbRow {
                id: item.id,
                collection: item.collection,
                geometry_json,
                properties,
                assets_json,
            })
        })
        .collect()
}

/// Merged value kind for one property key across rows.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Merge {
    Bool,
    Int,
    Float,
    Str,
    /// Objects/arrays — or any cross-kind conflict — written as JSON
    /// text in a Json column.
    Json,
}

fn kind_of(v: &serde_json::Value) -> Merge {
    match v {
        serde_json::Value::Bool(_) => Merge::Bool,
        serde_json::Value::Number(n) if n.as_i64().is_some() => Merge::Int,
        serde_json::Value::Number(_) => Merge::Float,
        serde_json::Value::String(_) => Merge::Str,
        _ => Merge::Json,
    }
}

/// Type union: ints and floats coexist as Double; every other
/// cross-kind mix degrades to Json.
fn combine(a: Merge, b: Merge) -> Merge {
    match (a, b) {
        (x, y) if x == y => x,
        (Merge::Int, Merge::Float) | (Merge::Float, Merge::Int) => Merge::Float,
        _ => Merge::Json,
    }
}

/// The FGB type a merged property key becomes — the three RFC 3339
/// datetime keys of STAC common metadata get real DateTime columns.
/// Malformed timestamps can't reach here: all three are typed
/// `Datetime` fields on `stac::Item`, so `push_line` rejects them.
fn property_col_type(key: &str, merged: Merge) -> flatgeobuf::ColumnType {
    use flatgeobuf::ColumnType;
    match merged {
        Merge::Bool => ColumnType::Bool,
        Merge::Int => ColumnType::Long,
        Merge::Float => ColumnType::Double,
        Merge::Json => ColumnType::Json,
        Merge::Str => match key {
            "datetime" | "start_datetime" | "end_datetime" => ColumnType::DateTime,
            _ => ColumnType::String,
        },
    }
}

/// Where a column's value comes from.
enum ColSource {
    Id,
    Collection,
    Assets,
    Property(String),
}

struct ColSpec {
    name: String,
    col_type: flatgeobuf::ColumnType,
    source: ColSource,
}

/// Schema for the whole row set: `id`, `collection`, one column per
/// `properties.*` key (sorted — deterministic across rebuilds of the
/// same query), then `assets`. Union of keys, types merged per key.
fn infer_columns(rows: &[FgbRow]) -> Vec<ColSpec> {
    let mut merged: std::collections::BTreeMap<String, Merge> = Default::default();
    let mut has_assets = false;
    for row in rows {
        has_assets |= row.assets_json.is_some();
        for (key, value) in &row.properties {
            if value.is_null() {
                continue;
            }
            merged
                .entry(key.clone())
                .and_modify(|m| *m = combine(*m, kind_of(value)))
                .or_insert_with(|| kind_of(value));
        }
    }
    let mut columns = vec![
        ColSpec {
            name: "id".to_string(),
            col_type: flatgeobuf::ColumnType::String,
            source: ColSource::Id,
        },
        ColSpec {
            name: "collection".to_string(),
            col_type: flatgeobuf::ColumnType::String,
            source: ColSource::Collection,
        },
    ];
    for (key, m) in merged {
        // A property shadowing a core column gets a disambiguated
        // name — FGB column names must be unique.
        let name = if matches!(key.as_str(), "id" | "collection" | "assets") {
            format!("properties.{key}")
        } else {
            key.clone()
        };
        columns.push(ColSpec {
            name,
            col_type: property_col_type(&key, m),
            source: ColSource::Property(key),
        });
    }
    if has_assets {
        columns.push(ColSpec {
            name: "assets".to_string(),
            col_type: flatgeobuf::ColumnType::Json,
            source: ColSource::Assets,
        });
    }
    columns
}

/// FlatGeobuf geometry type for one GeoJSON geometry value.
fn fgb_geometry_type(value: &geojson::GeometryValue) -> flatgeobuf::GeometryType {
    use flatgeobuf::GeometryType;
    match value {
        geojson::GeometryValue::Point { .. } => GeometryType::Point,
        geojson::GeometryValue::MultiPoint { .. } => GeometryType::MultiPoint,
        geojson::GeometryValue::LineString { .. } => GeometryType::LineString,
        geojson::GeometryValue::MultiLineString { .. } => GeometryType::MultiLineString,
        geojson::GeometryValue::Polygon { .. } => GeometryType::Polygon,
        geojson::GeometryValue::MultiPolygon { .. } => GeometryType::MultiPolygon,
        geojson::GeometryValue::GeometryCollection { .. } => GeometryType::GeometryCollection,
    }
}

/// The type a geometry becomes under the writer's GDAL-style
/// single-to-multi promotion.
fn promoted_geometry_type(geometry_type: flatgeobuf::GeometryType) -> flatgeobuf::GeometryType {
    use flatgeobuf::GeometryType;
    match geometry_type {
        GeometryType::LineString => GeometryType::MultiLineString,
        GeometryType::Polygon => GeometryType::MultiPolygon,
        t => t,
    }
}

/// The dataset-wide geometry layout FlatGeobuf requires in its
/// header, inferred before any rows are written.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct GeometryLayout {
    geometry_type: flatgeobuf::GeometryType,
    promote_to_multi: bool,
    has_z: bool,
    /// True when a mixed 2D/3D input must be normalized by padding
    /// missing z coordinates to zero.
    pad_z: bool,
    /// Any row with `geometry: null` (EXPORT_NULL_GEOMETRY=empty)
    /// — indexed features can't carry a real bbox, so the whole
    /// file writes without a spatial index (GDAL `SPATIAL_INDEX=NO`).
    null_geometry: bool,
}

#[derive(Default)]
struct DimensionScan {
    planar: bool,
    vertical: bool,
}

fn scan_position_dimensions(position: &geojson::Position, scan: &mut DimensionScan) {
    if position.len() >= 3 {
        scan.vertical = true;
    } else {
        scan.planar = true;
    }
}

fn scan_geometry_dimensions(value: &geojson::GeometryValue, scan: &mut DimensionScan) {
    match value {
        geojson::GeometryValue::Point { coordinates } => {
            scan_position_dimensions(coordinates, scan);
        }
        geojson::GeometryValue::MultiPoint { coordinates }
        | geojson::GeometryValue::LineString { coordinates } => {
            for position in coordinates {
                scan_position_dimensions(position, scan);
            }
        }
        geojson::GeometryValue::MultiLineString { coordinates }
        | geojson::GeometryValue::Polygon { coordinates } => {
            for position in coordinates.iter().flatten() {
                scan_position_dimensions(position, scan);
            }
        }
        geojson::GeometryValue::MultiPolygon { coordinates } => {
            for position in coordinates.iter().flatten().flatten() {
                scan_position_dimensions(position, scan);
            }
        }
        geojson::GeometryValue::GeometryCollection { geometries } => {
            for geometry in geometries {
                scan_geometry_dimensions(&geometry.value, scan);
            }
        }
    }
}

/// Normalize a position for an XYZ dataset: a 2-element position in
/// a mixed 2D/3D set (`pad`) gains z=0.0; a >3-element position
/// (a GeoJSON m coordinate) is truncated — FGB XYZ has no m slot.
fn normalize_position_z(position: &mut geojson::Position, pad: bool) {
    let len = position.len();
    if (pad && len == 2) || len > 3 {
        let mut coordinates = position.as_slice().to_vec();
        if len == 2 {
            coordinates.push(0.0);
        } else {
            coordinates.truncate(3);
        }
        *position = geojson::Position::from(coordinates);
    }
}

fn normalize_geometry_z(value: &mut geojson::GeometryValue, pad: bool) {
    match value {
        geojson::GeometryValue::Point { coordinates } => normalize_position_z(coordinates, pad),
        geojson::GeometryValue::MultiPoint { coordinates }
        | geojson::GeometryValue::LineString { coordinates } => {
            coordinates
                .iter_mut()
                .for_each(|p| normalize_position_z(p, pad));
        }
        geojson::GeometryValue::MultiLineString { coordinates }
        | geojson::GeometryValue::Polygon { coordinates } => {
            coordinates
                .iter_mut()
                .flatten()
                .for_each(|p| normalize_position_z(p, pad));
        }
        geojson::GeometryValue::MultiPolygon { coordinates } => {
            coordinates
                .iter_mut()
                .flatten()
                .flatten()
                .for_each(|p| normalize_position_z(p, pad));
        }
        geojson::GeometryValue::GeometryCollection { geometries } => {
            for geometry in geometries {
                normalize_geometry_z(&mut geometry.value, pad);
            }
        }
    }
}

/// Infer the dataset geometry layout across the buffered items. A
/// homogeneous set keeps a precise header type; an incompatible mix
/// uses spec-supported `Unknown` with per-feature types. Detection is
/// deterministic rather than dependent on which item happens to write
/// first. FlatGeobuf dimensionality is likewise file-wide: all-3D
/// input stays 3D, while a mixed 2D/3D set is normalized by padding
/// missing z coordinates to zero (the same elevation assumption STAC
/// uses for 3D bbox filtering).
fn infer_geometry_layout(items: &[stac::Item]) -> Result<GeometryLayout, ExportError> {
    use flatgeobuf::GeometryType;
    let mut types = std::collections::BTreeSet::new();
    let mut dimensions = DimensionScan::default();
    let mut null_geometry = false;
    for item in items {
        let Some(geometry) = item.geometry.as_ref() else {
            // EXPORT_NULL_GEOMETRY=empty — the row writes as an
            // empty geometry; it just can't be indexed.
            null_geometry = true;
            continue;
        };
        types.insert(promoted_geometry_type(fgb_geometry_type(&geometry.value)));
        scan_geometry_dimensions(&geometry.value, &mut dimensions);
    }
    let geometry_type = if types.len() == 1 && !null_geometry {
        types.into_iter().next().unwrap_or(GeometryType::Unknown)
    } else {
        // Heterogeneous rows — or empty-geometry rows under
        // EXPORT_NULL_GEOMETRY=empty (a GeometryCollection feature
        // can't sit under a precise header type) → `Unknown`,
        // per-feature geometry types.
        GeometryType::Unknown
    };
    // geozero's `promote_to_multi` only promotes LineString/Polygon
    // singles — the flag only matters when the header is one of those
    // promoted multi types (it is inert for e.g. Point).
    let promote_to_multi = matches!(
        geometry_type,
        GeometryType::MultiLineString | GeometryType::MultiPolygon
    );
    Ok(GeometryLayout {
        geometry_type,
        promote_to_multi,
        has_z: dimensions.vertical,
        pad_z: dimensions.vertical && dimensions.planar,
        null_geometry,
    })
}

/// Write the row set as a FlatGeobuf dataset, CRS EPSG:4326 — STAC
/// geometries are always WGS84 lon/lat — with the default
/// Hilbert-packed spatial index, which is what makes HTTP-Range
/// bbox reads against `/exports/` worthwhile. Homogeneous rows keep a
/// precise geometry header; heterogeneous rows use `Unknown` and
/// per-feature geometry types.
fn write_fgb(items: Vec<stac::Item>, out: impl std::io::Write) -> Result<(), ExportError> {
    use flatgeobuf::{FgbCrs, FgbWriter, FgbWriterOptions};
    use geozero::geojson::GeoJson;
    use geozero::{ColumnValue, PropertyProcessor};

    let mut items = items;
    let layout = infer_geometry_layout(&items)?;
    if layout.has_z {
        for item in &mut items {
            if let Some(geometry) = item.geometry.as_mut() {
                normalize_geometry_z(&mut geometry.value, layout.pad_z);
            }
        }
    }
    if layout.null_geometry {
        tracing::warn!(
            "export: null geometries written as empty geometries; spatial index disabled"
        );
    }
    let rows = into_rows(items)?;
    let columns = infer_columns(&rows);
    let mut fgb = FgbWriter::create_with_options(
        "items",
        layout.geometry_type,
        FgbWriterOptions {
            // Empty geometries can't carry a real bbox — writing an
            // index would put a zeroed R-tree node in the file
            // (a bbox query containing (0,0) false-positives it).
            // GDAL's own null-geometry fgb exports write
            // `SPATIAL_INDEX=NO` for the same reason.
            write_index: !layout.null_geometry,
            detect_type: false,
            promote_to_multi: layout.promote_to_multi,
            has_z: layout.has_z,
            crs: FgbCrs {
                code: 4326,
                ..Default::default()
            },
            ..Default::default()
        },
    )
    .map_err(|e| ExportError::Build(format!("flatgeobuf init: {e}")))?;
    for col in &columns {
        fgb.add_column(&col.name, col.col_type, |_fbb, _args| {});
    }
    for row in &rows {
        let geom = GeoJson(&row.geometry_json);
        let mut write_err: Option<String> = None;
        let add_result = fgb.add_feature_geom(geom, |feat| {
            // Serialization scratch for Json-column values — reused
            // per column, dead after each `property` call copies it.
            let mut scratch: String;
            for (idx, col) in columns.iter().enumerate() {
                if write_err.is_some() {
                    return;
                }
                let value: Option<ColumnValue> = match &col.source {
                    ColSource::Id => Some(ColumnValue::String(&row.id)),
                    ColSource::Collection => row.collection.as_deref().map(ColumnValue::String),
                    ColSource::Assets => row.assets_json.as_deref().map(ColumnValue::Json),
                    ColSource::Property(key) => match row.properties.get(key) {
                        None | Some(serde_json::Value::Null) => None,
                        Some(v) => match (col.col_type, v) {
                            (flatgeobuf::ColumnType::Bool, serde_json::Value::Bool(b)) => {
                                Some(ColumnValue::Bool(*b))
                            }
                            (flatgeobuf::ColumnType::Long, serde_json::Value::Number(n)) => {
                                n.as_i64().map(ColumnValue::Long)
                            }
                            (flatgeobuf::ColumnType::Double, serde_json::Value::Number(n)) => {
                                n.as_f64().map(ColumnValue::Double)
                            }
                            (flatgeobuf::ColumnType::String, serde_json::Value::String(s)) => {
                                Some(ColumnValue::String(s))
                            }
                            (flatgeobuf::ColumnType::DateTime, serde_json::Value::String(s)) => {
                                Some(ColumnValue::DateTime(s))
                            }
                            (flatgeobuf::ColumnType::Json, v) => {
                                scratch = v.to_string();
                                Some(ColumnValue::Json(scratch.as_str()))
                            }
                            // Inference guarantees the value matches
                            // the column kind — a mismatch is a schema-
                            // scan bug, so fail the build rather than
                            // corrupt the column.
                            _ => {
                                write_err = Some(format!(
                                    "property '{key}' value {v} does not match inferred column type"
                                ));
                                None
                            }
                        },
                    },
                };
                if let Some(v) = value {
                    // Infallible byte-encoding in practice — the
                    // writer copies the value into the feature's
                    // property blob.
                    let _ = feat.property(idx, &col.name, &v);
                }
            }
        });
        if let Some(e) = write_err {
            return Err(ExportError::Build(format!("flatgeobuf feature: {e}")));
        }
        add_result.map_err(|e| ExportError::Build(format!("flatgeobuf feature: {e}")))?;
    }
    fgb.write(out)
        .map_err(|e| ExportError::Build(format!("flatgeobuf write: {e}")))
}

/// `/exports/` response headers: filenames are content-addressed
/// (`sha256(f|src)`), so a given name can never change bytes — when
/// `EXPORT_FILE_TTL` is unset, `immutable` caching is safe; when a
/// TTL bounds retention the remaining lifetime is advertised as
/// `max-age` instead. `ServeDir` guesses `application/octet-stream`
/// for our extensions; set real media types so clients can dispatch
/// on `Content-Type` (`flatgeobuf` is unregistered with IANA but
/// the conventional spelling). The content hash is a validator no
/// store could fake, so it doubles as the `ETag`.
async fn export_file_headers(
    State(state): State<Arc<ExporterState>>,
    req: axum::extract::Request,
    next: axum::middleware::Next,
) -> Response {
    let name = req
        .uri()
        .path()
        .strip_prefix("/exports/")
        .unwrap_or("")
        .to_string();
    let (stem, ext) = name.rsplit_once('.').unwrap_or((name.as_str(), ""));
    let content_type = match ext {
        "parquet" => Some("application/vnd.apache.parquet"),
        "fgb" => Some("application/flatgeobuf"),
        "ndjson" => Some("application/x-ndjson"),
        _ => None,
    };
    let mut resp = next.run(req).await;
    if resp.status().is_success() {
        let headers = resp.headers_mut();
        let cache_control = match state.file_ttl {
            // `max-age` from remaining TTL — the sweep deletes the
            // file once it reaches zero.
            Some(ttl) => {
                let remaining = std::fs::metadata(state.files_dir.join(&name))
                    .and_then(|m| m.modified())
                    .ok()
                    .and_then(|mtime| mtime.elapsed().ok())
                    .map_or(0, |age| ttl.as_secs().saturating_sub(age.as_secs()));
                format!("public, max-age={remaining}")
            }
            None => "public, immutable".to_string(),
        };
        if let Ok(v) = header::HeaderValue::from_str(&cache_control) {
            headers.insert(header::CACHE_CONTROL, v);
        }
        if let Ok(v) = header::HeaderValue::from_str(&format!("\"{stem}\"")) {
            headers.insert(header::ETAG, v);
        }
        let short: String = stem.chars().take(12).collect();
        if let Ok(v) = header::HeaderValue::from_str(&format!(
            "attachment; filename=\"stac-export-{short}.{ext}\""
        )) {
            headers.insert(header::CONTENT_DISPOSITION, v);
        }
        if let Some(content_type) = content_type {
            headers.insert(
                header::CONTENT_TYPE,
                header::HeaderValue::from_static(content_type),
            );
        }
    }
    resp
}

/// `GET /export/status/{key}.{ext}` — disk-truth job status, the
/// same shapes sfeos-exporter's `ExportJobStatus` carries:
/// `ready` (file exists; `{key}.status` sidecar supplies final
/// counts), `building` (`{key}.building` JSON with live
/// items/estimatedItems → `progressPct`), `failed` (fresh
/// `{key}.failed` replayed as a `failed` state), else `404`
/// `unknown`. `queued` never lands on disk by design — the marker
/// only exists while a build permit is held.
async fn export_status(
    State(state): State<Arc<ExporterState>>,
    Path(file): Path<String>,
) -> Response {
    let bad = || {
        (
            StatusCode::BAD_REQUEST,
            Json(json!({ "detail": "status path must be {key}.{ext}" })),
        )
            .into_response()
    };
    let (key, _ext) = match file.rsplit_once('.') {
        Some((k, e))
            if !k.is_empty()
                && !k.contains('/')
                && !k.contains("..")
                && matches!(e, "parquet" | "fgb" | "ndjson") =>
        {
            (k, e)
        }
        _ => return bad(),
    };
    let file_uri = format!("/exports/{file}");
    let status_uri = format!("/export/status/{file}");

    // File presence is authoritative for `ready`; the sidecar only
    // enriches it with final counts.
    let dst = state.files_dir.join(&file);
    if dst.exists() {
        let mut items: Option<u64> = None;
        let mut finished: Option<u64> = None;
        let sidecar = state.export_dir.join(format!("{key}.status"));
        if let Ok(v) = serde_json::from_slice::<serde_json::Value>(
            &std::fs::read(&sidecar).unwrap_or_default(),
        ) {
            items = v["items"].as_u64();
            finished = v["finishedSecs"].as_u64();
        }
        let size = std::fs::metadata(&dst).ok().map(|m| m.len());
        return (
            StatusCode::OK,
            Json(json!({
                "state": "ready",
                "file": file_uri,
                "statusPath": status_uri,
                "progressPct": 100,
                "items": items,
                "fileSizeBytes": size,
                "finishedSecs": finished,
            })),
        )
            .into_response();
    }
    // A `.status` sidecar with no file is stale — self-clean.
    let _ = std::fs::remove_file(state.export_dir.join(format!("{key}.status")));

    let marker = state.export_dir.join(format!("{key}.building"));
    if marker.exists() {
        let v = serde_json::from_slice::<serde_json::Value>(
            &std::fs::read(&marker).unwrap_or_default(),
        )
        .unwrap_or_else(|_| json!({}));
        let items = v["items"].as_u64().unwrap_or(0);
        let estimated = v["estimatedItems"].as_u64();
        let progress = estimated
            .filter(|e| *e > 0)
            .map(|e| (items.saturating_mul(100) / e).min(100));
        return (
            StatusCode::OK,
            Json(json!({
                "state": "building",
                "file": file_uri,
                "statusPath": status_uri,
                "items": items,
                "estimatedItems": estimated,
                "progressPct": progress,
                "startedSecs": v["startedSecs"].as_u64(),
                "retryAfterSecs": 5,
            })),
        )
            .into_response();
    }

    // Fresh `.failed` marker → `failed` state (same freshness rule
    // as /export's replay; expired markers are dropped).
    let failed = state.export_dir.join(format!("{key}.failed"));
    let fresh = std::fs::metadata(&failed)
        .and_then(|m| m.modified())
        .ok()
        .and_then(|t| t.elapsed().ok())
        .is_some_and(|age| age < state.failed_ttl);
    if std::fs::metadata(&failed).is_ok() {
        if !fresh {
            let _ = std::fs::remove_file(&failed);
        } else if let Ok(v) =
            serde_json::from_slice::<serde_json::Value>(&std::fs::read(&failed).unwrap_or_default())
        {
            return (
                StatusCode::OK,
                Json(json!({
                    "state": "failed",
                    "file": file_uri,
                    "statusPath": status_uri,
                    "error": { "status": v["status"], "detail": v["detail"] },
                })),
            )
                .into_response();
        }
    }

    (
        StatusCode::NOT_FOUND,
        Json(json!({
            "state": "unknown",
            "file": file_uri,
            "statusPath": status_uri,
        })),
    )
        .into_response()
}

async fn healthz() -> StatusCode {
    StatusCode::OK
}

#[tokio::main]
async fn main() {
    // `EXPORTER_LOG_FORMAT=json` for structured logs (matches
    // sfeos-exporter's LOG_FORMAT switch).
    match std::env::var("EXPORTER_LOG_FORMAT")
        .map(|v| v.to_lowercase())
        .as_deref()
    {
        Ok("json") => tracing_subscriber::fmt().json().init(),
        _ => tracing_subscriber::fmt::init(),
    }

    let export_dir =
        PathBuf::from(std::env::var("EXPORT_DIR").unwrap_or_else(|_| "./exports".to_string()));
    let files_dir = export_dir.join("files");
    std::fs::create_dir_all(&files_dir).expect("EXPORT_DIR is not writable");
    // Stale `.building` markers from a killed build would 202 forever.
    if let Ok(entries) = std::fs::read_dir(&export_dir) {
        for entry in entries.flatten() {
            if entry
                .file_name()
                .to_str()
                .is_some_and(|n| n.ends_with(".building") || n.ends_with(".tmp"))
            {
                let _ = std::fs::remove_file(entry.path());
            }
        }
    }

    let max_builds: usize = std::env::var("EXPORT_MAX_BUILDS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(4);
    let request_timeout_secs: u64 = std::env::var("EXPORT_REQUEST_TIMEOUT")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(3600);
    let failed_ttl_secs: u64 = std::env::var("EXPORT_FAILED_TTL")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(300);
    let file_ttl_secs: Option<u64> = std::env::var("EXPORT_FILE_TTL")
        .ok()
        .and_then(|v| v.parse().ok());
    let state = Arc::new(ExporterState {
        api_base_url: std::env::var("API_BASE_URL")
            .unwrap_or_else(|_| "http://localhost:3000".to_string()),
        export_dir,
        files_dir: files_dir.clone(),
        max_items: std::env::var("EXPORT_MAX_ITEMS")
            .ok()
            .and_then(|v| v.parse().ok()),
        null_geometry: match std::env::var("EXPORT_NULL_GEOMETRY")
            .map(|v| v.to_lowercase())
            .as_deref()
        {
            Ok("skip") => NullGeometryMode::Skip,
            Ok("empty") => NullGeometryMode::Empty,
            _ => NullGeometryMode::Error,
        },
        builds: tokio::sync::Semaphore::new(max_builds),
        failed_ttl: std::time::Duration::from_secs(failed_ttl_secs),
        file_ttl: file_ttl_secs.map(std::time::Duration::from_secs),
        // A hung upstream would pin the `.building` marker (and every
        // retry for that key) forever. `connect_timeout` covers the
        // unreachable-API case; the generous request timeout bounds a
        // stalled stream without cutting off legitimately long exports.
        client: reqwest::Client::builder()
            .connect_timeout(std::time::Duration::from_secs(10))
            .timeout(std::time::Duration::from_secs(request_timeout_secs))
            .build()
            .expect("reqwest client"),
    });

    // File retention: sweep exports + `.failed` markers older than
    // the TTL once a minute. Unset = keep forever.
    if let Some(ttl) = state.file_ttl {
        let state = state.clone();
        tokio::spawn(async move {
            let mut tick = tokio::time::interval(std::time::Duration::from_secs(60));
            loop {
                tick.tick().await;
                let export_dir = state.export_dir.clone();
                let files_dir = state.files_dir.clone();
                let _ = tokio::task::spawn_blocking(move || {
                    sweep_expired(&export_dir, &files_dir, ttl);
                })
                .await;
            }
        });
    }

    // ServeDir answers Range requests — remote clients (QGIS,
    // MapLibre) Range-read the materialized file in place. Rooted
    // at `files/` so `.building`/`.failed` markers and `.tmp` work
    // files are never HTTP-reachable. Its own sub-router so the
    // immutable-cache headers apply to files only, never to
    // `/export`'s 303/202 answers.
    let exports = Router::new()
        .nest_service("/exports", ServeDir::new(&files_dir))
        .layer(axum::middleware::from_fn_with_state(
            state.clone(),
            export_file_headers,
        ));

    // Same metric names as sfeos-exporter so one dashboard covers
    // both StacLabs exporters.
    let metrics_handle = metrics_exporter_prometheus::PrometheusBuilder::new()
        .install_recorder()
        .expect("prometheus recorder");

    let app = Router::new()
        .route("/export", get(export))
        .route("/export/status/{file}", get(export_status))
        .route("/healthz", get(healthz))
        .route(
            "/metrics",
            get(move || {
                let handle = metrics_handle.clone();
                async move { handle.render() }
            }),
        )
        .merge(exports)
        // Propagate echoes the request-id SetRequestId wrote into
        // the request extensions — so Set must sit outside it.
        .layer(tower_http::request_id::PropagateRequestIdLayer::x_request_id())
        .layer(tower_http::request_id::SetRequestIdLayer::x_request_id(
            tower_http::request_id::MakeRequestUuid,
        ))
        .layer(tower_http::cors::CorsLayer::permissive())
        .with_state(state);

    let port: u16 = std::env::var("EXPORTER_PORT")
        .ok()
        .map(|v| v.parse().expect("EXPORTER_PORT must be a valid TCP port"))
        .unwrap_or(3001);
    let listener = tokio::net::TcpListener::bind(("0.0.0.0", port))
        .await
        .unwrap();
    println!("stac-os-exporter running on http://localhost:{port}");
    axum::serve(listener, app).await.unwrap();
}

#[cfg(test)]
mod tests {
    use super::*;

    fn temp_dir(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "exporter-test-{name}-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn write_failed_marker(dir: &std::path::Path, key: &str, status: u16, detail: &str) {
        std::fs::write(
            dir.join(format!("{key}.failed")),
            serde_json::to_vec(&json!({ "status": status, "detail": detail })).unwrap(),
        )
        .unwrap();
    }

    #[test]
    fn read_failed_replays_fresh_marker() {
        let dir = temp_dir("read-failed-fresh");
        let path = dir.join("k.failed");
        write_failed_marker(&dir, "k", 422, "export produced no items");
        let resp = read_failed(&path, std::time::Duration::from_secs(300)).unwrap();
        assert_eq!(resp.status(), StatusCode::UNPROCESSABLE_ENTITY);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn read_failed_drops_stale_and_corrupt_markers() {
        let dir = temp_dir("read-failed-stale");
        let path = dir.join("k.failed");
        write_failed_marker(&dir, "k", 422, "x");
        // Zero TTL = instantly stale → no replay, marker removed.
        assert!(read_failed(&path, std::time::Duration::ZERO).is_none());
        assert!(!path.exists());

        std::fs::write(&path, b"not json").unwrap();
        assert!(read_failed(&path, std::time::Duration::from_secs(300)).is_none());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn export_replays_cached_failure_without_upstream() {
        let dir = temp_dir("export-replays-failed");
        let files_dir = dir.join("files");
        std::fs::create_dir_all(&files_dir).unwrap();
        let state = Arc::new(ExporterState {
            // Unreachable — a replay proves no build is attempted.
            api_base_url: "http://127.0.0.1:1".to_string(),
            export_dir: dir.clone(),
            files_dir,
            max_items: None,
            null_geometry: NullGeometryMode::Error,
            builds: tokio::sync::Semaphore::new(1),
            failed_ttl: std::time::Duration::from_secs(300),
            file_ttl: None,
            client: reqwest::Client::new(),
        });
        let src = "/search?f=ndjson&collections=x";
        let key = export_key(&canonical_src(src), "parquet");
        write_failed_marker(&dir, &key, 422, "export produced no items");

        let resp = export(
            State(state),
            Query(ExportQuery {
                src: src.to_string(),
                f: Some("parquet".to_string()),
            }),
        )
        .await
        .unwrap();
        assert_eq!(resp.status(), StatusCode::UNPROCESSABLE_ENTITY);
        let _ = std::fs::remove_dir_all(&dir);
    }

    fn test_state(
        export_dir: &std::path::Path,
        files_dir: &std::path::Path,
        file_ttl: Option<u64>,
    ) -> Arc<ExporterState> {
        Arc::new(ExporterState {
            api_base_url: "http://127.0.0.1:1".to_string(),
            export_dir: export_dir.to_path_buf(),
            files_dir: files_dir.to_path_buf(),
            max_items: None,
            null_geometry: NullGeometryMode::Error,
            builds: tokio::sync::Semaphore::new(1),
            failed_ttl: std::time::Duration::from_secs(300),
            file_ttl: file_ttl.map(std::time::Duration::from_secs),
            client: reqwest::Client::new(),
        })
    }

    fn header_state(dir: &std::path::Path, file_ttl: Option<u64>) -> Arc<ExporterState> {
        test_state(dir, dir, file_ttl)
    }

    async fn body_json(resp: Response) -> serde_json::Value {
        let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        serde_json::from_slice(&bytes).unwrap()
    }

    #[tokio::test]
    async fn exports_files_get_serving_headers() {
        let dir = temp_dir("exports-headers");
        std::fs::write(dir.join("k.parquet"), b"PAR1").unwrap();
        std::fs::write(dir.join("k.fgb"), b"fgb").unwrap();
        std::fs::write(dir.join("k.ndjson"), b"{}\n").unwrap();
        let app = |file_ttl| {
            Router::<()>::new()
                .nest_service("/exports", ServeDir::new(&dir))
                .layer(axum::middleware::from_fn_with_state(
                    header_state(&dir, file_ttl),
                    export_file_headers,
                ))
        };

        for (file, content_type) in [
            ("k.parquet", "application/vnd.apache.parquet"),
            ("k.fgb", "application/flatgeobuf"),
            ("k.ndjson", "application/x-ndjson"),
        ] {
            let resp = tower::ServiceExt::oneshot(
                app(None).clone(),
                axum::http::Request::get(format!("/exports/{file}"))
                    .body(axum::body::Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
            assert_eq!(resp.status(), StatusCode::OK, "{file}");
            assert_eq!(resp.headers()[header::CONTENT_TYPE], content_type, "{file}");
            assert_eq!(
                resp.headers()[header::CACHE_CONTROL],
                "public, immutable",
                "{file}"
            );
            assert_eq!(resp.headers()[header::ETAG], "\"k\"", "{file}");
            assert_eq!(
                resp.headers()[header::CONTENT_DISPOSITION],
                format!("attachment; filename=\"stac-export-{file}\""),
                "{file}"
            );
        }

        // A file TTL advertises the remaining lifetime as max-age.
        let resp = tower::ServiceExt::oneshot(
            app(Some(3600)).clone(),
            axum::http::Request::get("/exports/k.parquet")
                .body(axum::body::Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let cache = resp.headers()[header::CACHE_CONTROL]
            .to_str()
            .unwrap()
            .to_string();
        assert!(
            cache.starts_with("public, max-age=")
                && cache
                    .trim_start_matches("public, max-age=")
                    .parse::<u64>()
                    .is_ok_and(|v| v <= 3600 && v > 3500),
            "{cache}"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn preflight_src_rewrites_format_and_limit() {
        assert_eq!(
            preflight_src("/search?f=ndjson&collections=a&limit=10"),
            "/search?collections=a&f=geojson&limit=1"
        );
        assert_eq!(
            preflight_src("/collections/a/items?f=ndjson"),
            "/collections/a/items?f=geojson&limit=1"
        );
        assert_eq!(preflight_src("/search"), "/search?f=geojson&limit=1");
        // token stays — it changes the dump start, not the match total.
        assert_eq!(
            preflight_src("/search?f=ndjson&token=t1"),
            "/search?token=t1&f=geojson&limit=1"
        );
    }

    #[tokio::test]
    async fn export_status_reports_disk_truth() {
        let dir = temp_dir("export-status");
        let files_dir = dir.join("files");
        std::fs::create_dir_all(&files_dir).unwrap();
        let state = test_state(&dir, &files_dir, None);

        // ready: file exists; `.status` sidecar enriches with counts.
        std::fs::write(files_dir.join("a.parquet"), b"PAR1").unwrap();
        std::fs::write(
            dir.join("a.status"),
            serde_json::to_vec(&json!({
                "state": "ready", "items": 7, "fileSizeBytes": 4, "finishedSecs": 1
            }))
            .unwrap(),
        )
        .unwrap();
        let resp = export_status(State(state.clone()), Path("a.parquet".to_string())).await;
        assert_eq!(resp.status(), StatusCode::OK);
        let body = body_json(resp).await;
        assert_eq!(body["state"], "ready");
        assert_eq!(body["items"], 7);
        assert_eq!(body["fileSizeBytes"], 4);
        assert_eq!(body["progressPct"], 100);

        // building: `.building` JSON supplies progress.
        std::fs::write(
            dir.join("b.building"),
            json!({ "state": "building", "items": 5, "estimatedItems": 10, "startedSecs": 2 })
                .to_string(),
        )
        .unwrap();
        let resp = export_status(State(state.clone()), Path("b.fgb".to_string())).await;
        assert_eq!(resp.status(), StatusCode::OK);
        let body = body_json(resp).await;
        assert_eq!(body["state"], "building");
        assert_eq!(body["progressPct"], 50);
        assert_eq!(body["retryAfterSecs"], 5);

        // failed: fresh `.failed` marker → failed state + error.
        write_failed_marker(&dir, "c", 422, "export produced no items");
        let resp = export_status(State(state.clone()), Path("c.parquet".to_string())).await;
        assert_eq!(resp.status(), StatusCode::OK);
        let body = body_json(resp).await;
        assert_eq!(body["state"], "failed");
        assert_eq!(body["error"]["status"], 422);

        // nothing on disk → 404 unknown.
        let resp = export_status(State(state.clone()), Path("d.parquet".to_string())).await;
        assert_eq!(resp.status(), StatusCode::NOT_FOUND);
        assert_eq!(body_json(resp).await["state"], "unknown");

        // bad shape → 400.
        let resp = export_status(State(state), Path("../x.parquet".to_string())).await;
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn export_status_drops_orphan_sidecar() {
        let dir = temp_dir("export-status-orphan");
        let files_dir = dir.join("files");
        std::fs::create_dir_all(&files_dir).unwrap();
        let state = test_state(&dir, &files_dir, None);
        std::fs::write(dir.join("o.status"), b"{\"state\":\"ready\",\"items\":1}").unwrap();
        let resp = export_status(State(state), Path("o.parquet".to_string())).await;
        assert_eq!(resp.status(), StatusCode::NOT_FOUND);
        assert!(!dir.join("o.status").exists());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn canonical_src_dedupes_equivalent_queries() {
        // Param order and comma-list order don't change the replay.
        assert_eq!(
            canonical_src("/search?collections=a,b&bbox=1,2,3,4"),
            canonical_src("/search?bbox=1,2,3,4&collections=a,b"),
        );
        assert_eq!(
            canonical_src("/search?collections=a,b"),
            canonical_src("/search?collections=b,a"),
        );
        assert_eq!(
            canonical_src("/search?collections=a&collections=b"),
            canonical_src("/search?collections=b&collections=a"),
        );
        // `limit` is ignored by the ndjson stream → dropped.
        assert_eq!(
            canonical_src("/search?collections=a&limit=10"),
            canonical_src("/search?collections=a"),
        );
        // `f` is always ndjson in the replay.
        assert_eq!(
            canonical_src("/search?collections=a"),
            canonical_src("/search?collections=a&f=parquet"),
        );
        // bbox number spellings.
        assert_eq!(
            canonical_src("/search?bbox=1.0,2.50,3e0,4"),
            canonical_src("/search?bbox=1,2.5,3,4"),
        );
        // `+` and `%20` decode to the same space.
        assert_eq!(
            canonical_src("/search?q=a+b"),
            canonical_src("/search?q=a%20b"),
        );
    }

    #[test]
    fn canonical_src_preserves_output_changing_input() {
        // `sortby` order is precedence — never normalized away.
        assert_ne!(
            canonical_src("/search?sortby=-datetime,id"),
            canonical_src("/search?sortby=id,-datetime"),
        );
        // `bbox` part order is positional.
        assert_ne!(
            canonical_src("/search?bbox=1,2,3,4"),
            canonical_src("/search?bbox=4,3,2,1"),
        );
        // `token` moves the dump start position — different output.
        assert_ne!(
            canonical_src("/search?token=abc"),
            canonical_src("/search?token=xyz"),
        );
        // Path matters.
        assert_ne!(
            canonical_src("/search?collections=a"),
            canonical_src("/collections/a/items"),
        );
    }

    #[test]
    fn sweep_expired_removes_old_files_and_failed_markers() {
        let dir = temp_dir("sweep");
        let files_dir = dir.join("files");
        std::fs::create_dir_all(&files_dir).unwrap();
        std::fs::write(files_dir.join("old.parquet"), b"x").unwrap();
        std::fs::write(dir.join("old.failed"), b"{}").unwrap();
        std::fs::write(dir.join("old.status"), b"{}").unwrap();
        std::fs::write(dir.join("live.building"), b"").unwrap();

        // Everything is younger than a 300 s TTL — nothing removed.
        sweep_expired(&dir, &files_dir, std::time::Duration::from_secs(300));
        assert!(files_dir.join("old.parquet").exists());
        assert!(dir.join("old.failed").exists());
        assert!(dir.join("old.status").exists());

        // ~zero TTL — file, .failed, and .status swept; in-flight
        // .building untouched.
        sweep_expired(&dir, &files_dir, std::time::Duration::from_nanos(1));
        assert!(!files_dir.join("old.parquet").exists());
        assert!(!dir.join("old.failed").exists());
        assert!(!dir.join("old.status").exists());
        assert!(dir.join("live.building").exists());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn export_key_is_stable_and_format_aware() {
        let a = export_key("/search?f=ndjson&collections=x", "parquet");
        let b = export_key("/search?f=ndjson&collections=x", "parquet");
        assert_eq!(a, b);
        assert_eq!(a.len(), 64); // sha256 hex
                                 // Different src or format → different key.
        assert_ne!(a, export_key("/search?f=ndjson&collections=y", "parquet"));
        assert_ne!(a, export_key("/search?f=ndjson&collections=x", "fgb"));
    }

    #[test]
    fn push_line_skips_blank_and_enforces_cap() {
        let mut items: Vec<stac::Item> = Vec::new();
        let mut null_geometry = 0;
        push_line(b"   \n", &mut items, Some(1), &mut null_geometry, false).unwrap();
        assert!(items.is_empty());
        push_line(
            br#"{"type":"Feature","id":"a","stac_version":"1.1.0","geometry":{"type":"Point","coordinates":[0,0]},"properties":{"datetime":"2020-01-01T00:00:00Z"},"links":[],"assets":{},"collection":"c","stac_extensions":[]}"#,
            &mut items,
            Some(1),
            &mut null_geometry,
            false,
        )
        .unwrap();
        assert_eq!(items.len(), 1);
        assert!(push_line(b"{}", &mut items, Some(1), &mut null_geometry, false).is_err());
    }

    #[test]
    fn push_line_counts_null_geometry_out() {
        let mut items: Vec<stac::Item> = Vec::new();
        let mut null_geometry = 0;
        push_line(
            br#"{"type":"Feature","id":"a","stac_version":"1.1.0","geometry":null,"properties":{"datetime":"2020-01-01T00:00:00Z"},"links":[],"assets":{},"collection":"c","stac_extensions":[]}"#,
            &mut items,
            None,
            &mut null_geometry,
            false,
        )
        .unwrap();
        assert!(items.is_empty());
        assert_eq!(null_geometry, 1);
    }

    #[test]
    fn fgb_null_geometry_layout_and_empty_feature() {
        use flatgeobuf::{FallibleStreamingIterator, FgbReader, GeometryType};
        use geozero::FeatureProperties;
        let null_item = test_item_with_geometry(
            "n",
            serde_json::Value::Null,
            json!({"datetime": "2024-01-01T00:00:00Z"}),
        );
        let point = test_item("p", json!({"datetime": "2024-01-01T00:00:00Z"}));

        // Mixed: per-feature types (Unknown header — an empty
        // GeometryCollection can't sit under a precise type),
        // index flag off.
        let layout = infer_geometry_layout(&[point.clone(), null_item.clone()]).unwrap();
        assert!(layout.null_geometry);
        assert_eq!(layout.geometry_type, GeometryType::Unknown);

        // All-null: Unknown header type, still writable.
        let layout = infer_geometry_layout(&[null_item]).unwrap();
        assert!(layout.null_geometry);
        assert_eq!(layout.geometry_type, GeometryType::Unknown);

        let mut buf = Vec::new();
        write_fgb(
            vec![
                point,
                test_item_with_geometry(
                    "n",
                    serde_json::Value::Null,
                    json!({"datetime": "2024-01-01T00:00:00Z"}),
                ),
            ],
            &mut buf,
        )
        .unwrap();
        let mut cursor = std::io::Cursor::new(&buf);
        let mut reader = FgbReader::open(&mut cursor).unwrap().select_all().unwrap();
        assert_eq!(reader.header().index_node_size(), 0);
        assert_eq!(reader.header().features_count(), 2);
        let mut ids = Vec::new();
        while let Some(f) = reader.next().unwrap() {
            ids.push(f.property::<String>("id").unwrap());
        }
        assert!(ids.contains(&"n".to_string()));
    }

    #[test]
    fn push_line_keep_nulls_stages_empty_geometry() {
        let mut items: Vec<stac::Item> = Vec::new();
        let mut null_geometry = 0;
        push_line(
            br#"{"type":"Feature","id":"a","stac_version":"1.1.0","geometry":null,"properties":{"datetime":"2020-01-01T00:00:00Z"},"links":[],"assets":{},"collection":"c","stac_extensions":[]}"#,
            &mut items,
            None,
            &mut null_geometry,
            true,
        )
        .unwrap();
        assert_eq!(items.len(), 1);
        assert_eq!(null_geometry, 0);
        assert!(items[0].geometry.is_none());
    }

    fn test_item_with_geometry(
        id: &str,
        geometry: serde_json::Value,
        properties: serde_json::Value,
    ) -> stac::Item {
        serde_json::from_value(json!({
            "type": "Feature",
            "id": id,
            "stac_version": "1.1.0",
            "geometry": geometry,
            "properties": properties,
            "links": [],
            "assets": {"data": {"href": "https://example.com/data.tif"}},
            "collection": "c",
            "stac_extensions": []
        }))
        .unwrap()
    }

    fn test_item(id: &str, properties: serde_json::Value) -> stac::Item {
        test_item_with_geometry(
            id,
            json!({"type": "Point", "coordinates": [1.0, 2.0]}),
            properties,
        )
    }

    fn infer_col(items: Vec<stac::Item>) -> Vec<(String, flatgeobuf::ColumnType)> {
        let rows = into_rows(items).unwrap();
        infer_columns(&rows)
            .iter()
            .map(|c| (c.name.clone(), c.col_type))
            .collect()
    }

    #[test]
    fn fgb_inference_types_and_merges() {
        use flatgeobuf::ColumnType;
        let cols = infer_col(vec![
            test_item(
                "a",
                json!({"datetime": "2024-01-01T00:00:00Z", "count": 5, "ratio": 1.5, "ok": true, "label": "x", "nested": {"k": 1}, "mixed": 3, "null_only": null}),
            ),
            test_item(
                "b",
                json!({"datetime": "2024-01-02T00:00:00Z", "count": 7, "ratio": 2, "ok": false, "label": "y", "mixed": "s"}),
            ),
        ]);
        let get = |name: &str| cols.iter().find(|(n, _)| n == name).map(|(_, t)| *t);
        assert_eq!(get("count"), Some(ColumnType::Long));
        // int + float across rows promote to Double.
        assert_eq!(get("ratio"), Some(ColumnType::Double));
        assert_eq!(get("ok"), Some(ColumnType::Bool));
        assert_eq!(get("label"), Some(ColumnType::String));
        assert_eq!(get("datetime"), Some(ColumnType::DateTime));
        assert_eq!(get("nested"), Some(ColumnType::Json));
        // int + string conflict degrades to Json.
        assert_eq!(get("mixed"), Some(ColumnType::Json));
        // Null-only keys never materialize.
        assert_eq!(get("null_only"), None);
        // Core columns lead the schema; assets trails as Json.
        assert_eq!(cols[0], ("id".to_string(), ColumnType::String));
        assert_eq!(cols[1], ("collection".to_string(), ColumnType::String));
        assert_eq!(cols.last().unwrap().0, "assets");
    }

    #[test]
    fn fgb_inference_core_name_collision() {
        use flatgeobuf::ColumnType;
        let cols = infer_col(vec![test_item(
            "a",
            json!({"datetime": "2024-01-01T00:00:00Z", "id": 42, "collection": "propval"}),
        )]);
        // Property keys shadowing core columns are disambiguated —
        // the bare names belong to the item's own id/collection.
        assert!(cols.iter().any(|(n, _)| n == "id"));
        assert!(cols
            .iter()
            .any(|(n, t)| n == "properties.id" && *t == ColumnType::Long));
        assert!(cols
            .iter()
            .any(|(n, t)| n == "properties.collection" && *t == ColumnType::String));
    }

    #[test]
    fn fgb_roundtrip_features_and_columns() {
        use flatgeobuf::{FallibleStreamingIterator, FgbReader};
        use geozero::FeatureProperties;
        let items = vec![
            test_item(
                "a",
                json!({"datetime": "2024-01-01T00:00:00Z", "count": 5, "label": "x", "nested": {"k": 1}}),
            ),
            test_item(
                "b",
                json!({"datetime": "2024-01-02T00:00:00Z", "count": 7, "ratio": 2.5}),
            ),
        ];
        let mut buf = Vec::new();
        write_fgb(items, &mut buf).unwrap();

        let mut cursor = std::io::Cursor::new(&buf);
        let mut reader = FgbReader::open(&mut cursor).unwrap().select_all().unwrap();
        // Header: EPSG:4326, typed columns present.
        let header = reader.header();
        assert_eq!(header.crs().map(|c| c.code()), Some(4326));
        assert_eq!(header.geometry_type(), flatgeobuf::GeometryType::Point);
        assert!(!header.has_z());
        let names: Vec<String> = header
            .columns()
            .unwrap()
            .iter()
            .map(|c| c.name().to_string())
            .collect();
        for expected in [
            "id",
            "collection",
            "count",
            "label",
            "datetime",
            "nested",
            "assets",
        ] {
            assert!(names.iter().any(|n| n == expected), "missing {expected}");
        }
        assert_eq!(header.features_count(), 2);

        let mut seen = Vec::new();
        while let Some(f) = reader.next().unwrap() {
            seen.push((
                f.property::<String>("id").unwrap(),
                f.property::<i64>("count").unwrap(),
                f.property::<String>("datetime").unwrap(),
            ));
        }
        assert_eq!(seen.len(), 2);
        assert!(seen.contains(&("a".to_string(), 5, "2024-01-01T00:00:00Z".to_string())));
        assert!(seen.contains(&("b".to_string(), 7, "2024-01-02T00:00:00Z".to_string())));
    }

    #[test]
    fn fgb_geometry_layout_homogeneous_and_compatible() {
        use flatgeobuf::GeometryType;
        let point = test_item("p", json!({"datetime": "2024-01-01T00:00:00Z"}));
        assert_eq!(
            infer_geometry_layout(&[point]).unwrap(),
            GeometryLayout {
                geometry_type: GeometryType::Point,
                // A Point header never exercises geozero's promotion
                // (it only applies to LineString/Polygon singles).
                promote_to_multi: false,
                has_z: false,
                pad_z: false,
                null_geometry: false,
            }
        );

        let polygon = test_item_with_geometry(
            "poly",
            json!({"type": "Polygon", "coordinates": [[[0.0, 0.0], [1.0, 0.0], [1.0, 1.0], [0.0, 0.0]]]}),
            json!({"datetime": "2024-01-01T00:00:00Z"}),
        );
        let multipolygon = test_item_with_geometry(
            "multi",
            json!({"type": "MultiPolygon", "coordinates": [[[[2.0, 2.0], [3.0, 2.0], [3.0, 3.0], [2.0, 2.0]]]]}),
            json!({"datetime": "2024-01-01T00:00:00Z"}),
        );
        assert_eq!(
            infer_geometry_layout(&[polygon, multipolygon]).unwrap(),
            GeometryLayout {
                geometry_type: GeometryType::MultiPolygon,
                promote_to_multi: true,
                has_z: false,
                pad_z: false,
                null_geometry: false,
            }
        );
    }

    #[test]
    fn fgb_roundtrip_mixed_geometry_types() {
        use flatgeobuf::{FallibleStreamingIterator, FgbReader, GeometryType};
        let items = vec![
            test_item("point", json!({"datetime": "2024-01-01T00:00:00Z"})),
            test_item_with_geometry(
                "poly",
                json!({"type": "Polygon", "coordinates": [[[0.0, 0.0], [1.0, 0.0], [1.0, 1.0], [0.0, 0.0]]]}),
                json!({"datetime": "2024-01-02T00:00:00Z"}),
            ),
        ];
        assert_eq!(
            infer_geometry_layout(&items).unwrap(),
            GeometryLayout {
                geometry_type: GeometryType::Unknown,
                promote_to_multi: false,
                has_z: false,
                pad_z: false,
                null_geometry: false,
            }
        );

        let mut buf = Vec::new();
        write_fgb(items, &mut buf).unwrap();
        let mut cursor = std::io::Cursor::new(&buf);
        let mut reader = FgbReader::open(&mut cursor).unwrap().select_all().unwrap();
        assert_eq!(reader.header().geometry_type(), GeometryType::Unknown);
        assert_eq!(reader.header().features_count(), 2);

        let mut types = Vec::new();
        while let Some(feature) = reader.next().unwrap() {
            types.push(feature.geometry().unwrap().type_());
        }
        assert!(types.contains(&GeometryType::Point), "{types:?}");
        assert!(types.contains(&GeometryType::Polygon), "{types:?}");
    }

    #[test]
    fn fgb_roundtrip_homogeneous_3d_preserves_z() {
        use flatgeobuf::{FallibleStreamingIterator, FgbReader, GeometryType};
        let items = vec![test_item_with_geometry(
            "vertical",
            json!({"type": "Point", "coordinates": [1.0, 2.0, 7.5]}),
            json!({"datetime": "2024-01-01T00:00:00Z"}),
        )];
        assert_eq!(
            infer_geometry_layout(&items).unwrap(),
            GeometryLayout {
                geometry_type: GeometryType::Point,
                promote_to_multi: false,
                has_z: true,
                pad_z: false,
                null_geometry: false,
            }
        );

        let mut buf = Vec::new();
        write_fgb(items, &mut buf).unwrap();
        let mut cursor = std::io::Cursor::new(&buf);
        let mut reader = FgbReader::open(&mut cursor).unwrap().select_all().unwrap();
        assert!(reader.header().has_z());
        let feature = reader.next().unwrap().expect("one feature");
        let z = feature.geometry().unwrap().z().expect("z coordinates");
        assert_eq!(z.len(), 1);
        assert_eq!(z.get(0), 7.5);
    }

    #[test]
    fn fgb_positions_over_3d_drop_m_coordinate() {
        use flatgeobuf::{FallibleStreamingIterator, FgbReader};
        let items = vec![test_item_with_geometry(
            "m",
            // A GeoJSON [x, y, z, m] position — FGB XYZ has no m slot.
            json!({"type": "Point", "coordinates": [1.0, 2.0, 7.5, 42.0]}),
            json!({"datetime": "2024-01-01T00:00:00Z"}),
        )];
        let layout = infer_geometry_layout(&items).unwrap();
        assert!(layout.has_z && !layout.pad_z);

        let mut buf = Vec::new();
        write_fgb(items, &mut buf).unwrap();
        let mut cursor = std::io::Cursor::new(&buf);
        let mut reader = FgbReader::open(&mut cursor).unwrap().select_all().unwrap();
        assert!(reader.header().has_z());
        let feature = reader.next().unwrap().expect("one feature");
        let z = feature.geometry().unwrap().z().expect("z coordinates");
        assert_eq!(z.len(), 1);
        assert_eq!(z.get(0), 7.5);
    }

    #[test]
    fn fgb_datetime_columns_are_typed() {
        use flatgeobuf::ColumnType;
        // All three common-metadata datetime keys land as DateTime —
        // `stac::Item` deserialization already rejected any malformed
        // timestamp, so the values are guaranteed RFC 3339.
        let cols = infer_col(vec![test_item(
            "a",
            json!({"datetime": "2024-01-01T00:00:00Z", "start_datetime": "2024-01-01T00:00:00Z", "end_datetime": "2024-01-02T00:00:00Z"}),
        )]);
        let get = |name: &str| cols.iter().find(|(n, _)| n == name).map(|(_, t)| *t);
        assert_eq!(get("datetime"), Some(ColumnType::DateTime));
        assert_eq!(get("start_datetime"), Some(ColumnType::DateTime));
        assert_eq!(get("end_datetime"), Some(ColumnType::DateTime));
    }

    #[test]
    fn fgb_roundtrip_mixed_dimensions_pads_missing_z() {
        use flatgeobuf::{FallibleStreamingIterator, FgbReader, GeometryType};
        use geozero::FeatureProperties;
        let items = vec![
            test_item_with_geometry(
                "flat",
                json!({"type": "Polygon", "coordinates": [[[0.0, 0.0], [1.0, 0.0], [1.0, 1.0], [0.0, 0.0]]]}),
                json!({"datetime": "2024-01-01T00:00:00Z"}),
            ),
            test_item_with_geometry(
                "vertical",
                json!({"type": "Point", "coordinates": [1.0, 2.0, 7.5]}),
                json!({"datetime": "2024-01-01T00:00:00Z"}),
            ),
        ];
        assert_eq!(
            infer_geometry_layout(&items).unwrap(),
            GeometryLayout {
                geometry_type: GeometryType::Unknown,
                promote_to_multi: false,
                has_z: true,
                pad_z: true,
                null_geometry: false,
            }
        );

        let mut buf = Vec::new();
        write_fgb(items, &mut buf).unwrap();
        let mut cursor = std::io::Cursor::new(&buf);
        let mut reader = FgbReader::open(&mut cursor).unwrap().select_all().unwrap();
        assert!(reader.header().has_z());
        assert_eq!(reader.header().geometry_type(), GeometryType::Unknown);

        let mut seen = std::collections::HashMap::new();
        while let Some(feature) = reader.next().unwrap() {
            let id = feature.property::<String>("id").unwrap();
            let z = feature.geometry().unwrap().z().expect("z coordinates");
            seen.insert(id, (0..z.len()).map(|i| z.get(i)).collect::<Vec<_>>());
        }
        assert_eq!(seen.get("flat"), Some(&vec![0.0, 0.0, 0.0, 0.0]));
        assert_eq!(seen.get("vertical"), Some(&vec![7.5]));
    }

    #[test]
    fn export_format_names_aliases_extensions() {
        assert_eq!(ExportFormat::from_name(None), Some(ExportFormat::Parquet));
        assert_eq!(
            ExportFormat::from_name(Some("geoparquet")),
            Some(ExportFormat::Parquet)
        );
        assert_eq!(
            ExportFormat::from_name(Some("flatgeobuf")),
            Some(ExportFormat::FlatGeobuf)
        );
        assert_eq!(
            ExportFormat::from_name(Some("fgb")),
            Some(ExportFormat::FlatGeobuf)
        );
        assert_eq!(
            ExportFormat::from_name(Some("ndjson")),
            Some(ExportFormat::NdJson)
        );
        assert_eq!(
            ExportFormat::from_name(Some("jsonl")),
            Some(ExportFormat::NdJson)
        );
        assert_eq!(ExportFormat::from_name(Some("xml")), None);
        assert_eq!(ExportFormat::Parquet.extension(), "parquet");
        assert_eq!(ExportFormat::FlatGeobuf.extension(), "fgb");
    }
}

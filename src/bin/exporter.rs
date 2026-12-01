// src/bin/exporter.rs — `stac-os-exporter`: materialized export
// sidecar for `?f=` formats the API can't stream (parquet today,
// flatgeobuf later).
//
// The API answers `?f=parquet` with a `303` here. `/export` replays
// `src` (an API path+query whose `f` was rewritten to `ndjson`)
// against `API_BASE_URL`, parses each newline-delimited STAC Item,
// and writes stac-geoparquet to `EXPORT_DIR/{sha256(f|src)}.parquet`.
// Finished files are served under `/exports/` with HTTP `Range`
// support. `src` is a path+query only — never a full URL — so this
// can't be turned into an open proxy.
//
// Concurrent `/export` calls for the same `src` dedupe on a
// `{key}.building` marker: the loser gets `202` + a `Location` back
// here to poll (which 303s once the file exists). Builds run
// synchronously — a huge export can outlive a client, but the file
// still lands in `EXPORT_DIR` so the retry is a cache hit.

use axum::{
    extract::{Query, State},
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
    /// `EXPORT_NULL_GEOMETRY=skip` — drop items with `geometry: null`
    /// (legal STAC, but `stac::geoparquet` can't encode them yet —
    /// it hard-parses the member as a `geojson::Geometry`). Default
    /// `error`: a null-geometry item fails the build loudly rather
    /// than silently shrinking the export.
    null_geometry_skip: bool,
    /// `EXPORT_MAX_BUILDS` (default 4) — concurrent build cap;
    /// callers over the limit get the same 202+`Location` poll as an
    /// in-flight export.
    builds: tokio::sync::Semaphore,
    client: reqwest::Client,
}

#[derive(Deserialize)]
struct ExportQuery {
    /// API path+query to replay — e.g. `/search?f=ndjson&collections=x`.
    src: String,
    /// Materialized output format. Only `parquet` is implemented.
    f: Option<String>,
}

/// Cache key for one (format, src) export job — the output filename.
fn export_key(src: &str, f: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(f.as_bytes());
    hasher.update(b"|");
    hasher.update(src.as_bytes());
    format!("{:x}", hasher.finalize())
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

impl IntoResponse for ExportError {
    fn into_response(self) -> Response {
        let (status, detail) = match self {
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
                    "{count} item(s) have geometry:null, which stac-geoparquet can't encode — set EXPORT_NULL_GEOMETRY=skip to drop them"
                ),
            ),
            ExportError::BadRequest(m) => (StatusCode::BAD_REQUEST, m),
            ExportError::Build(m) => (StatusCode::INTERNAL_SERVER_ERROR, m),
        };
        (status, Json(json!({ "detail": detail }))).into_response()
    }
}

async fn export(
    State(state): State<Arc<ExporterState>>,
    Query(query): Query<ExportQuery>,
) -> Result<Response, ExportError> {
    let f = query.f.as_deref().unwrap_or("parquet");
    if f != "parquet" {
        return Err(ExportError::BadRequest(format!(
            "format '{f}' is not supported by this exporter"
        )));
    }
    let src = query.src.trim();
    // Path+query only — `//host/...` or a full URL would turn this
    // into an SSRF relay.
    if !src.starts_with('/') || src.starts_with("//") {
        return Err(ExportError::BadRequest(
            "src must be an API path (e.g. /search?f=ndjson)".to_string(),
        ));
    }

    let key = export_key(src, f);
    let dst = state.files_dir.join(format!("{key}.parquet"));
    let marker = state.export_dir.join(format!("{key}.building"));
    let file_uri = format!("/exports/{key}.parquet");

    if dst.exists() {
        return Ok(Redirect::to(&file_uri).into_response());
    }
    let poll = format!(
        "/export?{}",
        url::form_urlencoded::Serializer::new(String::new())
            .extend_pairs([("src", src), ("f", f)])
            .finish()
    );
    let queued = |status: &str| {
        (
            StatusCode::ACCEPTED,
            [
                (header::LOCATION, poll.as_str()),
                (header::RETRY_AFTER, "5"),
            ],
            Json(json!({ "status": status, "file": file_uri })),
        )
            .into_response()
    };
    // Atomic claim: only one task builds a given key.
    match std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&marker)
    {
        Ok(_) => {}
        Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
            return Ok(queued("building"));
        }
        Err(e) => return Err(ExportError::Build(format!("export marker: {e}"))),
    }
    let _permit = match state.builds.try_acquire() {
        Ok(permit) => permit,
        Err(_) => {
            let _ = std::fs::remove_file(&marker);
            return Ok(queued("queued"));
        }
    };

    let result = build_export(&state, src, &key).await;
    let _ = std::fs::remove_file(&marker);
    if result.is_err() {
        let _ = std::fs::remove_file(state.export_dir.join(format!("{key}.parquet.tmp")));
    }
    let items = result?;
    tracing::info!(key, items, "export built");
    Ok(Redirect::to(&file_uri).into_response())
}

/// Replay `src` against the API, parse the ndjson stream into
/// `stac::Item`s, and write `{key}.parquet` (via a `.tmp` + rename so
/// readers never see a partial file).
async fn build_export(state: &ExporterState, src: &str, key: &str) -> Result<u64, ExportError> {
    let url = format!("{}{}", state.api_base_url.trim_end_matches('/'), src);
    let resp = state
        .client
        .get(&url)
        // `identity` only — a compressed `?f=ndjson` reply needs
        // decoder features reqwest isn't built with, and a same-
        // network hop doesn't want the compress/decompress round
        // trip anyway.
        .header(header::ACCEPT_ENCODING, "identity")
        .send()
        .await
        .map_err(|e| ExportError::Upstream(e.to_string()))?;
    let status = resp.status();
    if !status.is_success() {
        let body = resp.text().await.unwrap_or_default();
        return Err(ExportError::Upstream(format!("{status} from src: {body}")));
    }

    // Stream the ndjson body line by line — memory is O(items), which
    // stac-geoparquet needs anyway for whole-file schema inference.
    let mut buf: Vec<u8> = Vec::new();
    let mut items: Vec<stac::Item> = Vec::new();
    let mut null_geometry = 0usize;
    let mut stream = resp.bytes_stream();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.map_err(|e| ExportError::Upstream(e.to_string()))?;
        buf.extend_from_slice(&chunk);
        while let Some(pos) = buf.iter().position(|&b| b == b'\n') {
            let line: Vec<u8> = buf.drain(..=pos).collect();
            push_line(&line, &mut items, state.max_items, &mut null_geometry)?;
        }
    }
    if !buf.is_empty() {
        push_line(&buf, &mut items, state.max_items, &mut null_geometry)?;
    }
    if null_geometry > 0 {
        if !state.null_geometry_skip {
            return Err(ExportError::NullGeometry {
                count: null_geometry,
            });
        }
        tracing::warn!(null_geometry, "export: dropped null-geometry items");
    }
    if items.is_empty() {
        return Err(ExportError::Empty);
    }

    let tmp = state.export_dir.join(format!("{key}.parquet.tmp"));
    let dst = state.files_dir.join(format!("{key}.parquet"));
    let n = items.len() as u64;
    // Arrow/parquet encoding is CPU-bound — keep it off the async
    // executor.
    tokio::task::spawn_blocking(move || {
        let mut file = std::fs::File::create(&tmp)
            .map_err(|e| ExportError::Build(format!("create tmp: {e}")))?;
        stac::geoparquet::into_writer(&mut file, items)
            .map_err(|e| ExportError::Build(format!("geoparquet write: {e}")))?;
        file.sync_all()
            .map_err(|e| ExportError::Build(format!("sync tmp: {e}")))?;
        std::fs::rename(&tmp, &dst).map_err(|e| ExportError::Build(format!("rename: {e}")))
    })
    .await
    .map_err(|e| ExportError::Build(format!("build task: {e}")))??;
    Ok(n)
}

fn push_line(
    line: &[u8],
    items: &mut Vec<stac::Item>,
    max_items: Option<u64>,
    null_geometry: &mut usize,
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
    // (error vs. warn+skip) once the stream is done.
    if item.geometry.is_none() {
        *null_geometry += 1;
        return Ok(());
    }
    items.push(item);
    Ok(())
}

async fn healthz() -> StatusCode {
    StatusCode::OK
}

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt::init();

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
                .is_some_and(|n| n.ends_with(".building") || n.ends_with(".parquet.tmp"))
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
    let state = Arc::new(ExporterState {
        api_base_url: std::env::var("API_BASE_URL")
            .unwrap_or_else(|_| "http://localhost:3000".to_string()),
        export_dir,
        files_dir: files_dir.clone(),
        max_items: std::env::var("EXPORT_MAX_ITEMS")
            .ok()
            .and_then(|v| v.parse().ok()),
        null_geometry_skip: std::env::var("EXPORT_NULL_GEOMETRY")
            .map(|v| v.to_lowercase() == "skip")
            .unwrap_or(false),
        builds: tokio::sync::Semaphore::new(max_builds),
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

    let app = Router::new()
        .route("/export", get(export))
        .route("/healthz", get(healthz))
        // ServeDir answers Range requests — remote clients (QGIS,
        // MapLibre) Range-read the materialized file in place. Rooted
        // at `files/` so `.building` markers and `.tmp` work files are
        // never HTTP-reachable.
        .nest_service("/exports", ServeDir::new(files_dir))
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
        push_line(b"   \n", &mut items, Some(1), &mut null_geometry).unwrap();
        assert!(items.is_empty());
        push_line(
            br#"{"type":"Feature","id":"a","stac_version":"1.1.0","geometry":{"type":"Point","coordinates":[0,0]},"properties":{"datetime":"2020-01-01T00:00:00Z"},"links":[],"assets":{},"collection":"c","stac_extensions":[]}"#,
            &mut items,
            Some(1),
            &mut null_geometry,
        )
        .unwrap();
        assert_eq!(items.len(), 1);
        assert!(push_line(b"{}", &mut items, Some(1), &mut null_geometry).is_err());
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
        )
        .unwrap();
        assert!(items.is_empty());
        assert_eq!(null_geometry, 1);
    }
}

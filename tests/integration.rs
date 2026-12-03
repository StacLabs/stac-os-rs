// tests/integration.rs — end-to-end tests against a real OpenSearch.
// Requires OpenSearch reachable at $OPENSEARCH_URL (default
// http://localhost:9200) — e.g. `docker compose up -d opensearch`.
// Tests silently pass (skip) when the cluster is unreachable so plain
// `cargo test` still works without Docker.

mod common;

use axum::http::StatusCode;
use common::*;
use serde_json::{json, Value};
use stac_os_rs::build_app;

/// Local variant — the shared `item()` sets `collection`; these tests
/// rely on the handler auto-filling it from the path.
fn item(id: &str) -> Value {
    json!({
        "type": "Feature",
        "id": id,
        "geometry": {"type": "Point", "coordinates": [0.0, 0.0]},
        "properties": {"datetime": "2024-01-01T00:00:00Z"}
    })
}

#[tokio::test]
async fn test_catalog_lifecycle() {
    let Some(state) = test_state(true).await else {
        eprintln!("skipping: OpenSearch unreachable");
        return;
    };
    let app = build_app(state);
    let cat = uniq("it-cat");

    let (s, _) = call(&app, "POST", "/catalogs", Some(catalog(&cat))).await;
    assert_eq!(s, StatusCode::CREATED);

    let (s, _) = call(&app, "GET", &format!("/catalogs/{cat}"), None).await;
    assert_eq!(s, StatusCode::OK);

    let (s, _) = call(&app, "DELETE", &format!("/catalogs/{cat}"), None).await;
    assert_eq!(s, StatusCode::NO_CONTENT);

    // Disband must remove the document too — not just the hierarchy node
    let (s, _) = call(&app, "GET", &format!("/catalogs/{cat}"), None).await;
    assert_eq!(s, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn test_poly_hierarchy_link_and_unlink() {
    let Some(state) = test_state(true).await else {
        eprintln!("skipping: OpenSearch unreachable");
        return;
    };
    let app = build_app(state);
    let cat_a = uniq("it-a");
    let cat_b = uniq("it-b");
    let col = uniq("it-col");

    for cat in [&cat_a, &cat_b] {
        let (s, _) = call(&app, "POST", "/catalogs", Some(catalog(cat))).await;
        assert_eq!(s, StatusCode::CREATED);
    }

    // Mode A: create collection under A
    let (s, _) = call(
        &app,
        "POST",
        &format!("/catalogs/{cat_a}/collections"),
        Some(collection(&col)),
    )
    .await;
    assert_eq!(s, StatusCode::CREATED);

    // Mode B: link the same collection under B — shared collection, two parents
    let (s, _) = call(
        &app,
        "POST",
        &format!("/catalogs/{cat_b}/collections"),
        Some(json!({"id": col})),
    )
    .await;
    assert_eq!(s, StatusCode::OK);

    // Reachable from both scopes
    for cat in [&cat_a, &cat_b] {
        let (s, _) = call(
            &app,
            "GET",
            &format!("/catalogs/{cat}/collections/{col}"),
            None,
        )
        .await;
        assert_eq!(s, StatusCode::OK);
    }

    // Unlink from B — must stay reachable via A
    let (s, _) = call(
        &app,
        "DELETE",
        &format!("/catalogs/{cat_b}/collections/{col}"),
        None,
    )
    .await;
    assert_eq!(s, StatusCode::NO_CONTENT);

    let (s, _) = call(
        &app,
        "GET",
        &format!("/catalogs/{cat_b}/collections/{col}"),
        None,
    )
    .await;
    assert_eq!(s, StatusCode::NOT_FOUND);
    let (s, _) = call(
        &app,
        "GET",
        &format!("/catalogs/{cat_a}/collections/{col}"),
        None,
    )
    .await;
    assert_eq!(s, StatusCode::OK);
}

#[tokio::test]
async fn test_disband_orphan_adoption() {
    let Some(state) = test_state(true).await else {
        eprintln!("skipping: OpenSearch unreachable");
        return;
    };
    let app = build_app(state);
    let cat = uniq("it-orphan");
    let col = uniq("it-orphan-col");

    call(&app, "POST", "/catalogs", Some(catalog(&cat))).await;
    call(
        &app,
        "POST",
        &format!("/catalogs/{cat}/collections"),
        Some(collection(&col)),
    )
    .await;
    call(&app, "DELETE", &format!("/catalogs/{cat}"), None).await;

    // Orphaned collection adopted by root (large limit — shared dev
    // index accumulates children from other tests)
    let (s, body) = call(
        &app,
        "GET",
        "/catalogs/root/children?type=Collection&limit=10000",
        None,
    )
    .await;
    assert_eq!(s, StatusCode::OK);
    let children: Vec<&str> = body["children"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|c| c["id"].as_str())
        .collect();
    assert!(children.contains(&col.as_str()));
}

#[tokio::test]
async fn test_scoped_search_intersection() {
    let Some(state) = test_state(true).await else {
        eprintln!("skipping: OpenSearch unreachable");
        return;
    };
    let app = build_app(state);
    let cat = uniq("it-scope");
    let col = uniq("it-scope-col");
    let it = uniq("it-scope-item");

    call(&app, "POST", "/catalogs", Some(catalog(&cat))).await;
    call(
        &app,
        "POST",
        &format!("/catalogs/{cat}/collections"),
        Some(collection(&col)),
    )
    .await;
    let (s, _) = call(
        &app,
        "POST",
        &format!("/catalogs/{cat}/collections/{col}/items"),
        Some(item(&it)),
    )
    .await;
    assert_eq!(s, StatusCode::CREATED);

    // In-scope search finds the item
    let (s, body) = call(
        &app,
        "POST",
        &format!("/catalogs/{cat}/search"),
        Some(json!({})),
    )
    .await;
    assert_eq!(s, StatusCode::OK);
    assert_eq!(body["numberMatched"], 1);
    assert_eq!(body["features"][0]["id"], it);

    // Requesting only foreign collection ids is a 403 — upstream
    // semantics: explicitly-named collections outside the catalog's
    // scope are rejected, not intersected to empty.
    let (s, _) = call(
        &app,
        "POST",
        &format!("/catalogs/{cat}/search"),
        Some(json!({"collections": ["not-in-scope"]})),
    )
    .await;
    assert_eq!(s, StatusCode::FORBIDDEN);

    // Registry-wide search also finds it (everything is under root).
    // Use an ids filter — the shared dev index outgrows the default page.
    let (s, body) = call(&app, "POST", "/catalogs/search", Some(json!({"ids": [it]}))).await;
    assert_eq!(s, StatusCode::OK);
    assert_eq!(body["numberMatched"], 1);
    assert_eq!(body["features"][0]["id"], it);
}

#[tokio::test]
async fn test_search_ndjson() {
    let Some(state) = test_state(true).await else {
        eprintln!("skipping: OpenSearch unreachable");
        return;
    };
    let app = build_app(state);
    let cat = uniq("it-ndjson");
    let col = uniq("it-ndjson-col");
    let it = uniq("it-ndjson-item");

    call(&app, "POST", "/catalogs", Some(catalog(&cat))).await;
    call(
        &app,
        "POST",
        &format!("/catalogs/{cat}/collections"),
        Some(collection(&col)),
    )
    .await;
    let (s, _) = call(
        &app,
        "POST",
        &format!("/catalogs/{cat}/collections/{col}/items"),
        Some(item(&it)),
    )
    .await;
    assert_eq!(s, StatusCode::CREATED);

    // `?f=ndjson` streams every hit as one JSON object per line —
    // `application/x-ndjson`, no FeatureCollection envelope.
    for uri in [
        format!("/catalogs/{cat}/search?f=ndjson"),
        format!("/catalogs/{cat}/search?f=geojsonseq"),
        format!("/catalogs/{cat}/collections/{col}/items?f=ndjson"),
        format!("/collections/{col}/items?f=ndjson"),
    ] {
        let (s, headers, bytes) = call_raw(&app, "GET", &uri, None).await;
        assert_eq!(s, StatusCode::OK, "{uri}");
        assert_eq!(
            headers.get("content-type").unwrap(),
            "application/x-ndjson",
            "{uri}"
        );
        let lines: Vec<Value> = bytes
            .split(|b| *b == b'\n')
            .filter(|l| !l.is_empty())
            .map(|l| serde_json::from_slice(l).unwrap())
            .collect();
        assert_eq!(lines.len(), 1, "{uri}");
        assert_eq!(lines[0]["type"], "Feature");
        assert_eq!(lines[0]["id"], it);
        // Generated links are merged into each line's item.
        assert!(
            lines[0]["links"]
                .as_array()
                .unwrap()
                .iter()
                .any(|l| l["rel"] == "self"),
            "{uri}"
        );
    }

    // POST body `f` — body wins over the query param.
    let (s, headers, bytes) = call_raw(
        &app,
        "POST",
        &format!("/catalogs/{cat}/search?f=xml"),
        Some(json!({"f": "ndjson"})),
    )
    .await;
    assert_eq!(s, StatusCode::OK);
    assert_eq!(headers.get("content-type").unwrap(), "application/x-ndjson");
    assert!(!bytes.is_empty());

    // Unknown format is a 400; a non-string body `f` is too.
    let (s, _) = call(&app, "GET", "/search?f=xml", None).await;
    assert_eq!(s, StatusCode::BAD_REQUEST);
    let (s, _) = call(&app, "POST", "/search", Some(json!({"f": 5}))).await;
    assert_eq!(s, StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn test_search_ndjson_export_cap() {
    let Some((app, _state)) = test_app_flags(TestFlags {
        max_export_items: Some(1),
        ..Default::default()
    })
    .await
    else {
        eprintln!("skipping: OpenSearch unreachable");
        return;
    };
    let cat = uniq("it-ndcap");
    let col = uniq("it-ndcap-col");
    call(&app, "POST", "/catalogs", Some(catalog(&cat))).await;
    call(
        &app,
        "POST",
        &format!("/catalogs/{cat}/collections"),
        Some(collection(&col)),
    )
    .await;
    for i in ["a", "b"] {
        let (s, _) = call(
            &app,
            "POST",
            &format!("/catalogs/{cat}/collections/{col}/items"),
            Some(item(&uniq(&format!("it-ndcap-{i}")))),
        )
        .await;
        assert_eq!(s, StatusCode::CREATED);
    }

    // 2 matches > cap of 1 → 413 up front (matched is known from the
    // eager first page — no truncated stream).
    let (s, body) = call(
        &app,
        "GET",
        &format!("/catalogs/{cat}/search?f=ndjson"),
        None,
    )
    .await;
    assert_eq!(s, StatusCode::PAYLOAD_TOO_LARGE);
    assert!(body["detail"].as_str().unwrap().contains("2 items > 1"));

    // The items listing enforces the same cap — 2 items > 1.
    let (s, body) = call(
        &app,
        "GET",
        &format!("/catalogs/{cat}/collections/{col}/items?f=ndjson"),
        None,
    )
    .await;
    assert_eq!(s, StatusCode::PAYLOAD_TOO_LARGE);
    assert!(body["detail"].as_str().unwrap().contains("2 items > 1"));

    // ...but the FeatureCollection path is unaffected by the cap.
    let (s, body) = call(&app, "GET", &format!("/catalogs/{cat}/search"), None).await;
    assert_eq!(s, StatusCode::OK);
    assert_eq!(body["numberMatched"].as_u64().unwrap(), 2);

    // Cap ≥ matched streams normally.
    let Some((app2, _)) = test_app_flags(TestFlags {
        max_export_items: Some(2),
        ..Default::default()
    })
    .await
    else {
        return;
    };
    call(&app2, "POST", "/catalogs", Some(catalog(&cat))).await;
    call(
        &app2,
        "POST",
        &format!("/catalogs/{cat}/collections"),
        Some(collection(&col)),
    )
    .await;
    for i in ["a", "b"] {
        call(
            &app2,
            "POST",
            &format!("/catalogs/{cat}/collections/{col}/items"),
            Some(item(&uniq(&format!("it-ndcap-{i}")))),
        )
        .await;
    }
    let (s, headers, bytes) = call_raw(
        &app2,
        "GET",
        &format!("/catalogs/{cat}/search?f=ndjson"),
        None,
    )
    .await;
    assert_eq!(s, StatusCode::OK);
    assert_eq!(headers.get("content-type").unwrap(), "application/x-ndjson");
    let text = String::from_utf8(bytes.to_vec()).unwrap();
    assert_eq!(text.lines().count(), 2);
}

#[tokio::test]
async fn test_search_ndjson_format_disabled() {
    // `STAC_ENABLED_FORMATS=geojson`: `?f=ndjson` is a known-but-
    // disabled 400 on every surface; FeatureCollection unaffected.
    let Some((app, _)) = test_app_flags(TestFlags {
        enabled_formats: Some(
            [stac_os_rs::handlers::ItemFormat::GeoJson]
                .into_iter()
                .collect(),
        ),
        ..Default::default()
    })
    .await
    else {
        eprintln!("skipping: OpenSearch unreachable");
        return;
    };
    let cat = uniq("it-nddis");
    let col = uniq("it-nddis-col");
    call(&app, "POST", "/catalogs", Some(catalog(&cat))).await;
    call(
        &app,
        "POST",
        &format!("/catalogs/{cat}/collections"),
        Some(collection(&col)),
    )
    .await;
    call(
        &app,
        "POST",
        &format!("/catalogs/{cat}/collections/{col}/items"),
        Some(item(&uniq("it-nddis-item"))),
    )
    .await;

    for path in [
        format!("/catalogs/{cat}/search?f=ndjson"),
        format!("/catalogs/{cat}/collections/{col}/items?f=ndjson"),
        format!("/catalogs/{cat}/collections/{col}/items?f=geojsonseq"),
    ] {
        let (s, body) = call(&app, "GET", &path, None).await;
        assert_eq!(s, StatusCode::BAD_REQUEST, "{path}");
        assert!(body["detail"].as_str().unwrap().contains("not enabled"));
    }
    let (s, body) = call(
        &app,
        "POST",
        &format!("/catalogs/{cat}/search"),
        Some(json!({"f": "ndjson"})),
    )
    .await;
    assert_eq!(s, StatusCode::BAD_REQUEST);
    assert!(body["detail"].as_str().unwrap().contains("not enabled"));

    let (s, body) = call(&app, "GET", &format!("/catalogs/{cat}/search"), None).await;
    assert_eq!(s, StatusCode::OK);
    assert_eq!(body["numberMatched"].as_u64().unwrap(), 1);
    let (s, _) = call(
        &app,
        "GET",
        &format!("/catalogs/{cat}/search?f=geojson"),
        None,
    )
    .await;
    assert_eq!(s, StatusCode::OK);
}

#[tokio::test]
async fn test_search_ndjson_empty_scope() {
    // A root search naming only unknown collections still answers the
    // negotiated format — an empty ndjson stream, not a FeatureCollection.
    let Some(state) = test_state(true).await else {
        eprintln!("skipping: OpenSearch unreachable");
        return;
    };
    let app = build_app(state);
    let cat = uniq("it-ndempty");
    let col = uniq("it-ndempty-col");
    call(&app, "POST", "/catalogs", Some(catalog(&cat))).await;
    call(
        &app,
        "POST",
        &format!("/catalogs/{cat}/collections"),
        Some(collection(&col)),
    )
    .await;

    for (method, uri, body) in [
        (
            "GET",
            "/search?f=ndjson&collections=bogus".to_string(),
            None,
        ),
        (
            "POST",
            "/search".to_string(),
            Some(json!({"collections": [], "f": "ndjson"})),
        ),
    ] {
        let (s, headers, bytes) = call_raw(&app, method, &uri, body).await;
        assert_eq!(s, StatusCode::OK, "{method} {uri}");
        assert_eq!(
            headers.get("content-type").unwrap(),
            "application/x-ndjson",
            "{method} {uri}"
        );
        assert!(bytes.is_empty(), "{method} {uri}");
    }

    // Same scope, FeatureCollection path — empty collection as before.
    let (s, body) = call(&app, "GET", "/search?collections=bogus", None).await;
    assert_eq!(s, StatusCode::OK);
    assert_eq!(body["numberMatched"], 0);

    // The scope 403 precedes `f` validation, like every other
    // extension param — not a `f`-is-invalid 400.
    let (s, _) = call(
        &app,
        "GET",
        &format!("/catalogs/{cat}/search?collections=bogus&f=xml"),
        None,
    )
    .await;
    assert_eq!(s, StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn test_search_ndjson_token_resume() {
    // `token` is a dump start position: `next`/`prev` tokens alike
    // mark a sort position, and the stream yields everything after it.
    let Some(state) = test_state(true).await else {
        eprintln!("skipping: OpenSearch unreachable");
        return;
    };
    let app = build_app(state);
    let cat = uniq("it-ndresume");
    let col = uniq("it-ndresume-col");
    call(&app, "POST", "/catalogs", Some(catalog(&cat))).await;
    call(
        &app,
        "POST",
        &format!("/catalogs/{cat}/collections"),
        Some(collection(&col)),
    )
    .await;
    for i in ["a", "b"] {
        let (s, _) = call(
            &app,
            "POST",
            &format!("/catalogs/{cat}/collections/{col}/items"),
            Some(item(&uniq(&format!("it-ndresume-{i}")))),
        )
        .await;
        assert_eq!(s, StatusCode::CREATED);
    }

    let page_link_token = |link: &Value| -> String {
        let href = link["href"].as_str().unwrap();
        href.split("token=")
            .nth(1)
            .unwrap()
            .split('&')
            .next()
            .unwrap()
            .to_string()
    };

    // Page 1 of 2 via `limit=1`; its `next` token resumes the dump at
    // page 2 — exactly one item streams.
    let (s, body) = call(
        &app,
        "GET",
        &format!("/catalogs/{cat}/search?limit=1"),
        None,
    )
    .await;
    assert_eq!(s, StatusCode::OK);
    let first_id = body["features"][0]["id"].as_str().unwrap().to_string();
    let links = body["links"].as_array().unwrap();
    let next_token = page_link_token(links.iter().find(|l| l["rel"] == "next").unwrap());

    let (s, headers, bytes) = call_raw(
        &app,
        "GET",
        &format!("/catalogs/{cat}/search?f=ndjson&token={next_token}"),
        None,
    )
    .await;
    assert_eq!(s, StatusCode::OK);
    assert_eq!(headers.get("content-type").unwrap(), "application/x-ndjson");
    let lines: Vec<Value> = bytes
        .split(|b| *b == b'\n')
        .filter(|l| !l.is_empty())
        .map(|l| serde_json::from_slice(l).unwrap())
        .collect();
    assert_eq!(lines.len(), 1);
    assert_ne!(lines[0]["id"].as_str().unwrap(), first_id);

    // Page 2's `prev` token anchors on that page's first item — the
    // result's last — so the dump streams the empty tail, not an
    // out-of-order first page.
    let (s, page2) = call(
        &app,
        "GET",
        &format!("/catalogs/{cat}/search?limit=1&token={next_token}"),
        None,
    )
    .await;
    assert_eq!(s, StatusCode::OK);
    let links = page2["links"].as_array().unwrap();
    let prev_token = page_link_token(links.iter().find(|l| l["rel"] == "prev").unwrap());
    let (s, headers, bytes) = call_raw(
        &app,
        "GET",
        &format!("/catalogs/{cat}/search?f=ndjson&token={prev_token}"),
        None,
    )
    .await;
    assert_eq!(s, StatusCode::OK);
    assert_eq!(headers.get("content-type").unwrap(), "application/x-ndjson");
    assert!(bytes.is_empty());
}

#[tokio::test]
async fn test_search_parquet_redirect() {
    // `?f=parquet` → 303 to `{EXPORTER_URL}/export?src=<path+query
    // with f=ndjson>&f=parquet`. No exporter configured = same
    // not-enabled 400 as a STAC_ENABLED_FORMATS exclusion.
    let Some((app, _)) = test_app_flags(TestFlags {
        exporter_url: Some("http://exporter:3001".to_string()),
        ..Default::default()
    })
    .await
    else {
        eprintln!("skipping: OpenSearch unreachable");
        return;
    };
    let cat = uniq("it-pq");
    let col = uniq("it-pq-col");
    call(&app, "POST", "/catalogs", Some(catalog(&cat))).await;
    call(
        &app,
        "POST",
        &format!("/catalogs/{cat}/collections"),
        Some(collection(&col)),
    )
    .await;
    call(
        &app,
        "POST",
        &format!("/catalogs/{cat}/collections/{col}/items"),
        Some(item(&uniq("it-pq-item"))),
    )
    .await;

    for path in [
        format!("/catalogs/{cat}/search?f=parquet&collections={col}"),
        format!("/catalogs/{cat}/collections/{col}/items?f=parquet"),
        format!("/collections/{col}/items?f=parquet"),
        "/search?f=geoparquet".to_string(),
    ] {
        let (s, headers, _) = call_raw(&app, "GET", &path, None).await;
        assert_eq!(s, StatusCode::SEE_OTHER, "{path}");
        let location = headers.get("location").unwrap().to_str().unwrap();
        let url = url::Url::parse(location).expect(location);
        assert_eq!(url.origin().ascii_serialization(), "http://exporter:3001");
        assert_eq!(url.path(), "/export");
        let pairs: std::collections::HashMap<_, _> = url
            .query_pairs()
            .map(|(k, v)| (k.into_owned(), v.into_owned()))
            .collect();
        assert_eq!(pairs["f"], "parquet");
        let src = pairs["src"].clone();
        assert!(src.contains("f=ndjson"), "{src}");
        if path.contains("collections=") {
            assert!(src.contains(&format!("collections={col}")), "{src}");
        }
    }

    // POST `f=parquet` can't be a 303 (the body wouldn't survive).
    let (s, _) = call(
        &app,
        "POST",
        &format!("/catalogs/{cat}/search"),
        Some(json!({"f": "parquet"})),
    )
    .await;
    assert_eq!(s, StatusCode::BAD_REQUEST);

    // No EXPORTER_URL → `?f=parquet` is a not-enabled 400.
    let Some((app2, _)) = test_app(true).await else {
        return;
    };
    let (s, body) = call(&app2, "GET", "/search?f=parquet", None).await;
    assert_eq!(s, StatusCode::BAD_REQUEST);
    assert!(body["detail"].as_str().unwrap().contains("not enabled"));
}

#[tokio::test]
async fn test_search_fgb_redirect() {
    // `?f=fgb`/`flatgeobuf` redirects like parquet, keyed on the
    // canonical `fgb` so the sidecar caches per format.
    let Some((app, _)) = test_app_flags(TestFlags {
        exporter_url: Some("http://exporter:3001".to_string()),
        ..Default::default()
    })
    .await
    else {
        eprintln!("skipping: OpenSearch unreachable");
        return;
    };
    let cat = uniq("it-fgb");
    let col = uniq("it-fgb-col");
    call(&app, "POST", "/catalogs", Some(catalog(&cat))).await;
    call(
        &app,
        "POST",
        &format!("/catalogs/{cat}/collections"),
        Some(collection(&col)),
    )
    .await;

    for path in [
        format!("/catalogs/{cat}/search?f=fgb"),
        format!("/collections/{col}/items?f=flatgeobuf"),
        "/search?f=fgb".to_string(),
    ] {
        let (s, headers, _) = call_raw(&app, "GET", &path, None).await;
        assert_eq!(s, StatusCode::SEE_OTHER, "{path}");
        let location = headers.get("location").unwrap().to_str().unwrap();
        let url = url::Url::parse(location).expect(location);
        assert_eq!(url.path(), "/export");
        let pairs: std::collections::HashMap<_, _> = url
            .query_pairs()
            .map(|(k, v)| (k.into_owned(), v.into_owned()))
            .collect();
        assert_eq!(pairs["f"], "fgb", "{path}");
        assert!(pairs["src"].contains("f=ndjson"));
    }

    // POST `f=fgb` can't be a 303 either.
    let (s, _) = call(
        &app,
        "POST",
        &format!("/catalogs/{cat}/search"),
        Some(json!({"f": "fgb"})),
    )
    .await;
    assert_eq!(s, StatusCode::BAD_REQUEST);

    // ...and the format responds to `STAC_ENABLED_FORMATS` like any
    // other — disabled by a geojson-only allowlist.
    let Some((app2, _)) = test_app_flags(TestFlags {
        enabled_formats: Some(
            [stac_os_rs::handlers::ItemFormat::GeoJson]
                .into_iter()
                .collect(),
        ),
        exporter_url: Some("http://exporter:3001".to_string()),
        ..Default::default()
    })
    .await
    else {
        return;
    };
    let (s, body) = call(&app2, "GET", "/search?f=fgb", None).await;
    assert_eq!(s, StatusCode::BAD_REQUEST);
    assert!(body["detail"].as_str().unwrap().contains("not enabled"));
}

#[tokio::test]
async fn test_search_bbox_datetime_intersects_ids() {
    let Some(state) = test_state(true).await else {
        eprintln!("skipping: OpenSearch unreachable");
        return;
    };
    let app = build_app(state);
    let cat = uniq("it-geo");
    let col = uniq("it-geo-col");
    let inside = uniq("it-geo-in");
    let outside = uniq("it-geo-out");

    call(&app, "POST", "/catalogs", Some(catalog(&cat))).await;
    call(
        &app,
        "POST",
        &format!("/catalogs/{cat}/collections"),
        Some(collection(&col)),
    )
    .await;

    // inside: SF-area point, June; outside: Boston point, August
    let mut in_item = item(&inside);
    in_item["geometry"] = json!({"type": "Point", "coordinates": [-122.0, 37.5]});
    in_item["properties"]["datetime"] = json!("2023-06-15T00:00:00Z");
    let mut out_item = item(&outside);
    out_item["geometry"] = json!({"type": "Point", "coordinates": [-70.0, 42.0]});
    out_item["properties"]["datetime"] = json!("2023-08-01T00:00:00Z");
    // dateline: Fiji-area point — inside antimeridian-crossing bboxes only
    let dateline = uniq("it-geo-dl");
    let mut dl_item = item(&dateline);
    dl_item["geometry"] = json!({"type": "Point", "coordinates": [178.0, -18.0]});
    dl_item["properties"]["datetime"] = json!("2023-06-20T00:00:00Z");

    for it in [in_item, out_item, dl_item] {
        let (s, _) = call(
            &app,
            "POST",
            &format!("/catalogs/{cat}/collections/{col}/items"),
            Some(it),
        )
        .await;
        assert_eq!(s, StatusCode::CREATED);
    }

    let search = |body: Value| {
        let app = app.clone();
        let cat = cat.clone();
        async move { call(&app, "POST", &format!("/catalogs/{cat}/search"), Some(body)).await }
    };

    // bbox: only the inside item intersects the SF box
    let (s, body) = search(json!({"bbox": [-123.0, 37.0, -121.0, 38.0]})).await;
    assert_eq!(s, StatusCode::OK);
    assert_eq!(body["numberMatched"], 1);
    assert_eq!(body["features"][0]["id"], inside);

    // bbox covering everything
    let (_, body) = search(json!({"bbox": [-180.0, -90.0, 180.0, 90.0]})).await;
    assert_eq!(body["numberMatched"], 3);

    // datetime interval and instant (full RFC3339 — the crate rejects
    // date-only bounds in valid())
    let (_, body) = search(json!({"datetime": "2023-06-01T00:00:00Z/2023-06-16T00:00:00Z"})).await;
    assert_eq!(body["numberMatched"], 1);
    assert_eq!(body["features"][0]["id"], inside);
    let (_, body) = search(json!({"datetime": "2023-08-01T00:00:00Z"})).await;
    assert_eq!(body["numberMatched"], 1);
    assert_eq!(body["features"][0]["id"], outside);

    // intersects: Point geometry
    let (_, body) =
        search(json!({"intersects": {"type": "Point", "coordinates": [-122.0, 37.5]}})).await;
    assert_eq!(body["numberMatched"], 1);
    assert_eq!(body["features"][0]["id"], inside);

    // intersects: Polygon covering the SF point only
    let (_, body) = search(json!({"intersects": {
        "type": "Polygon",
        "coordinates": [[[-123.0, 37.0], [-121.0, 37.0], [-121.0, 38.0], [-123.0, 38.0], [-123.0, 37.0]]]
    }}))
    .await;
    assert_eq!(body["numberMatched"], 1);
    assert_eq!(body["features"][0]["id"], inside);

    // Antimeridian: west > east crosses the dateline — normalized to a
    // two-piece intersects MultiPolygon before validation. Must catch the
    // dateline point without sweeping in the Boston point.
    let (_, body) = search(json!({"bbox": [170.0, -25.0, -170.0, -10.0]})).await;
    assert_eq!(body["numberMatched"], 1);
    assert_eq!(body["features"][0]["id"], dateline);

    // Non-crossing Pacific bboxes do hit/miss the dateline point exactly
    // as the geography dictates — no dateline weirdness leaks in.
    let (_, body) = search(json!({"bbox": [170.0, -25.0, 179.0, -10.0]})).await;
    assert_eq!(body["numberMatched"], 1);
    assert_eq!(body["features"][0]["id"], dateline);
    let (_, body) = search(json!({"bbox": [-170.0, -25.0, -160.0, -10.0]})).await;
    assert_eq!(body["numberMatched"], 0);

    // ids filter
    let (_, body) = search(json!({"ids": [outside]})).await;
    assert_eq!(body["numberMatched"], 1);
    assert_eq!(body["features"][0]["id"], outside);

    // bbox + intersects together is a spec violation -> 400
    let (s, _) = search(json!({
        "bbox": [-180.0, -90.0, 180.0, 90.0],
        "intersects": {"type": "Point", "coordinates": [0.0, 0.0]}
    }))
    .await;
    assert_eq!(s, StatusCode::BAD_REQUEST);
}

/// `filter-crs` accepts only CRS84 — anything else is a 400 on every
/// surface that takes the param (OGC Features Part 3).
#[tokio::test]
async fn test_filter_crs_validation() {
    let Some(state) = test_state(true).await else {
        eprintln!("skipping: OpenSearch unreachable");
        return;
    };
    let app = build_app(state);
    let cat = uniq("it-crs-cat");
    let col = uniq("it-crs-col");

    let (s, _) = call(&app, "POST", "/catalogs", Some(catalog(&cat))).await;
    assert_eq!(s, StatusCode::CREATED);
    let (s, _) = call(
        &app,
        "POST",
        &format!("/catalogs/{cat}/collections"),
        Some(collection(&col)),
    )
    .await;
    assert_eq!(s, StatusCode::CREATED);

    let crs84 = "http://www.opengis.net/def/crs/OGC/1.3/CRS84";
    let ok = [
        format!("/search?filter-crs={crs84}"),
        format!("/catalogs/{cat}/search?filter-crs={crs84}"),
        format!("/collections/{col}/items?filter-crs={crs84}"),
        format!("/catalogs/{cat}/collections/{col}/items?filter-crs={crs84}"),
    ];
    for path in ok {
        let (s, _) = call(&app, "GET", &path, None).await;
        assert_eq!(s, StatusCode::OK, "{path}");
    }
    let bad = [
        "/search?filter-crs=EPSG:4326".to_string(),
        format!("/catalogs/{cat}/search?filter-crs=EPSG:4326"),
        format!("/collections/{col}/items?filter-crs=EPSG:4326"),
        format!("/catalogs/{cat}/collections/{col}/items?filter-crs=EPSG:4326"),
    ];
    for path in bad {
        let (s, _) = call(&app, "GET", &path, None).await;
        assert_eq!(s, StatusCode::BAD_REQUEST, "{path}");
    }
    // POST bodies carry the same member.
    for body in [
        json!({"filter-crs": crs84}),
        json!({"filter-crs": "EPSG:4326"}),
    ] {
        let (s, _) = call(&app, "POST", "/search", Some(body.clone())).await;
        assert_eq!(
            s,
            if body["filter-crs"] == crs84 {
                StatusCode::OK
            } else {
                StatusCode::BAD_REQUEST
            },
            "{body}"
        );
    }
}

/// `FREE_TEXT_FIELDS` — item-search `q` runs `multi_match` over the
/// configured field list. Upstream defaults (id, collection,
/// title^3, description, keywords) miss custom props until listed.
#[tokio::test]
async fn test_free_text_fields() {
    use stac_os_rs::store::{NodeKind, COLLECTIONS_INDEX, ITEMS_INDEX, ROOT_CATALOG_ID};

    let Some((app, state)) = test_app(true).await else {
        eprintln!("skipping: OpenSearch unreachable");
        return;
    };
    // Seed a collection + item carrying a searchable title and a
    // custom prop (root scope — the catalog tree isn't needed).
    let col = uniq("ft-col");
    let id = uniq("ft-item");
    let mut it = common::item(&id, &col);
    it["properties"]["title"] = json!("Alpine Meadow");
    it["properties"]["my_tag"] = json!("qzx9");
    state
        .store
        .index_document(COLLECTIONS_INDEX, &col, collection(&col))
        .await
        .unwrap();
    state
        .store
        .set_parents(
            &col,
            vec![ROOT_CATALOG_ID.to_string()],
            NodeKind::Collection,
        )
        .await
        .unwrap();
    state
        .store
        .index_document(ITEMS_INDEX, &format!("{id}|{col}"), it.clone())
        .await
        .unwrap();

    // Default fields: `title` hits, the unlisted `my_tag` misses.
    let (s, body) = call(&app, "GET", "/search?q=alpine", None).await;
    assert_eq!(s, StatusCode::OK);
    assert_eq!(body["numberMatched"], 1);
    let (s, body) = call(&app, "GET", "/search?q=qzx9", None).await;
    assert_eq!(s, StatusCode::OK);
    assert_eq!(body["numberMatched"], 0);

    // FREE_TEXT_FIELDS override: the custom prop becomes searchable.
    let Some((app2, state2)) = test_app_flags(TestFlags {
        free_text_fields: Some(vec!["properties.my_tag".to_string()]),
        ..Default::default()
    })
    .await
    else {
        return;
    };
    state2
        .store
        .index_document(COLLECTIONS_INDEX, &col, collection(&col))
        .await
        .unwrap();
    state2
        .store
        .set_parents(
            &col,
            vec![ROOT_CATALOG_ID.to_string()],
            NodeKind::Collection,
        )
        .await
        .unwrap();
    state2
        .store
        .index_document(ITEMS_INDEX, &format!("{id}|{col}"), it)
        .await
        .unwrap();
    let (s, body) = call(&app2, "GET", "/search?q=qzx9", None).await;
    assert_eq!(s, StatusCode::OK);
    assert_eq!(body["numberMatched"], 1);
}

/// `q` on the items listings (features binding) — same `FREE_TEXT_FIELDS`
/// clause as item search, and the `next` link echoes all params forward.
#[tokio::test]
async fn test_items_listing_q() {
    use stac_os_rs::store::{NodeKind, COLLECTIONS_INDEX, ITEMS_INDEX, ROOT_CATALOG_ID};

    let Some((app, state)) = test_app(true).await else {
        eprintln!("skipping: OpenSearch unreachable");
        return;
    };
    let col = uniq("ftq-col");
    let mut a = common::item(&uniq("ftq-a"), &col);
    a["properties"]["title"] = json!("Alpine Meadow");
    let mut b = common::item(&uniq("ftq-b"), &col);
    b["properties"]["title"] = json!("Alpine Ridge");
    let mut c = common::item(&uniq("ftq-c"), &col);
    c["properties"]["title"] = json!("Desert Dune");
    state
        .store
        .index_document(COLLECTIONS_INDEX, &col, collection(&col))
        .await
        .unwrap();
    state
        .store
        .set_parents(
            &col,
            vec![ROOT_CATALOG_ID.to_string()],
            NodeKind::Collection,
        )
        .await
        .unwrap();
    for it in [a, b, c] {
        let key = format!("{}|{col}", it["id"].as_str().unwrap());
        state
            .store
            .index_document(ITEMS_INDEX, &key, it)
            .await
            .unwrap();
    }

    // `q` filters the global listing; a non-matching term empties it.
    let (s, body) = call(
        &app,
        "GET",
        &format!("/collections/{col}/items?q=alpine"),
        None,
    )
    .await;
    assert_eq!(s, StatusCode::OK);
    assert_eq!(body["numberMatched"], 2);
    let (s, body) = call(
        &app,
        "GET",
        &format!("/collections/{col}/items?q=zebra"),
        None,
    )
    .await;
    assert_eq!(s, StatusCode::OK);
    assert_eq!(body["numberMatched"], 0);

    // `q` (and every other param) survives pagination via the raw-query echo.
    let (s, body) = call(
        &app,
        "GET",
        &format!("/collections/{col}/items?q=alpine&limit=1"),
        None,
    )
    .await;
    assert_eq!(s, StatusCode::OK);
    let next = body["links"]
        .as_array()
        .unwrap()
        .iter()
        .find(|l| l["rel"] == "next")
        .expect("next link");
    let href = next["href"].as_str().unwrap();
    assert!(href.contains("q=alpine"), "{href}");
}

#[tokio::test]
async fn test_search_pagination() {
    let Some(state) = test_state(true).await else {
        eprintln!("skipping: OpenSearch unreachable");
        return;
    };
    let app = build_app(state);
    let cat = uniq("it-page");
    let col = uniq("it-page-col");

    call(&app, "POST", "/catalogs", Some(catalog(&cat))).await;
    call(
        &app,
        "POST",
        &format!("/catalogs/{cat}/collections"),
        Some(collection(&col)),
    )
    .await;
    for i in 0..3 {
        let (s, _) = call(
            &app,
            "POST",
            &format!("/catalogs/{cat}/collections/{col}/items"),
            Some(item(&uniq(&format!("it-page-item-{i}")))),
        )
        .await;
        assert_eq!(s, StatusCode::CREATED);
    }

    let search = |body: Value| {
        let app = app.clone();
        let cat = cat.clone();
        async move { call(&app, "POST", &format!("/catalogs/{cat}/search"), Some(body)).await }
    };

    // Page 1: 2 of 3, next link carries an opaque token in its POST body
    let (s, body) = search(json!({"limit": 2})).await;
    assert_eq!(s, StatusCode::OK);
    assert_eq!(body["numberMatched"], 3);
    assert_eq!(body["numberReturned"], 2);
    let page1_ids: Vec<String> = body["features"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|f| f["id"].as_str().map(str::to_string))
        .collect();
    let next = body["links"]
        .as_array()
        .unwrap()
        .iter()
        .find(|l| l["rel"] == "next")
        .expect("missing next link");
    assert_eq!(next["method"], "POST");
    assert!(next["body"]["token"].is_string());
    assert_eq!(next["body"]["limit"], 2); // original search preserved

    // Page 2 via the next link's body: 1 item, prev link back to page 1
    let (s, body) = search(next["body"].clone()).await;
    assert_eq!(s, StatusCode::OK);
    assert_eq!(body["numberMatched"], 3);
    assert_eq!(body["numberReturned"], 1);
    let links = body["links"].as_array().unwrap();
    let prev = links
        .iter()
        .find(|l| l["rel"] == "prev")
        .expect("missing prev link");
    assert!(!links.iter().any(|l| l["rel"] == "next"));

    // `prev` is a reverse-direction `search_after` cursor — following
    // it returns page 1 (upstream needs Redis for this; ours is
    // stateless). Its `next` link points at page 2 again.
    let (s, body) = search(prev["body"].clone()).await;
    assert_eq!(s, StatusCode::OK);
    assert_eq!(body["numberMatched"], 3);
    assert_eq!(body["numberReturned"], 2);
    let ids: Vec<String> = body["features"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|f| f["id"].as_str().map(str::to_string))
        .collect();
    assert_eq!(ids, page1_ids, "prev page should return page 1 verbatim");
    let links = body["links"].as_array().unwrap();
    assert!(links.iter().any(|l| l["rel"] == "next"));
    assert!(!links.iter().any(|l| l["rel"] == "prev"));

    // GET /search — the next link is a GET href carrying `?token=`.
    let (s, body) = call(
        &app,
        "GET",
        &format!("/catalogs/{cat}/search?limit=2"),
        None,
    )
    .await;
    assert_eq!(s, StatusCode::OK);
    let next = body["links"]
        .as_array()
        .unwrap()
        .iter()
        .find(|l| l["rel"] == "next")
        .expect("missing next link");
    let href = next["href"].as_str().unwrap();
    let (s, page2) = call(
        &app,
        "GET",
        href.strip_prefix("http://test").unwrap_or(href),
        None,
    )
    .await;
    assert_eq!(s, StatusCode::OK);
    assert_eq!(page2["numberReturned"], 1);
}

#[tokio::test]
async fn test_search_deep_pagination() {
    let Some(state) = test_state(true).await else {
        eprintln!("skipping: OpenSearch unreachable");
        return;
    };
    let app = build_app(state.clone());
    let cat = uniq("it-deep");
    let col = uniq("it-deep-col");

    call(&app, "POST", "/catalogs", Some(catalog(&cat))).await;
    call(
        &app,
        "POST",
        &format!("/catalogs/{cat}/collections"),
        Some(collection(&col)),
    )
    .await;

    // Seed past OpenSearch's `index.max_result_window` (10,000): `from`-
    // based paging dies there; `search_after` cursors do not.
    const TOTAL: usize = 10_005;
    const PAGE: u64 = 5_000;
    let ops: Vec<(String, Value, bool)> = (0..TOTAL)
        .map(|i| {
            let id = format!("it-deep-item-{i:05}");
            // `_id` mirrors the handler's `item_key` format.
            (format!("{id}|{col}"), common::item(&id, &col), true)
        })
        .collect();
    let results = state
        .store
        .bulk_write(stac_os_rs::store::ITEMS_INDEX, &ops)
        .await
        .unwrap();
    assert!(
        results.iter().all(|r| r.status == 201),
        "bulk seed failed: {:?}",
        results.iter().find(|r| r.status != 201).map(|r| &r.error)
    );

    // Walk three pages — [5000, 5000, 5] — the last sitting entirely
    // beyond the 10k result window. Sort is the desc index default
    // (all datetimes equal → `id` desc tiebreak).
    let mut seen: Vec<String> = Vec::new();
    let mut body = json!({"limit": PAGE});
    for page_no in 0..3 {
        let (s, resp) = call(
            &app,
            "POST",
            &format!("/catalogs/{cat}/search"),
            Some(body.clone()),
        )
        .await;
        assert_eq!(s, StatusCode::OK);
        assert_eq!(resp["numberMatched"], TOTAL as u64);
        let expected = if page_no < 2 {
            PAGE
        } else {
            (TOTAL % PAGE as usize) as u64
        };
        assert_eq!(
            resp["numberReturned"], expected,
            "page {page_no} item count"
        );
        seen.extend(
            resp["features"]
                .as_array()
                .unwrap()
                .iter()
                .map(|f| f["id"].as_str().unwrap().to_string()),
        );
        let next = resp["links"]
            .as_array()
            .unwrap()
            .iter()
            .find(|l| l["rel"] == "next");
        if page_no < 2 {
            body = next.expect("missing next link")["body"].clone();
        } else {
            assert!(next.is_none(), "last page must not emit next");
        }
    }
    assert_eq!(seen.len(), TOTAL);
    // No gaps or repeats across the walk — the order is strictly `id`
    // desc (datetime tie), so the full sequence is reproducible.
    let expected_order: Vec<String> = (0..TOTAL)
        .map(|i| format!("it-deep-item-{i:05}"))
        .rev()
        .collect();
    assert_eq!(seen, expected_order, "deep paging must not skip/dup items");

    // `limit` at MAX_SEARCH_LIMIT leaves no room for the lookahead
    // hit — a full page stands in, so `next` still appears and the
    // tail resolves past the 10k window.
    let (s, resp) = call(
        &app,
        "POST",
        &format!("/catalogs/{cat}/search"),
        Some(json!({"limit": stac_os_rs::store::MAX_SEARCH_LIMIT})),
    )
    .await;
    assert_eq!(s, StatusCode::OK);
    assert_eq!(resp["numberReturned"], stac_os_rs::store::MAX_SEARCH_LIMIT);
    let next = resp["links"]
        .as_array()
        .unwrap()
        .iter()
        .find(|l| l["rel"] == "next")
        .expect("max-limit page must emit next");
    let (s, resp) = call(
        &app,
        "POST",
        &format!("/catalogs/{cat}/search"),
        Some(next["body"].clone()),
    )
    .await;
    assert_eq!(s, StatusCode::OK);
    assert_eq!(resp["numberReturned"], (TOTAL % 10_000) as u64);

    // A numeric token is a raw `from` offset: `size` clamps at the
    // window edge (a short page, not an error) and the `next` link
    // escapes the window as a `search_after` cursor.
    let (s, resp) = call(
        &app,
        "POST",
        &format!("/catalogs/{cat}/search"),
        Some(json!({"limit": 5, "token": 9998})),
    )
    .await;
    assert_eq!(s, StatusCode::OK);
    assert_eq!(resp["numberReturned"], 2); // only 2 docs fit the window
    let next = resp["links"]
        .as_array()
        .unwrap()
        .iter()
        .find(|l| l["rel"] == "next")
        .expect("window-clamped page must emit next");
    let (s, resp) = call(
        &app,
        "POST",
        &format!("/catalogs/{cat}/search"),
        Some(next["body"].clone()),
    )
    .await;
    assert_eq!(s, StatusCode::OK);
    assert_eq!(resp["numberReturned"], 5);
}

#[tokio::test]
async fn test_malformed_item_token() {
    let Some((app, _)) = test_app(true).await else {
        return;
    };
    let cat = uniq("it-tok");
    let col = uniq("it-tok-col");
    call(&app, "POST", "/catalogs", Some(catalog(&cat))).await;
    call(
        &app,
        "POST",
        &format!("/catalogs/{cat}/collections"),
        Some(collection(&col)),
    )
    .await;
    for i in 0..2 {
        call(
            &app,
            "POST",
            &format!("/catalogs/{cat}/collections/{col}/items"),
            Some(common::item(&uniq(&format!("it-tok-item-{i}")), &col)),
        )
        .await;
    }

    // Port of upstream `test_malformed_item_token.py`: every item
    // route rejects a malformed token with a client error — including
    // empty (""), non-base64, non-JSON, non-array, and wrong-arity
    // payloads.
    use base64::{engine::general_purpose::URL_SAFE, Engine};
    let enc = |v: Value| URL_SAFE.encode(serde_json::to_vec(&v).unwrap());
    let malformed = [
        "".to_string(),
        "!!!!".to_string(),
        "a".to_string(),
        enc(json!("not-a-list")),
        enc(json!({})),
        enc(json!([])),
        enc(json!([1])),
        enc(json!(["x", "y", "z", "w", "v"])),
    ];
    for token in malformed {
        for (method, path) in [
            ("GET", format!("/collections/{col}/items?token={token}")),
            (
                "GET",
                format!("/catalogs/{cat}/collections/{col}/items?token={token}"),
            ),
        ] {
            let (s, _) = call(&app, method, &path, None).await;
            assert_eq!(s, StatusCode::BAD_REQUEST, "{method} {path}");
        }
        for body in [
            json!({"token": token}),
            json!({"collections": [col], "token": token}),
        ] {
            for path in ["/search".to_string(), format!("/catalogs/{cat}/search")] {
                let (s, _) = call(&app, "POST", &path, Some(body.clone())).await;
                assert_eq!(s, StatusCode::BAD_REQUEST, "POST {path} {body}");
            }
        }
    }

    // Arity follows the requested sort (upstream
    // `test_token_length_follows_sortby`): a default-sort token is
    // invalid under `sortby=datetime`.
    let (s, first) = call(
        &app,
        "GET",
        &format!("/collections/{col}/items?limit=1"),
        None,
    )
    .await;
    assert_eq!(s, StatusCode::OK);
    let token = first["links"]
        .as_array()
        .unwrap()
        .iter()
        .find(|l| l["rel"] == "next")
        .and_then(|l| {
            l["href"].as_str().and_then(|h| {
                h.split("token=")
                    .nth(1)
                    .map(|t| t.split('&').next().unwrap().to_string())
            })
        })
        .expect("missing next token");
    let (s, _) = call(
        &app,
        "GET",
        &format!("/collections/{col}/items?limit=1&sortby=datetime&token={token}"),
        None,
    )
    .await;
    assert_eq!(s, StatusCode::BAD_REQUEST);

    // `{"token": null}` and absent token are fine; a numeric token is
    // legacy offset sugar (local leniency — upstream 400s on it).
    let (s, _) = call(&app, "POST", "/search", Some(json!({"token": null}))).await;
    assert_eq!(s, StatusCode::OK);
    let (s, _) = call(&app, "POST", "/search", Some(json!({"token": 1}))).await;
    assert_eq!(s, StatusCode::OK);
}

#[tokio::test]
async fn test_search_sortby() {
    let Some(state) = test_state(true).await else {
        eprintln!("skipping: OpenSearch unreachable");
        return;
    };
    let app = build_app(state);
    let cat = uniq("it-sort");
    let col = uniq("it-sort-col");

    call(&app, "POST", "/catalogs", Some(catalog(&cat))).await;
    call(
        &app,
        "POST",
        &format!("/catalogs/{cat}/collections"),
        Some(collection(&col)),
    )
    .await;
    let datetimes = [
        "2023-03-01T00:00:00Z",
        "2023-01-01T00:00:00Z",
        "2023-02-01T00:00:00Z",
    ];
    let mut ids = Vec::new();
    for (i, dt) in datetimes.iter().enumerate() {
        let id = uniq(&format!("it-sort-item-{i}"));
        let mut doc = item(&id);
        doc["properties"]["datetime"] = json!(dt);
        let (s, _) = call(
            &app,
            "POST",
            &format!("/catalogs/{cat}/collections/{col}/items"),
            Some(doc),
        )
        .await;
        assert_eq!(s, StatusCode::CREATED);
        ids.push(id);
    }

    let order = |body: Value| {
        let app = app.clone();
        let cat = cat.clone();
        async move {
            let (s, b) = call(&app, "POST", &format!("/catalogs/{cat}/search"), Some(body)).await;
            assert_eq!(s, StatusCode::OK);
            b["features"]
                .as_array()
                .unwrap()
                .iter()
                .filter_map(|f| f["id"].as_str().map(str::to_string))
                .collect::<Vec<_>>()
        }
    };

    // ascending datetime -> chronological order
    let asc = order(json!({"sortby": [{"field": "datetime", "direction": "asc"}]})).await;
    assert_eq!(asc, vec![ids[1].clone(), ids[2].clone(), ids[0].clone()]);

    // descending -> reversed
    let desc =
        order(json!({"sortby": [{"field": "properties.datetime", "direction": "desc"}]})).await;
    assert_eq!(desc, vec![ids[0].clone(), ids[2].clone(), ids[1].clone()]);

    // GET shorthand: ?sortby=-id
    let (s, body) = call(
        &app,
        "GET",
        &format!("/catalogs/{cat}/search?sortby=-id"),
        None,
    )
    .await;
    assert_eq!(s, StatusCode::OK);
    let mut sorted_ids = ids.clone();
    sorted_ids.sort();
    sorted_ids.reverse();
    let got: Vec<&str> = body["features"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|f| f["id"].as_str())
        .collect();
    assert_eq!(got, sorted_ids);
}

#[tokio::test]
async fn test_item_collection_mismatch_is_400() {
    let Some(state) = test_state(true).await else {
        eprintln!("skipping: OpenSearch unreachable");
        return;
    };
    let app = build_app(state);
    let cat = uniq("it-val");
    let col = uniq("it-val-col");

    call(&app, "POST", "/catalogs", Some(catalog(&cat))).await;
    call(
        &app,
        "POST",
        &format!("/catalogs/{cat}/collections"),
        Some(collection(&col)),
    )
    .await;

    let mut bad_item = item("it-val-item");
    bad_item["collection"] = json!("some-other-collection");
    let (s, _) = call(
        &app,
        "POST",
        &format!("/catalogs/{cat}/collections/{col}/items"),
        Some(bad_item),
    )
    .await;
    assert_eq!(s, StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn test_transactions_disabled_405s() {
    // Router-level gating — store only needed to construct state
    let Some(state) = test_state(false).await else {
        eprintln!("skipping: OpenSearch unreachable");
        return;
    };
    let app = build_app(state);

    let (s, _) = call(&app, "POST", "/catalogs", Some(catalog("it-x"))).await;
    assert_eq!(s, StatusCode::METHOD_NOT_ALLOWED);

    // Reads still work
    let (s, _) = call(&app, "GET", "/", None).await;
    assert_eq!(s, StatusCode::OK);
    let (s, _) = call(&app, "GET", "/catalogs", None).await;
    assert_eq!(s, StatusCode::OK);
}

/// Item read endpoints emit `links` two ways: docs with no stored
/// `links` take the RawValue splice fast-path, docs with stored user
/// links take the DOM path. Both `/search` and the items listings
/// merge stored links — user rels survive alongside the generated
/// set; `fields` still strips links via the DOM path.
#[tokio::test]
async fn test_item_links_fast_and_dom_paths() {
    use stac_os_rs::store::ITEMS_INDEX;
    let Some(state) = test_state(true).await else {
        eprintln!("skipping: OpenSearch unreachable");
        return;
    };
    let app = build_app(state.clone());
    let cat = uniq("it-links");
    let col = uniq("it-links-col");
    let plain_id = uniq("it-plain");
    let linked_id = uniq("it-linked");

    call(&app, "POST", "/catalogs", Some(catalog(&cat))).await;
    call(
        &app,
        "POST",
        &format!("/catalogs/{cat}/collections"),
        Some(collection(&col)),
    )
    .await;

    state
        .store
        .index_document(
            ITEMS_INDEX,
            &format!("{plain_id}|{col}"),
            common::item(&plain_id, &col),
        )
        .await
        .unwrap();
    let mut linked = common::item(&linked_id, &col);
    linked["links"] = json!([{"rel": "license", "href": "https://example.com/lic"}]);
    state
        .store
        .index_document(ITEMS_INDEX, &format!("{linked_id}|{col}"), linked)
        .await
        .unwrap();

    let (s, body) = call(
        &app,
        "POST",
        &format!("/catalogs/{cat}/search"),
        Some(json!({"collections": [col]})),
    )
    .await;
    assert_eq!(s, StatusCode::OK);
    assert_eq!(body["numberReturned"], 2);
    let feats = body["features"].as_array().unwrap();
    let plain = feats.iter().find(|f| f["id"] == plain_id).unwrap();
    let linked = feats.iter().find(|f| f["id"] == linked_id).unwrap();
    let rels = |f: &Value| -> Vec<String> {
        f["links"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|l| l["rel"].as_str().map(String::from))
            .collect()
    };
    for f in [plain, linked] {
        for rel in ["self", "parent", "collection", "root"] {
            assert!(rels(f).iter().any(|r| r == rel), "missing rel {rel} on {f}");
        }
    }
    assert!(rels(linked).iter().any(|r| r == "license"));
    assert!(!rels(plain).iter().any(|r| r == "license"));
    assert_eq!(
        plain["geometry"],
        json!({"type": "Point", "coordinates": [150.0, -33.0]})
    );
    assert_eq!(linked["geometry"], plain["geometry"]);

    // `fields` forces the DOM path for every doc — links stripped.
    let (s, body) = call(
        &app,
        "POST",
        &format!("/catalogs/{cat}/search"),
        Some(json!({"collections": [col], "fields": {"include": ["id"]}})),
    )
    .await;
    assert_eq!(s, StatusCode::OK);
    for f in body["features"].as_array().unwrap() {
        assert!(f.get("id").is_some());
        assert!(f.get("links").is_none());
    }

    // Items listing — same split and same merge: the stored `license`
    // rel survives alongside the generated links.
    let (s, body) = call(&app, "GET", &format!("/collections/{col}/items"), None).await;
    assert_eq!(s, StatusCode::OK);
    let feats = body["features"].as_array().unwrap();
    let plain = feats.iter().find(|f| f["id"] == plain_id).unwrap();
    let linked = feats.iter().find(|f| f["id"] == linked_id).unwrap();
    for f in [plain, linked] {
        for rel in ["self", "parent", "collection", "root"] {
            assert!(rels(f).iter().any(|r| r == rel), "missing rel {rel} on {f}");
        }
    }
    assert!(rels(linked).iter().any(|r| r == "license"));

    // Catalog-scoped listing — splice path must produce scoped hrefs.
    let (s, body) = call(
        &app,
        "GET",
        &format!("/catalogs/{cat}/collections/{col}/items"),
        None,
    )
    .await;
    assert_eq!(s, StatusCode::OK);
    let feats = body["features"].as_array().unwrap();
    let plain = feats.iter().find(|f| f["id"] == plain_id).unwrap();
    let self_href = plain["links"]
        .as_array()
        .unwrap()
        .iter()
        .find(|l| l["rel"] == "self")
        .unwrap()["href"]
        .as_str()
        .unwrap()
        .to_string();
    assert!(self_href.contains(&format!("/catalogs/{cat}/")));

    // `?fields=` on the listing — DOM path, links stripped.
    let (s, body) = call(
        &app,
        "GET",
        &format!("/collections/{col}/items?fields=id"),
        None,
    )
    .await;
    assert_eq!(s, StatusCode::OK);
    for f in body["features"].as_array().unwrap() {
        assert!(f.get("id").is_some());
        assert!(f.get("links").is_none());
    }
}

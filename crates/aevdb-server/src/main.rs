use axum::{
    Json, Router,
    extract::{Extension, Request, State},
    http::{StatusCode, header},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use aevdb::{AevQlRow, Database, DatabaseConfig, NodeRecord, Value};
use rand::RngCore;
use opentelemetry::{KeyValue, metrics::{Counter, Histogram, MeterProvider}};
use opentelemetry_otlp::{MetricExporter, Protocol, WithExportConfig};
use opentelemetry_sdk::metrics::SdkMeterProvider;
use serde::Deserialize;
use serde_json::{Map, Value as JsonValue, json};
use sha2::{Digest, Sha256};
use std::collections::{HashMap, VecDeque};
use std::env;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tower_http::timeout::TimeoutLayer;

const RATE_LIMIT_REQUESTS: usize = 120;
const RATE_LIMIT_WINDOW: Duration = Duration::from_secs(60);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum AccessRole { Reader, Admin }

struct SecurityState {
    read_token_hash: [u8; 32],
    requests: HashMap<String, VecDeque<Instant>>,
    audit_file: File,
}

#[derive(Clone)]
struct AppState {
    database: Arc<Mutex<Database>>,
    admin_token: Arc<str>,
    security: Arc<Mutex<SecurityState>>,
    read_token_hash_path: Arc<PathBuf>,
    otlp: Option<Arc<OtlpMetrics>>,
}

#[derive(Clone)]
struct OtlpMetrics {
    _provider: SdkMeterProvider,
    requests: Counter<u64>,
    request_duration_ms: Histogram<u64>,
}

#[derive(Deserialize)]
struct QueryRequest { query: String }

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let admin_token = env::var("AEVDB_ADMIN_TOKEN")
        .or_else(|_| env::var("AEVDB_SERVER_TOKEN"))
        .map_err(|_| "AEVDB_ADMIN_TOKEN is required (AEVDB_SERVER_TOKEN is a legacy alias)")?;
    validate_token(&admin_token)?;

    let read_token = env::var("AEVDB_READ_TOKEN").unwrap_or_else(|_| admin_token.clone());
    validate_token(&read_token)?;
    let read_token_hash_path = PathBuf::from(env::var("AEVDB_READ_TOKEN_HASH_FILE")
        .unwrap_or_else(|_| "./data/read-token.sha256".to_owned()));
    let read_token_hash = load_or_create_token_hash(&read_token_hash_path, &read_token)?;

    let audit_path = PathBuf::from(env::var("AEVDB_AUDIT_LOG")
        .unwrap_or_else(|_| "./data/aevdb-audit.jsonl".to_owned()));
    if let Some(parent) = audit_path.parent().filter(|p| !p.as_os_str().is_empty()) {
        fs::create_dir_all(parent)?;
    }
    let audit_file = open_private_append(&audit_path)?;

    let otlp = if let Ok(endpoint) = env::var("AEVDB_OTLP_ENDPOINT") {
        let exporter = MetricExporter::builder()
            .with_http()
            .with_protocol(Protocol::HttpBinary)
            .with_endpoint(endpoint)
            .build()?;
        let provider = SdkMeterProvider::builder().with_periodic_exporter(exporter).build();
        let meter = provider.meter("aevdb-server");
        Some(Arc::new(OtlpMetrics {
            requests: meter.u64_counter("aevdb.http.requests").build(),
            request_duration_ms: meter.u64_histogram("aevdb.http.request.duration").build(),
            _provider: provider,
        }))
    } else { None };

    let database_path = env::var("AEVDB_PATH").unwrap_or_else(|_| "./data/aevdb.wal".to_owned());
    let bind: SocketAddr = env::var("AEVDB_BIND")
        .unwrap_or_else(|_| "127.0.0.1:8787".to_owned()).parse()?;
    let database = Database::open_with_config(database_path, DatabaseConfig::default())?;
    let state = AppState {
        database: Arc::new(Mutex::new(database)),
        admin_token: Arc::from(admin_token),
        security: Arc::new(Mutex::new(SecurityState {
            read_token_hash,
            requests: HashMap::new(),
            audit_file,
        })),
        read_token_hash_path: Arc::new(read_token_hash_path),
        otlp,
    };

    let listener = tokio::net::TcpListener::bind(bind).await?;
    println!("AevDB optional HTTP API listening on {bind}");
    println!("Use a TLS-terminating reverse proxy before exposing this listener publicly.");
    axum::serve(listener, build_app(state))
        .with_graceful_shutdown(async { let _ = tokio::signal::ctrl_c().await; })
        .await?;
    Ok(())
}

fn build_app(state: AppState) -> Router {
    Router::new()
        .route("/v1/health", get(health))
        .route("/v1/stats", get(stats))
        .route("/metrics", get(metrics))
        .route("/v1/query", post(query))
        .route("/v1/admin/checkpoint", post(admin_checkpoint))
        .route("/v1/admin/rotate-read-token", post(rotate_read_token))
        .layer(TimeoutLayer::with_status_code(StatusCode::REQUEST_TIMEOUT, Duration::from_secs(15)))
        .layer(axum::extract::DefaultBodyLimit::max(64 * 1024))
        .route_layer(middleware::from_fn_with_state(state.clone(), authenticate))
        .with_state(state)
}

async fn authenticate(State(state): State<AppState>, mut request: Request, next: Next) -> Response {
    let supplied = request.headers().get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.strip_prefix("Bearer "))
        .unwrap_or_default();
    if supplied.is_empty() { return StatusCode::UNAUTHORIZED.into_response(); }
    let admin = constant_time_equal(supplied.as_bytes(), state.admin_token.as_bytes());
    let supplied_hash = token_hash(supplied);
    let role = {
        let mut security = match state.security.lock() {
            Ok(value) => value,
            Err(_) => return StatusCode::SERVICE_UNAVAILABLE.into_response(),
        };
        let reader = constant_time_equal(&supplied_hash, &security.read_token_hash);
        if !admin && !reader { return StatusCode::UNAUTHORIZED.into_response(); }
        let role = if admin { AccessRole::Admin } else { AccessRole::Reader };
        let bucket_key = hex(&supplied_hash);
        let bucket = security.requests.entry(bucket_key).or_default();
        if !allow_request(bucket, Instant::now()) {
            return StatusCode::TOO_MANY_REQUESTS.into_response();
        }
        let audit = json!({
            "timestamp_unix_ms": now_ms(),
            "event": "http_request",
            "method": request.method().as_str(),
            "path": request.uri().path(),
            "role": if role == AccessRole::Admin { "admin" } else { "reader" }
        });
        if write_audit(&mut security.audit_file, &audit).is_err() {
            return StatusCode::SERVICE_UNAVAILABLE.into_response();
        }
        role
    };
    let started = Instant::now();
    let method = request.method().as_str().to_owned();
    let route = request.uri().path().to_owned();
    request.extensions_mut().insert(role);
    let response = next.run(request).await;
    if let Some(metrics) = &state.otlp {
        let role_name = if role == AccessRole::Admin { "admin" } else { "reader" };
        metrics.requests.add(1, &[
            KeyValue::new("http.request.method", method),
            KeyValue::new("http.route", route),
            KeyValue::new("aevdb.auth.role", role_name),
        ]);
        metrics.request_duration_ms.record(started.elapsed().as_millis() as u64, &[]);
    }
    response
}

fn allow_request(bucket: &mut VecDeque<Instant>, now: Instant) -> bool {
    while bucket.front().is_some_and(|time| now.duration_since(*time) >= RATE_LIMIT_WINDOW) {
        bucket.pop_front();
    }
    if bucket.len() >= RATE_LIMIT_REQUESTS { return false; }
    bucket.push_back(now);
    true
}

async fn health(State(state): State<AppState>) -> Result<Json<JsonValue>, (StatusCode, String)> {
    let database = state.database.lock().map_err(|_| (StatusCode::SERVICE_UNAVAILABLE, "database lock poisoned".to_owned()))?;
    let stats = database.stats().map_err(|e| (StatusCode::SERVICE_UNAVAILABLE, e.to_string()))?;
    if !stats.healthy { return Err((StatusCode::SERVICE_UNAVAILABLE, "database is unhealthy".to_owned())); }
    Ok(Json(json!({"status": "ok", "mode": "embedded"})))
}

async fn stats(State(state): State<AppState>) -> Result<Json<JsonValue>, (StatusCode, String)> {
    let database = state.database.lock().map_err(|_| (StatusCode::SERVICE_UNAVAILABLE, "database lock poisoned".to_owned()))?;
    let stats = database.stats().map_err(|e| (StatusCode::SERVICE_UNAVAILABLE, e.to_string()))?;
    Ok(Json(json!({
        "node_count": stats.node_count, "edge_count": stats.edge_count,
        "property_index_count": stats.property_index_count, "wal_bytes": stats.wal_bytes,
        "next_wal_sequence": stats.next_wal_sequence, "healthy": stats.healthy,
        "recovered_wal_records": stats.recovered_wal_records,
        "committed_wal_records": stats.committed_wal_records,
        "checkpoint_count": stats.checkpoint_count, "backup_count": stats.backup_count
    })))
}

/// Prometheus text exposition endpoint.
async fn metrics(State(state): State<AppState>) -> Result<([(&'static str, &'static str); 1], String), (StatusCode, String)> {
    let database = state.database.lock().map_err(|_| (StatusCode::SERVICE_UNAVAILABLE, "database lock poisoned".to_owned()))?;
    let s = database.stats().map_err(|e| (StatusCode::SERVICE_UNAVAILABLE, e.to_string()))?;
    let body = format!(
        "# HELP aevdb_nodes_total Current graph node count.\n# TYPE aevdb_nodes_total gauge\naevdb_nodes_total {}\n# HELP aevdb_edges_total Current graph edge count.\n# TYPE aevdb_edges_total gauge\naevdb_edges_total {}\n# HELP aevdb_property_indexes Current property index count.\n# TYPE aevdb_property_indexes gauge\naevdb_property_indexes {}\n# HELP aevdb_wal_bytes Current WAL size in bytes.\n# TYPE aevdb_wal_bytes gauge\naevdb_wal_bytes {}\n# HELP aevdb_wal_records_committed Committed WAL records in this process.\n# TYPE aevdb_wal_records_committed counter\naevdb_wal_records_committed {}\n# HELP aevdb_healthy Database health state.\n# TYPE aevdb_healthy gauge\naevdb_healthy {}\n",
        s.node_count, s.edge_count, s.property_index_count, s.wal_bytes,
        s.committed_wal_records, u8::from(s.healthy));
    Ok(([("content-type", "text/plain; version=0.0.4; charset=utf-8")], body))
}

async fn query(State(state): State<AppState>, Json(request): Json<QueryRequest>) -> Result<Json<JsonValue>, (StatusCode, String)> {
    if request.query.len() > 16 * 1024 { return Err((StatusCode::PAYLOAD_TOO_LARGE, "query text is too large".to_owned())); }
    let database = Arc::clone(&state.database);
    let rows = tokio::task::spawn_blocking(move || {
        let db = database.lock().map_err(|_| "database lock poisoned".to_owned())?;
        db.execute_aevql_rows(&request.query).map_err(|e| e.to_string())
    }).await.map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?
        .map_err(|e| (StatusCode::BAD_REQUEST, e))?;
    let results: Vec<JsonValue> = rows.iter().map(row_to_json).collect();
    let count = results.len();
    Ok(Json(json!({"results": results, "count": count})))
}

async fn admin_checkpoint(State(state): State<AppState>, Extension(role): Extension<AccessRole>) -> Result<Json<JsonValue>, (StatusCode, String)> {
    if role != AccessRole::Admin { return Err((StatusCode::FORBIDDEN, "administrator token required".to_owned())); }
    let mut database = state.database.lock().map_err(|_| (StatusCode::SERVICE_UNAVAILABLE, "database lock poisoned".to_owned()))?;
    database.checkpoint().map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
    Ok(Json(json!({"status": "checkpoint_completed"})))
}

async fn rotate_read_token(State(state): State<AppState>, Extension(role): Extension<AccessRole>) -> Result<Json<JsonValue>, (StatusCode, String)> {
    if role != AccessRole::Admin { return Err((StatusCode::FORBIDDEN, "administrator token required".to_owned())); }
    let mut bytes = [0u8; 32];
    rand::rngs::OsRng.fill_bytes(&mut bytes);
    let new_token = hex(&bytes);
    let new_hash = token_hash(&new_token);
    let mut security = state.security.lock().map_err(|_| (StatusCode::SERVICE_UNAVAILABLE, "security state lock poisoned".to_owned()))?;
    persist_token_hash(&state.read_token_hash_path, &new_hash)
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
    security.read_token_hash = new_hash;
    let audit = json!({"timestamp_unix_ms": now_ms(), "event": "read_token_rotated", "role": "admin"});
    write_audit(&mut security.audit_file, &audit).map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
    Ok(Json(json!({"read_token": new_token, "warning": "Store this token securely. It is shown only once."})))
}

fn row_to_json(row: &AevQlRow) -> JsonValue {
    let nodes: Map<String, JsonValue> = row.nodes.iter().map(|(alias, node)| (alias.clone(), node_to_json(node))).collect();
    let values: Map<String, JsonValue> = row.values.iter().map(|(field, value)| (field.clone(), value_to_json(value))).collect();
    json!({"nodes": nodes, "values": values})
}
fn node_to_json(node: &NodeRecord) -> JsonValue {
    let properties: Map<String, JsonValue> = node.properties().iter().map(|(key, value)| (key.clone(), value_to_json(value))).collect();
    json!({"id": node.id().0, "labels": node.labels(), "properties": properties})
}
fn value_to_json(value: &Value) -> JsonValue {
    match value {
        Value::Null => JsonValue::Null, Value::Bool(v) => JsonValue::Bool(*v), Value::Int(v) => json!(v),
        Value::Float(v) => serde_json::Number::from_f64(*v).map(JsonValue::Number).unwrap_or(JsonValue::Null),
        Value::String(v) => JsonValue::String(v.clone()),
        Value::Bytes(v) => JsonValue::Array(v.iter().map(|b| JsonValue::from(*b)).collect()),
        Value::Array(v) => JsonValue::Array(v.iter().map(value_to_json).collect()),
        Value::Object(v) => JsonValue::Object(v.iter().map(|(k, v)| (k.clone(), value_to_json(v))).collect()),
    }
}

fn validate_token(token: &str) -> Result<(), &'static str> {
    if token.len() < 32 { Err("API tokens must contain at least 32 bytes") } else { Ok(()) }
}
fn token_hash(token: &str) -> [u8; 32] { Sha256::digest(token.as_bytes()).into() }
fn constant_time_equal(left: &[u8], right: &[u8]) -> bool {
    let mut diff = left.len() ^ right.len();
    for index in 0..left.len().max(right.len()) {
        diff |= (left.get(index).copied().unwrap_or(0) ^ right.get(index).copied().unwrap_or(0)) as usize;
    }
    diff == 0
}
fn hex(bytes: &[u8]) -> String {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    let mut output = String::with_capacity(bytes.len() * 2);
    for byte in bytes { output.push(DIGITS[(byte >> 4) as usize] as char); output.push(DIGITS[(byte & 0x0f) as usize] as char); }
    output
}
const TOKEN_SLOT_BYTES: usize = 44;
const TOKEN_FILE_BYTES: u64 = (TOKEN_SLOT_BYTES * 2) as u64;

fn decode_token_slot(bytes: &[u8]) -> Option<(u64, [u8; 32])> {
    if bytes.len() != TOKEN_SLOT_BYTES { return None; }
    let generation = u64::from_le_bytes(bytes[0..8].try_into().ok()?);
    if generation == 0 { return None; }
    let hash: [u8; 32] = bytes[8..40].try_into().ok()?;
    let checksum_input = [&bytes[0..8], &bytes[8..40]].concat();
    let checksum = Sha256::digest(&checksum_input);
    if bytes[40..44] != checksum[..4] { return None; }
    Some((generation, hash))
}

fn encode_token_slot(generation: u64, hash: &[u8; 32]) -> [u8; TOKEN_SLOT_BYTES] {
    let mut slot = [0u8; TOKEN_SLOT_BYTES];
    slot[0..8].copy_from_slice(&generation.to_le_bytes());
    slot[8..40].copy_from_slice(hash);
    let checksum = Sha256::digest([&slot[0..8], &slot[8..40]].concat());
    slot[40..44].copy_from_slice(&checksum[..4]);
    slot
}

type TokenHashSlot = Option<(u64, [u8; 32])>;

fn read_token_slots(file: &mut File) -> io::Result<[TokenHashSlot; 2]> {
    let mut bytes = [0u8; TOKEN_FILE_BYTES as usize];
    file.seek(SeekFrom::Start(0))?;
    file.read_exact(&mut bytes)?;
    Ok([
        decode_token_slot(&bytes[..TOKEN_SLOT_BYTES]),
        decode_token_slot(&bytes[TOKEN_SLOT_BYTES..]),
    ])
}

fn load_or_create_token_hash(path: &Path, initial_token: &str) -> io::Result<[u8; 32]> {
    if !path.exists() {
        if let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) { fs::create_dir_all(parent)?; }
        let mut options = OpenOptions::new();
        options.create_new(true).read(true).write(true);
        #[cfg(unix)] { use std::os::unix::fs::OpenOptionsExt; options.mode(0o600); }
        let mut file = options.open(path)?;
        file.set_len(TOKEN_FILE_BYTES)?;
        file.write_all(&encode_token_slot(1, &token_hash(initial_token)))?;
        file.sync_all()?;
        sync_parent_directory(path)?;
    }
    let mut file = OpenOptions::new().read(true).write(true).open(path)?;
    if file.metadata()?.len() != TOKEN_FILE_BYTES {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "reader token hash file has an invalid length"));
    }
    let slots = read_token_slots(&mut file)?;
    slots.into_iter().flatten().max_by_key(|(generation, _)| *generation)
        .map(|(_, hash)| hash)
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "reader token hash file has no valid slot"))
}

fn persist_token_hash(path: &Path, hash: &[u8; 32]) -> io::Result<()> {
    if !path.exists() {
        if let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) { fs::create_dir_all(parent)?; }
        let mut options = OpenOptions::new();
        options.create_new(true).read(true).write(true);
        #[cfg(unix)] { use std::os::unix::fs::OpenOptionsExt; options.mode(0o600); }
        let mut file = options.open(path)?;
        file.set_len(TOKEN_FILE_BYTES)?;
        file.write_all(&encode_token_slot(1, hash))?;
        file.sync_all()?;
        return sync_parent_directory(path);
    }
    let mut file = OpenOptions::new().read(true).write(true).open(path)?;
    if file.metadata()?.len() != TOKEN_FILE_BYTES {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "reader token hash file has an invalid length"));
    }
    let slots = read_token_slots(&mut file)?;
    let active = slots.iter().enumerate().filter_map(|(index, slot)| (*slot).map(|(generation, hash)| (index, generation, hash)))
        .max_by_key(|(_, generation, _)| *generation)
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "reader token hash file has no valid slot"))?;
    let next_generation = active.1.checked_add(1)
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "reader token generation exhausted"))?;
    let target_slot = 1 - active.0;
    file.seek(SeekFrom::Start((target_slot * TOKEN_SLOT_BYTES) as u64))?;
    file.write_all(&encode_token_slot(next_generation, hash))?;
    file.sync_all()
}


fn sync_parent_directory(path: &Path) -> io::Result<()> {
    #[cfg(unix)]
    {
        if let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) {
            File::open(parent)?.sync_all()?;
        }
    }
    #[cfg(not(unix))]
    {
        let _ = path;
    }
    Ok(())
}

fn open_private_append(path: &Path) -> io::Result<File> {
    let mut options = OpenOptions::new(); options.create(true).append(true);
    #[cfg(unix)] { use std::os::unix::fs::OpenOptionsExt; options.mode(0o600); }
    options.open(path)
}
fn write_audit(file: &mut File, value: &JsonValue) -> io::Result<()> {
    serde_json::to_writer(&mut *file, value)?;
    file.write_all(b"\n")?;
    file.sync_data()
}
fn now_ms() -> u128 {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_millis()
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn authorization_comparison_is_exact_for_different_lengths() {
        assert!(constant_time_equal(b"secret", b"secret"));
        assert!(!constant_time_equal(b"secret", b"Secret"));
        assert!(!constant_time_equal(b"short", b"longer"));
        assert!(!constant_time_equal(b"token", &[0; 261]));
    }
    #[test]
    fn rate_limiter_enforces_window_and_recovers_after_expiry() {
        let now = Instant::now();
        let mut bucket = VecDeque::new();
        for _ in 0..RATE_LIMIT_REQUESTS { assert!(allow_request(&mut bucket, now)); }
        assert!(!allow_request(&mut bucket, now));
        assert!(allow_request(&mut bucket, now + RATE_LIMIT_WINDOW));
    }
    #[test]
    fn token_hash_file_round_trips_and_rotates() {
        let path = std::env::temp_dir().join(format!("aevdb-token-{}-{}.hash", std::process::id(), now_ms()));
        let first = token_hash("initial-read-token-value-that-is-long-enough");
        persist_token_hash(&path, &first).unwrap();
        assert_eq!(load_or_create_token_hash(&path, "ignored").unwrap(), first);
        let second = token_hash("rotated-read-token-value-that-is-long-enough");
        persist_token_hash(&path, &second).unwrap();
        assert_eq!(load_or_create_token_hash(&path, "ignored").unwrap(), second);
        let mut file = OpenOptions::new().read(true).write(true).open(&path).unwrap();
        file.seek(SeekFrom::Start(TOKEN_SLOT_BYTES as u64 + 12)).unwrap();
        file.write_all(&[0xff]).unwrap();
        file.sync_all().unwrap();
        assert_eq!(load_or_create_token_hash(&path, "ignored").unwrap(), first);
        let _ = fs::remove_file(path);
    }

    #[tokio::test]
    async fn reader_token_cannot_call_admin_checkpoint() {
        use axum::body::Body;
        use http_body_util::BodyExt;
        use tower::ServiceExt;

        let dir = std::env::temp_dir().join(format!("aevdb-http-test-{}-{}", std::process::id(), now_ms()));
        fs::create_dir_all(&dir).unwrap();
        let database = Database::open(dir.join("db.wal")).unwrap();
        let audit_file = open_private_append(&dir.join("audit.jsonl")).unwrap();
        let state = AppState {
            database: Arc::new(Mutex::new(database)),
            admin_token: Arc::from("admin-token-that-is-at-least-32-bytes-long"),
            security: Arc::new(Mutex::new(SecurityState {
                read_token_hash: token_hash("reader-token-that-is-at-least-32-bytes"),
                requests: HashMap::new(),
                audit_file,
            })),
            read_token_hash_path: Arc::new(dir.join("reader.sha256")),
            otlp: None,
        };
        let app = build_app(state);
        let response = app.clone().oneshot(
            axum::http::Request::builder()
                .method("POST").uri("/v1/admin/checkpoint")
                .header(header::AUTHORIZATION, "Bearer reader-token-that-is-at-least-32-bytes")
                .body(Body::empty()).unwrap()
        ).await.unwrap();
        assert_eq!(response.status(), StatusCode::FORBIDDEN);

        let response = app.clone().oneshot(
            axum::http::Request::builder()
                .method("POST").uri("/v1/admin/checkpoint")
                .header(header::AUTHORIZATION, "Bearer admin-token-that-is-at-least-32-bytes-long")
                .body(Body::empty()).unwrap()
        ).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);

        let metrics_response = app.clone().oneshot(
            axum::http::Request::builder()
                .uri("/metrics")
                .header(header::AUTHORIZATION, "Bearer reader-token-that-is-at-least-32-bytes")
                .body(Body::empty()).unwrap()
        ).await.unwrap();
        assert_eq!(metrics_response.status(), StatusCode::OK);
        let metrics_body = metrics_response.into_body().collect().await.unwrap().to_bytes();
        assert!(String::from_utf8(metrics_body.to_vec()).unwrap().contains("aevdb_nodes_total"));

        let response = app.clone().oneshot(
            axum::http::Request::builder()
                .method("POST").uri("/v1/admin/rotate-read-token")
                .header(header::AUTHORIZATION, "Bearer admin-token-that-is-at-least-32-bytes-long")
                .body(Body::empty()).unwrap()
        ).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let body = response.into_body().collect().await.unwrap().to_bytes();
        let payload: JsonValue = serde_json::from_slice(&body).unwrap();
        let rotated = payload["read_token"].as_str().unwrap();
        assert_eq!(
            load_or_create_token_hash(&dir.join("reader.sha256"), "ignored").unwrap(),
            token_hash(rotated)
        );

        let response = app.clone().oneshot(
            axum::http::Request::builder()
                .uri("/v1/health")
                .header(header::AUTHORIZATION, "Bearer reader-token-that-is-at-least-32-bytes")
                .body(Body::empty()).unwrap()
        ).await.unwrap();
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);

        let response = app.oneshot(
            axum::http::Request::builder()
                .uri("/v1/health")
                .header(header::AUTHORIZATION, format!("Bearer {rotated}"))
                .body(Body::empty()).unwrap()
        ).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let _ = fs::remove_dir_all(dir);
    }
}

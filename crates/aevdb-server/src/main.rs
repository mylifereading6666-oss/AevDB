use axum::{
    Json, Router,
    extract::{Request, State},
    http::{StatusCode, header},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use aevdb::{AevQlRow, Database, DatabaseConfig, NodeRecord, Value};
use serde::Deserialize;
use serde_json::{Map, Value as JsonValue, json};
use std::env;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tower_http::timeout::TimeoutLayer;

#[derive(Clone)]
struct AppState {
    database: Arc<Mutex<Database>>,
    token: Arc<str>,
}

#[derive(Deserialize)]
struct QueryRequest {
    query: String,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let token = env::var("AEVDB_SERVER_TOKEN")
        .map_err(|_| "AEVDB_SERVER_TOKEN is required; use a randomly generated secret")?;
    if token.len() < 32 {
        return Err("AEVDB_SERVER_TOKEN must contain at least 32 bytes".into());
    }

    let database_path = env::var("AEVDB_PATH").unwrap_or_else(|_| "./data/aevdb.wal".to_owned());
    let bind: SocketAddr = env::var("AEVDB_BIND")
        .unwrap_or_else(|_| "127.0.0.1:8787".to_owned())
        .parse()?;
    let database = Database::open_with_config(database_path, DatabaseConfig::default())?;
    let state = AppState {
        database: Arc::new(Mutex::new(database)),
        token: Arc::from(token),
    };

    let app = Router::new()
        .route("/v1/health", get(health))
        .route("/v1/stats", get(stats))
        .route("/metrics", get(metrics))
        .route("/v1/query", post(query))
        .layer(TimeoutLayer::with_status_code(
            StatusCode::REQUEST_TIMEOUT,
            Duration::from_secs(15),
        ))
        .layer(axum::extract::DefaultBodyLimit::max(64 * 1024))
        .route_layer(middleware::from_fn_with_state(state.clone(), authenticate))
        .with_state(state);

    let listener = tokio::net::TcpListener::bind(bind).await?;
    println!("AevDB optional HTTP API listening on {bind}");
    println!("Use a TLS-terminating reverse proxy before exposing this listener publicly.");
    axum::serve(listener, app)
        .with_graceful_shutdown(async {
            let _ = tokio::signal::ctrl_c().await;
        })
        .await?;
    Ok(())
}

async fn authenticate(
    State(state): State<AppState>,
    request: Request,
    next: Next,
) -> Response {
    let supplied = request
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .unwrap_or_default();
    let expected = format!("Bearer {}", state.token);
    if !constant_time_equal(supplied.as_bytes(), expected.as_bytes()) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    next.run(request).await
}

fn constant_time_equal(left: &[u8], right: &[u8]) -> bool {
    let mut difference = left.len() ^ right.len();
    let length = left.len().max(right.len());
    for index in 0..length {
        difference |= (left.get(index).copied().unwrap_or(0)
            ^ right.get(index).copied().unwrap_or(0)) as usize;
    }
    difference == 0
}

async fn health(State(state): State<AppState>) -> Result<Json<JsonValue>, (StatusCode, String)> {
    let database = state
        .database
        .lock()
        .map_err(|_| (StatusCode::SERVICE_UNAVAILABLE, "database lock poisoned".to_owned()))?;
    let stats = database
        .stats()
        .map_err(|error| (StatusCode::SERVICE_UNAVAILABLE, error.to_string()))?;
    if !stats.healthy {
        return Err((StatusCode::SERVICE_UNAVAILABLE, "database is unhealthy".to_owned()));
    }
    Ok(Json(json!({"status": "ok", "mode": "embedded"})))
}

async fn stats(State(state): State<AppState>) -> Result<Json<JsonValue>, (StatusCode, String)> {
    let database = state
        .database
        .lock()
        .map_err(|_| (StatusCode::SERVICE_UNAVAILABLE, "database lock poisoned".to_owned()))?;
    let stats = database
        .stats()
        .map_err(|error| (StatusCode::SERVICE_UNAVAILABLE, error.to_string()))?;
    Ok(Json(json!({
        "node_count": stats.node_count,
        "edge_count": stats.edge_count,
        "property_index_count": stats.property_index_count,
        "wal_bytes": stats.wal_bytes,
        "next_wal_sequence": stats.next_wal_sequence,
        "healthy": stats.healthy,
        "recovered_wal_records": stats.recovered_wal_records,
        "committed_wal_records": stats.committed_wal_records,
        "checkpoint_count": stats.checkpoint_count,
        "backup_count": stats.backup_count
    })))
}

/// Prometheus text exposition endpoint.
async fn metrics(
    State(state): State<AppState>,
) -> Result<([(&'static str, &'static str); 1], String), (StatusCode, String)> {
    let database = state
        .database
        .lock()
        .map_err(|_| (StatusCode::SERVICE_UNAVAILABLE, "database lock poisoned".to_owned()))?;
    let stats = database
        .stats()
        .map_err(|error| (StatusCode::SERVICE_UNAVAILABLE, error.to_string()))?;
    let body = format!(
        "# HELP aevdb_nodes_total Current graph node count.\n# TYPE aevdb_nodes_total gauge\naevdb_nodes_total {}\n# HELP aevdb_edges_total Current graph edge count.\n# TYPE aevdb_edges_total gauge\naevdb_edges_total {}\n# HELP aevdb_property_indexes Current property index count.\n# TYPE aevdb_property_indexes gauge\naevdb_property_indexes {}\n# HELP aevdb_wal_bytes Current WAL file size in bytes.\n# TYPE aevdb_wal_bytes gauge\naevdb_wal_bytes {}\n# HELP aevdb_wal_next_sequence Next WAL sequence number.\n# TYPE aevdb_wal_next_sequence gauge\naevdb_wal_next_sequence {}\n# HELP aevdb_wal_records_recovered WAL records replayed at startup.\n# TYPE aevdb_wal_records_recovered counter\naevdb_wal_records_recovered {}\n# HELP aevdb_wal_records_committed WAL records committed by this process.\n# TYPE aevdb_wal_records_committed counter\naevdb_wal_records_committed {}\n# HELP aevdb_checkpoints_total Checkpoints completed by this process.\n# TYPE aevdb_checkpoints_total counter\naevdb_checkpoints_total {}\n# HELP aevdb_backups_total Backups completed by this process.\n# TYPE aevdb_backups_total counter\naevdb_backups_total {}\n# HELP aevdb_healthy Whether the database is healthy (1=true, 0=false).\n# TYPE aevdb_healthy gauge\naevdb_healthy {}\n",
        stats.node_count,
        stats.edge_count,
        stats.property_index_count,
        stats.wal_bytes,
        stats.next_wal_sequence,
        stats.recovered_wal_records,
        stats.committed_wal_records,
        stats.checkpoint_count,
        stats.backup_count,
        u8::from(stats.healthy),
    );
    Ok(([("content-type", "text/plain; version=0.0.4; charset=utf-8")], body))
}

async fn query(
    State(state): State<AppState>,
    Json(request): Json<QueryRequest>,
) -> Result<Json<JsonValue>, (StatusCode, String)> {
    if request.query.len() > 16 * 1024 {
        return Err((StatusCode::PAYLOAD_TOO_LARGE, "query text is too large".to_owned()));
    }
    let database = Arc::clone(&state.database);
    let rows = tokio::task::spawn_blocking(move || {
        let database = database
            .lock()
            .map_err(|_| "database lock poisoned".to_owned())?;
        database
            .execute_aevql_rows(&request.query)
            .map_err(|error| error.to_string())
    })
    .await
    .map_err(|error| (StatusCode::INTERNAL_SERVER_ERROR, error.to_string()))?
    .map_err(|error| (StatusCode::BAD_REQUEST, error))?;

    let results: Vec<JsonValue> = rows.iter().map(row_to_json).collect();
    let count = results.len();
    Ok(Json(json!({"results": results, "count": count})))
}

fn row_to_json(row: &AevQlRow) -> JsonValue {
    let nodes: Map<String, JsonValue> = row.nodes
        .iter()
        .map(|(alias, node)| (alias.clone(), node_to_json(node)))
        .collect();
    let values: Map<String, JsonValue> = row.values
        .iter()
        .map(|(field, value)| (field.clone(), value_to_json(value)))
        .collect();
    json!({"nodes": nodes, "values": values})
}

fn node_to_json(node: &NodeRecord) -> JsonValue {
    let properties: Map<String, JsonValue> = node
        .properties()
        .iter()
        .map(|(key, value)| (key.clone(), value_to_json(value)))
        .collect();
    json!({
        "id": node.id().0,
        "labels": node.labels(),
        "properties": properties
    })
}

fn value_to_json(value: &Value) -> JsonValue {
    match value {
        Value::Null => JsonValue::Null,
        Value::Bool(value) => JsonValue::Bool(*value),
        Value::Int(value) => json!(value),
        Value::Float(value) => serde_json::Number::from_f64(*value)
            .map(JsonValue::Number)
            .unwrap_or(JsonValue::Null),
        Value::String(value) => JsonValue::String(value.clone()),
        Value::Bytes(value) => JsonValue::Array(
            value.iter().map(|byte| JsonValue::from(*byte)).collect(),
        ),
        Value::Array(values) => JsonValue::Array(values.iter().map(value_to_json).collect()),
        Value::Object(values) => JsonValue::Object(
            values
                .iter()
                .map(|(key, value)| (key.clone(), value_to_json(value)))
                .collect(),
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn authorization_comparison_accepts_only_exact_bytes() {
        assert!(constant_time_equal(b"Bearer secret", b"Bearer secret"));
        assert!(!constant_time_equal(b"Bearer secret", b"Bearer Secret"));
        assert!(!constant_time_equal(b"short", b"longer"));
        let mut extended = vec![0; 261];
        extended[..5].copy_from_slice(b"token");
        assert!(!constant_time_equal(b"token", &extended));
    }
}

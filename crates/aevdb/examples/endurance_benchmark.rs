use aevdb::{Database, DatabaseConfig, EdgeId, EdgeRecord, NodeId, NodeRecord, Properties, Value};
use std::collections::BTreeMap;
use std::env;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let nodes = env::args().nth(1).map(|v| v.parse::<usize>()).transpose()?.unwrap_or(100_000).clamp(1_000, 1_000_000);
    let duration_secs = env::args().nth(2).map(|v| v.parse::<u64>()).transpose()?.unwrap_or(300).clamp(1, 86_400);
    let nonce = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos();
    let path = env::temp_dir().join(format!("aevdb-stress-{}-{nonce}.wal", std::process::id()));
    let config = DatabaseConfig { max_batch_operations: nodes.saturating_mul(2), ..DatabaseConfig::default() };
    let mut db = Database::open_with_config(&path, config)?;
    db.create_property_index("ordinal")?;

    let started = Instant::now();
    db.write_batch(|graph| {
        for ordinal in 0..nodes {
            let mut properties = BTreeMap::new();
            properties.insert("ordinal".to_owned(), Value::Int(ordinal as i64));
            graph.insert_node(NodeRecord::new(NodeId(ordinal as u64 + 1), vec!["StressNode".to_owned()], properties).expect("valid stress node"))?;
        }
        for ordinal in 0..nodes.saturating_sub(1) {
            graph.insert_edge(EdgeRecord::new(EdgeId(ordinal as u64 + 1), NodeId(ordinal as u64 + 1), NodeId(ordinal as u64 + 2), "NEXT", Properties::new()).expect("valid stress edge"))?;
        }
        Ok(())
    })?;
    let initial_write = started.elapsed();

    let endurance_started = Instant::now();
    let mut extra = 0usize;
    let mut next_checkpoint = Instant::now() + Duration::from_secs(30);
    while endurance_started.elapsed() < Duration::from_secs(duration_secs) {
        let id = nodes as u64 + extra as u64 + 1;
        let mut properties = BTreeMap::new();
        properties.insert("ordinal".to_owned(), Value::Int(id as i64 - 1));
        db.insert_node(NodeRecord::new(NodeId(id), vec!["StressNode".to_owned()], properties)?)?;
        db.insert_edge(EdgeRecord::new(EdgeId(id - 1), NodeId(id - 1), NodeId(id), "NEXT", Properties::new())?)?;
        let found = db.find_nodes_by_property("ordinal", &Value::Int(id as i64 - 1))?;
        if found.len() != 1 { return Err("indexed lookup consistency check failed".into()); }
        extra += 1;
        if Instant::now() >= next_checkpoint {
            db.checkpoint()?;
            next_checkpoint = Instant::now() + Duration::from_secs(30);
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    let expected_nodes = nodes + extra;
    let expected_edges = expected_nodes.saturating_sub(1);
    let before_close = db.stats()?;
    db.close()?;

    let reopen_started = Instant::now();
    let reopened = Database::open(&path)?;
    let reopen_elapsed = reopen_started.elapsed();
    if reopened.node_count() != expected_nodes || reopened.edge_count() != expected_edges {
        return Err(format!("reopen mismatch: expected {expected_nodes} nodes/{expected_edges} edges, got {}/{}", reopened.node_count(), reopened.edge_count()).into());
    }

    println!("AevDB endurance and scale workload");
    println!("Initial graph: {nodes} nodes, {} edges", nodes - 1);
    println!("Initial batch: {initial_write:?}");
    println!("Endurance duration: {} seconds", endurance_started.elapsed().as_secs());
    println!("Additional node/edge pairs: {extra}");
    println!("Total graph after reopen: {} nodes, {} edges", reopened.node_count(), reopened.edge_count());
    println!("WAL bytes before close: {}", before_close.wal_bytes);
    println!("Reopen validation: {reopen_elapsed:?} (passed)");

    drop(reopened);
    let _ = std::fs::remove_file(&path);
    let mut lock = path.as_os_str().to_os_string();
    lock.push(".lock");
    let _ = std::fs::remove_file(std::path::PathBuf::from(lock));
    Ok(())
}

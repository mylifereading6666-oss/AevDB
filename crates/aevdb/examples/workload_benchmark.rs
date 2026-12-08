use aevdb::{Database, DatabaseConfig, EdgeId, EdgeRecord, NodeId, NodeRecord, Properties, Value};
use std::collections::BTreeMap;
use std::env;
use std::time::{Instant, SystemTime, UNIX_EPOCH};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let requested = env::args()
        .nth(1)
        .map(|value| value.parse::<usize>())
        .transpose()?
        .unwrap_or(10_000);
    let count = requested.clamp(2, 49_999);
    let nonce = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos();
    let path = env::temp_dir().join(format!(
        "aevdb-benchmark-{}-{nonce}.wal",
        std::process::id()
    ));

    let config = DatabaseConfig {
        max_batch_operations: count * 2,
        ..DatabaseConfig::default()
    };
    let mut db = Database::open_with_config(&path, config)?;
    db.create_property_index("ordinal")?;

    let write_started = Instant::now();
    db.write_batch(|graph| {
        for ordinal in 0..count {
            let mut properties = BTreeMap::new();
            properties.insert("ordinal".to_owned(), Value::Int(ordinal as i64));
            graph.insert_node(NodeRecord::new(
                NodeId(ordinal as u64 + 1),
                vec!["BenchmarkNode".to_owned()],
                properties,
            )
            .expect("benchmark node is valid"))?;
        }
        for ordinal in 0..(count - 1) {
            graph.insert_edge(EdgeRecord::new(
                EdgeId(ordinal as u64 + 1),
                NodeId(ordinal as u64 + 1),
                NodeId(ordinal as u64 + 2),
                "NEXT",
                Properties::new(),
            )
            .expect("benchmark edge is valid"))?;
        }
        Ok(())
    })?;
    let write_elapsed = write_started.elapsed();

    let lookup_started = Instant::now();
    let matches = db.find_nodes_by_property("ordinal", &Value::Int((count / 2) as i64))?;
    let lookup_elapsed = lookup_started.elapsed();
    let match_count = match_count;
    drop(matches);

    let traversal_started = Instant::now();
    let visits = db.traverse(
        NodeId(1),
        aevdb::Direction::Outgoing,
        Some("NEXT"),
        count.min(128),
    )?;
    let traversal_elapsed = traversal_started.elapsed();
    let visit_count = visit_count;
    drop(visits);

    let checkpoint_started = Instant::now();
    db.checkpoint()?;
    let checkpoint_elapsed = checkpoint_started.elapsed();
    let before_close = db.stats()?;
    db.close()?;

    let reopen_started = Instant::now();
    let reopened = Database::open(&path)?;
    let reopen_elapsed = reopen_started.elapsed();
    assert_eq!(reopened.node_count(), count);
    assert_eq!(reopened.edge_count(), count - 1);

    println!("AevDB repeatable embedded workload");
    println!("Nodes: {count}; edges: {}", count - 1);
    println!("Batch write: {write_elapsed:?}");
    println!("Indexed exact lookup: {lookup_elapsed:?} ({} result)", matches.len());
    println!("Bounded traversal: {traversal_elapsed:?} ({} visits)", visits.len());
    println!("Checkpoint: {checkpoint_elapsed:?}");
    println!("Reopen and replay: {reopen_elapsed:?}");
    println!("WAL bytes before checkpoint: {}", before_close.wal_bytes);
    println!("Verified after reopen: {} nodes, {} edges", reopened.node_count(), reopened.edge_count());

    drop(reopened);
    let _ = std::fs::remove_file(&path);
    let mut lock_path = path.as_os_str().to_os_string();
    lock_path.push(".lock");
    let _ = std::fs::remove_file(std::path::PathBuf::from(lock_path));
    Ok(())
}

use aevdb_cluster::{AevDbClusterNode, ClusterConfig, ClusterMember, GraphMutation};
use aevdb_core::{NodeId, NodeRecord, Properties};
use std::collections::BTreeSet;
use std::error::Error;
use std::io::{self, Write};
use std::path::PathBuf;
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, BufReader};

fn config(addresses: &[String]) -> ClusterConfig {
    ClusterConfig {
        local_node_id: 1,
        members: addresses.iter().enumerate().map(|(i, address)| ClusterMember {
            id: i as u64 + 1,
            raft_address: address.clone(),
        }).collect(),
        heartbeat_interval_ms: 250,
        election_timeout_min_ms: 1_000,
        election_timeout_max_ms: 2_000,
        max_command_bytes: 1024 * 1024,
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let args = std::env::args().skip(1).collect::<Vec<_>>();
    if args.len() != 5 {
        return Err("expected: NODE_ID ADDRESSES DATA_DIR BOOTSTRAP PEER_KEY_HEX".into());
    }
    let node_id: u64 = args[0].parse()?;
    let addresses = args[1].split(',').map(str::to_owned).collect::<Vec<_>>();
    let data_dir = PathBuf::from(&args[2]);
    let bootstrap = args[3] == "true";
    let key = hex_decode(&args[4])?;
    if addresses.len() != 3 {
        return Err("process test requires exactly three initial voters".into());
    }
    std::fs::create_dir_all(&data_dir)?;
    let cluster = config(&addresses);
    let node = AevDbClusterNode::open_for_node(
        &cluster,
        node_id,
        data_dir.join("raft.wal"),
        data_dir.join("state.wal"),
        key.clone(),
    ).await?;
    let peers = (1..=3).filter(|id| *id != node_id).collect::<BTreeSet<_>>();
    let server = node.peer_server(peers, key)?;
    let registry = server.peer_registry();
    let server_task = tokio::spawn(server.run(addresses[(node_id - 1) as usize].parse()?));
    if bootstrap {
        node.bootstrap(&cluster).await?;
    }
    println!("{}", serde_json::json!({"ready": true, "node_id": node_id}));
    io::stdout().flush()?;

    let stdin = BufReader::new(tokio::io::stdin());
    let mut lines = stdin.lines();
    while let Some(line) = lines.next_line().await? {
        let mut parts = line.split_whitespace();
        let action = parts.next().unwrap_or_default();
        let response = match action {
            "status" => {
                let count = node.read_graph_local()?.node_count();
                serde_json::json!({
                    "ok": true,
                    "node_id": node_id,
                    "leader": node.current_leader().or_else(|| (node.server_state() == openraft::ServerState::Leader).then_some(node_id)),
                    "state": format!("{:?}", node.server_state()),
                    "node_count": count
                })
            }
            "write" => {
                let id: u64 = parts.next().ok_or("write requires a node ID")?.parse()?;
                let record = NodeRecord::new(
                    NodeId(id),
                    vec!["MultiProcessValidation".to_owned()],
                    Properties::new(),
                )?;
                match node.write_graph([id as u8; 16], &GraphMutation::InsertNode { node: record }).await {
                    Ok(result) => serde_json::json!({"ok": true, "index": result.applied_log_index}),
                    Err(error) => serde_json::json!({"ok": false, "error": error.to_string()}),
                }
            }
            "snapshot" => match node.trigger_snapshot().await {
                Ok(()) => serde_json::json!({"ok": true}),
                Err(error) => serde_json::json!({"ok": false, "error": error.to_string()}),
            },
            "revoke" => {
                let id: u64 = parts.next().ok_or("revoke requires peer ID")?.parse()?;
                match registry.revoke(id) {
                    Ok(()) => serde_json::json!({"ok": true}),
                    Err(error) => serde_json::json!({"ok": false, "error": error.to_string()}),
                }
            }
            "allow" => {
                let id: u64 = parts.next().ok_or("allow requires peer ID")?.parse()?;
                match registry.allow(id) {
                    Ok(()) => serde_json::json!({"ok": true}),
                    Err(error) => serde_json::json!({"ok": false, "error": error.to_string()}),
                }
            }
            "recover" => match node.wait_for_recovery(Duration::from_secs(30)).await {
                Ok(()) => serde_json::json!({"ok": true}),
                Err(error) => serde_json::json!({"ok": false, "error": error.to_string()}),
            },
            "shutdown" => {
                let result = node.shutdown().await;
                server_task.abort();
                println!("{}", serde_json::json!({"ok": result.is_ok()}));
                io::stdout().flush()?;
                return result.map_err(Into::into);
            }
            _ => serde_json::json!({"ok": false, "error": "unknown command"}),
        };
        println!("{response}");
        io::stdout().flush()?;
    }
    server_task.abort();
    Ok(())
}

fn hex_decode(input: &str) -> Result<Vec<u8>, Box<dyn Error>> {
    if input.len() % 2 != 0 {
        return Err("peer key hex must have an even number of characters".into());
    }
    let bytes = (0..input.len()).step_by(2)
        .map(|i| u8::from_str_radix(&input[i..i + 2], 16))
        .collect::<Result<Vec<_>, _>>()?;
    Ok(bytes)
}

//! In-memory graph operations built on the AevDB core model.
//! This implementation is a functional first step; durable storage is separate work.

use aevdb_core::{EdgeId, EdgeRecord, NodeId, NodeRecord};
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fmt;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Direction {
    Outgoing,
    Incoming,
    Both,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TraversalVisit {
    pub node_id: NodeId,
    pub depth: usize,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GraphError {
    DuplicateNode(NodeId),
    DuplicateEdge(EdgeId),
    NodeNotFound(NodeId),
    EdgeNotFound(EdgeId),
    InvalidStartNode(NodeId),
}

impl fmt::Display for GraphError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::DuplicateNode(id) => write!(f, "node {} already exists", id.0),
            Self::DuplicateEdge(id) => write!(f, "edge {} already exists", id.0),
            Self::NodeNotFound(id) => write!(f, "node {} was not found", id.0),
            Self::EdgeNotFound(id) => write!(f, "edge {} was not found", id.0),
            Self::InvalidStartNode(id) => write!(f, "traversal start node {} was not found", id.0),
        }
    }
}

impl std::error::Error for GraphError {}

/// A deterministic in-memory property graph.
#[derive(Debug, Default, Clone)]
pub struct Graph {
    nodes: BTreeMap<NodeId, NodeRecord>,
    edges: BTreeMap<EdgeId, EdgeRecord>,
}

impl Graph {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn node_count(&self) -> usize {
        self.nodes.len()
    }

    pub fn edge_count(&self) -> usize {
        self.edges.len()
    }

    pub fn insert_node(&mut self, node: NodeRecord) -> Result<(), GraphError> {
        let id = node.id();
        match self.nodes.entry(id) {
            std::collections::btree_map::Entry::Vacant(entry) => {
                entry.insert(node);
                Ok(())
            }
            std::collections::btree_map::Entry::Occupied(_) => {
                Err(GraphError::DuplicateNode(id))
            }
        }
    }

    pub fn get_node(&self, id: NodeId) -> Option<&NodeRecord> {
        self.nodes.get(&id)
    }

    pub fn replace_node(&mut self, node: NodeRecord) -> Result<NodeRecord, GraphError> {
        let id = node.id();
        let Some(existing) = self.nodes.get_mut(&id) else {
            return Err(GraphError::NodeNotFound(id));
        };
        Ok(std::mem::replace(existing, node))
    }

    /// Removes a node and all incident edges atomically in memory.
    pub fn remove_node(&mut self, id: NodeId) -> Result<NodeRecord, GraphError> {
        let Some(node) = self.nodes.remove(&id) else {
            return Err(GraphError::NodeNotFound(id));
        };
        self.edges
            .retain(|_, edge| edge.source() != id && edge.target() != id);
        Ok(node)
    }

    pub fn insert_edge(&mut self, edge: EdgeRecord) -> Result<(), GraphError> {
        let id = edge.id();
        if !self.nodes.contains_key(&edge.source()) {
            return Err(GraphError::NodeNotFound(edge.source()));
        }
        if !self.nodes.contains_key(&edge.target()) {
            return Err(GraphError::NodeNotFound(edge.target()));
        }
        match self.edges.entry(id) {
            std::collections::btree_map::Entry::Vacant(entry) => {
                entry.insert(edge);
                Ok(())
            }
            std::collections::btree_map::Entry::Occupied(_) => {
                Err(GraphError::DuplicateEdge(id))
            }
        }
    }

    pub fn get_edge(&self, id: EdgeId) -> Option<&EdgeRecord> {
        self.edges.get(&id)
    }

    pub fn remove_edge(&mut self, id: EdgeId) -> Result<EdgeRecord, GraphError> {
        self.edges.remove(&id).ok_or(GraphError::EdgeNotFound(id))
    }

    pub fn edges_from(&self, node_id: NodeId) -> Result<Vec<&EdgeRecord>, GraphError> {
        if !self.nodes.contains_key(&node_id) {
            return Err(GraphError::NodeNotFound(node_id));
        }
        Ok(self.edges.values().filter(|edge| edge.source() == node_id).collect())
    }

    pub fn edges_to(&self, node_id: NodeId) -> Result<Vec<&EdgeRecord>, GraphError> {
        if !self.nodes.contains_key(&node_id) {
            return Err(GraphError::NodeNotFound(node_id));
        }
        Ok(self.edges.values().filter(|edge| edge.target() == node_id).collect())
    }

    /// Breadth-first traversal. Each node is returned at most once, at its shortest depth.
    /// A maximum depth of zero returns only the start node.
    pub fn traverse(
        &self,
        start: NodeId,
        direction: Direction,
        relationship: Option<&str>,
        max_depth: usize,
    ) -> Result<Vec<TraversalVisit>, GraphError> {
        if !self.nodes.contains_key(&start) {
            return Err(GraphError::InvalidStartNode(start));
        }

        let mut visited = BTreeSet::from([start]);
        let mut queue = VecDeque::from([(start, 0usize)]);
        let mut result = Vec::new();

        while let Some((current, depth)) = queue.pop_front() {
            result.push(TraversalVisit { node_id: current, depth });
            if depth == max_depth {
                continue;
            }

            for edge in self.edges.values() {
                if relationship.is_some_and(|kind| edge.relationship() != kind) {
                    continue;
                }

                let next = match direction {
                    Direction::Outgoing if edge.source() == current => Some(edge.target()),
                    Direction::Incoming if edge.target() == current => Some(edge.source()),
                    Direction::Both if edge.source() == current => Some(edge.target()),
                    Direction::Both if edge.target() == current => Some(edge.source()),
                    _ => None,
                };

                if let Some(next_id) = next {
                    if visited.insert(next_id) {
                        queue.push_back((next_id, depth + 1));
                    }
                }
            }
        }

        Ok(result)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use aevdb_core::{Properties, Value};

    fn node(id: u64) -> NodeRecord {
        NodeRecord::new(NodeId(id), Vec::<String>::new(), Properties::new())
            .expect("valid node")
    }

    fn edge(id: u64, source: u64, target: u64, kind: &str) -> EdgeRecord {
        EdgeRecord::new(EdgeId(id), NodeId(source), NodeId(target), kind, Properties::new())
            .expect("valid edge")
    }

    #[test]
    fn inserts_and_reads_nodes_and_edges() {
        let mut graph = Graph::new();
        graph.insert_node(node(1)).unwrap();
        graph.insert_node(node(2)).unwrap();
        graph.insert_edge(edge(1, 1, 2, "LINKS")).unwrap();
        assert_eq!(graph.node_count(), 2);
        assert_eq!(graph.edge_count(), 1);
        assert_eq!(graph.get_edge(EdgeId(1)).unwrap().target(), NodeId(2));
    }

    #[test]
    fn rejects_duplicate_ids_and_missing_endpoints() {
        let mut graph = Graph::new();
        graph.insert_node(node(1)).unwrap();
        assert_eq!(graph.insert_node(node(1)), Err(GraphError::DuplicateNode(NodeId(1))));
        assert_eq!(graph.insert_edge(edge(1, 1, 2, "LINKS")), Err(GraphError::NodeNotFound(NodeId(2))));
    }

    #[test]
    fn deleting_node_cascades_incident_edges() {
        let mut graph = Graph::new();
        graph.insert_node(node(1)).unwrap();
        graph.insert_node(node(2)).unwrap();
        graph.insert_node(node(3)).unwrap();
        graph.insert_edge(edge(1, 1, 2, "A")).unwrap();
        graph.insert_edge(edge(2, 3, 1, "B")).unwrap();
        graph.insert_edge(edge(3, 2, 3, "C")).unwrap();
        graph.remove_node(NodeId(1)).unwrap();
        assert_eq!(graph.node_count(), 2);
        assert_eq!(graph.edge_count(), 1);
        assert!(graph.get_edge(EdgeId(3)).is_some());
    }

    #[test]
    fn traversal_is_breadth_first_bounded_and_filtered() {
        let mut graph = Graph::new();
        for id in 1..=4 {
            graph.insert_node(node(id)).unwrap();
        }
        graph.insert_edge(edge(1, 1, 2, "KNOWS")).unwrap();
        graph.insert_edge(edge(2, 2, 3, "KNOWS")).unwrap();
        graph.insert_edge(edge(3, 1, 4, "LIKES")).unwrap();

        let visits = graph.traverse(NodeId(1), Direction::Outgoing, Some("KNOWS"), 2).unwrap();
        assert_eq!(visits, vec![
            TraversalVisit { node_id: NodeId(1), depth: 0 },
            TraversalVisit { node_id: NodeId(2), depth: 1 },
            TraversalVisit { node_id: NodeId(3), depth: 2 },
        ]);
    }

    #[test]
    fn traversal_handles_cycles_without_repeating_nodes() {
        let mut graph = Graph::new();
        for id in 1..=3 {
            graph.insert_node(node(id)).unwrap();
        }
        graph.insert_edge(edge(1, 1, 2, "R")).unwrap();
        graph.insert_edge(edge(2, 2, 3, "R")).unwrap();
        graph.insert_edge(edge(3, 3, 1, "R")).unwrap();
        let visits = graph.traverse(NodeId(1), Direction::Outgoing, None, 20).unwrap();
        assert_eq!(visits.len(), 3);
    }

    #[test]
    fn replaces_node_properties() {
        let mut graph = Graph::new();
        graph.insert_node(node(1)).unwrap();
        let mut props = Properties::new();
        props.insert("active".to_owned(), Value::Bool(true));
        let replacement = NodeRecord::new(NodeId(1), vec!["User".to_owned()], props).unwrap();
        graph.replace_node(replacement).unwrap();
        assert_eq!(graph.get_node(NodeId(1)).unwrap().labels(), &["User".to_owned()]);
    }
}

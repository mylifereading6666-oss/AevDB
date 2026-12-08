//! Indexed in-memory graph operations built on the AevDB core model.
//! Durable persistence is provided by the separate storage and database crates.

use serde::{Deserialize, Serialize};
use aevdb_core::{EdgeId, EdgeRecord, NodeId, NodeRecord, Value};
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
    PropertyIndexExists(String),
    PropertyIndexNotFound(String),
    InvalidPropertyIndexKey,
    TraversalDepthExceeded { requested: usize, maximum: usize },
}

impl fmt::Display for GraphError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::DuplicateNode(id) => write!(f, "node {} already exists", id.0),
            Self::DuplicateEdge(id) => write!(f, "edge {} already exists", id.0),
            Self::NodeNotFound(id) => write!(f, "node {} was not found", id.0),
            Self::EdgeNotFound(id) => write!(f, "edge {} was not found", id.0),
            Self::InvalidStartNode(id) => write!(f, "traversal start node {} was not found", id.0),
            Self::PropertyIndexExists(key) => {
                write!(f, "property index for {key:?} already exists")
            }
            Self::PropertyIndexNotFound(key) => {
                write!(f, "property index for {key:?} does not exist")
            }
            Self::InvalidPropertyIndexKey => {
                write!(f, "property index key must not be empty or contain NUL")
            }
            Self::TraversalDepthExceeded { requested, maximum } => write!(
                f,
                "traversal depth {requested} exceeds configured maximum {maximum}"
            ),
        }
    }
}

impl std::error::Error for GraphError {}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
enum ValueKey {
    Null,
    Bool(bool),
    Int(i64),
    Float(u64),
    String(String),
    Bytes(Vec<u8>),
    Array(Vec<ValueKey>),
    Object(BTreeMap<String, ValueKey>),
}

impl ValueKey {
    fn from_value(value: &Value) -> Self {
        match value {
            Value::Null => Self::Null,
            Value::Bool(value) => Self::Bool(*value),
            Value::Int(value) => Self::Int(*value),
            Value::Float(value) => Self::Float(if *value == 0.0 { 0 } else { value.to_bits() }),
            Value::String(value) => Self::String(value.clone()),
            Value::Bytes(value) => Self::Bytes(value.clone()),
            Value::Array(values) => Self::Array(values.iter().map(Self::from_value).collect()),
            Value::Object(values) => Self::Object(
                values
                    .iter()
                    .map(|(key, value)| (key.clone(), Self::from_value(value)))
                    .collect(),
            ),
        }
    }
}

/// A deterministic in-memory property graph with maintained graph and property indexes.
#[derive(Debug, Default, Clone, Serialize, Deserialize)]
pub struct Graph {
    nodes: BTreeMap<NodeId, NodeRecord>,
    edges: BTreeMap<EdgeId, EdgeRecord>,
    outgoing: BTreeMap<NodeId, BTreeSet<EdgeId>>,
    incoming: BTreeMap<NodeId, BTreeSet<EdgeId>>,
    labels: BTreeMap<String, BTreeSet<NodeId>>,
    relationships: BTreeMap<String, BTreeSet<EdgeId>>,
    property_indexes: BTreeMap<String, BTreeMap<ValueKey, BTreeSet<NodeId>>>,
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

    pub fn nodes(&self) -> impl Iterator<Item = &NodeRecord> {
        self.nodes.values()
    }

    pub fn edges(&self) -> impl Iterator<Item = &EdgeRecord> {
        self.edges.values()
    }

    pub fn insert_node(&mut self, node: NodeRecord) -> Result<(), GraphError> {
        let id = node.id();
        let node_labels = node.labels().to_vec();
        let property_values = collect_indexed_values(&self.property_indexes, &node);
        match self.nodes.entry(id) {
            std::collections::btree_map::Entry::Vacant(entry) => {
                entry.insert(node);
            }
            std::collections::btree_map::Entry::Occupied(_) => {
                return Err(GraphError::DuplicateNode(id));
            }
        }
        for label in node_labels {
            add_index(&mut self.labels, label, id);
        }
        for (property, value) in property_values {
            let index = self
                .property_indexes
                .get_mut(&property)
                .expect("property index exists");
            add_index(index, value, id);
        }
        Ok(())
    }

    pub fn get_node(&self, id: NodeId) -> Option<&NodeRecord> {
        self.nodes.get(&id)
    }

    pub fn nodes_with_label(&self, label: &str) -> Vec<&NodeRecord> {
        self.labels
            .get(label)
            .into_iter()
            .flatten()
            .filter_map(|id| self.nodes.get(id))
            .collect()
    }

    pub fn create_property_index(&mut self, property: &str) -> Result<(), GraphError> {
        if property.is_empty() || property.contains('\0') {
            return Err(GraphError::InvalidPropertyIndexKey);
        }
        let entry = match self.property_indexes.entry(property.to_owned()) {
            std::collections::btree_map::Entry::Vacant(entry) => entry,
            std::collections::btree_map::Entry::Occupied(_) => {
                return Err(GraphError::PropertyIndexExists(property.to_owned()));
            }
        };

        let mut index: BTreeMap<ValueKey, BTreeSet<NodeId>> = BTreeMap::new();
        for node in self.nodes.values() {
            if let Some(value) = node.properties().get(property) {
                add_index(&mut index, ValueKey::from_value(value), node.id());
            }
        }
        entry.insert(index);
        Ok(())
    }

    pub fn has_property_index(&self, property: &str) -> bool {
        self.property_indexes.contains_key(property)
    }

    pub fn property_index_names(&self) -> impl Iterator<Item = &str> {
        self.property_indexes.keys().map(String::as_str)
    }

    pub fn drop_property_index(&mut self, property: &str) -> Result<(), GraphError> {
        self.property_indexes
            .remove(property)
            .map(|_| ())
            .ok_or_else(|| GraphError::PropertyIndexNotFound(property.to_owned()))
    }

    pub fn find_nodes_by_property(
        &self,
        property: &str,
        value: &Value,
    ) -> Result<Vec<&NodeRecord>, GraphError> {
        let index = self
            .property_indexes
            .get(property)
            .ok_or_else(|| GraphError::PropertyIndexNotFound(property.to_owned()))?;
        let key = ValueKey::from_value(value);
        Ok(index
            .get(&key)
            .into_iter()
            .flatten()
            .filter_map(|id| self.nodes.get(id))
            .collect())
    }

    pub fn replace_node(&mut self, node: NodeRecord) -> Result<NodeRecord, GraphError> {
        let id = node.id();
        let Some(existing) = self.nodes.get(&id) else {
            return Err(GraphError::NodeNotFound(id));
        };
        let old_labels = existing.labels().to_vec();
        let old_property_values = collect_indexed_values(&self.property_indexes, existing);
        let new_labels = node.labels().to_vec();
        let new_property_values = collect_indexed_values(&self.property_indexes, &node);
        let old = {
            let existing = self.nodes.get_mut(&id).expect("node checked above");
            std::mem::replace(existing, node)
        };
        for label in old_labels {
            remove_index(&mut self.labels, &label, &id);
        }
        for label in new_labels {
            add_index(&mut self.labels, label, id);
        }
        for (property, value) in old_property_values {
            let index = self
                .property_indexes
                .get_mut(&property)
                .expect("property index exists");
            remove_index(index, &value, &id);
        }
        for (property, value) in new_property_values {
            let index = self
                .property_indexes
                .get_mut(&property)
                .expect("property index exists");
            add_index(index, value, id);
        }
        Ok(old)
    }

    /// Removes a node and all incident edges, keeping every index consistent.
    pub fn remove_node(&mut self, id: NodeId) -> Result<NodeRecord, GraphError> {
        let Some(node) = self.nodes.get(&id) else {
            return Err(GraphError::NodeNotFound(id));
        };
        let node_labels = node.labels().to_vec();
        let node_property_values = collect_indexed_values(&self.property_indexes, node);

        let mut incident = self.outgoing.get(&id).cloned().unwrap_or_default();
        incident.extend(self.incoming.get(&id).into_iter().flatten().copied());
        for edge_id in incident {
            self.remove_edge(edge_id)?;
        }

        let removed = self.nodes.remove(&id).expect("node checked above");
        for label in node_labels {
            remove_index(&mut self.labels, &label, &id);
        }
        for (property, value) in node_property_values {
            let index = self
                .property_indexes
                .get_mut(&property)
                .expect("property index exists");
            remove_index(index, &value, &id);
        }
        Ok(removed)
    }

    pub fn insert_edge(&mut self, edge: EdgeRecord) -> Result<(), GraphError> {
        let id = edge.id();
        let source = edge.source();
        let target = edge.target();
        let relationship = edge.relationship().to_owned();

        match self.edges.entry(id) {
            std::collections::btree_map::Entry::Vacant(entry) => {
                if !self.nodes.contains_key(&source) {
                    return Err(GraphError::NodeNotFound(source));
                }
                if !self.nodes.contains_key(&target) {
                    return Err(GraphError::NodeNotFound(target));
                }
                entry.insert(edge);
            }
            std::collections::btree_map::Entry::Occupied(_) => {
                return Err(GraphError::DuplicateEdge(id));
            }
        }

        add_index(&mut self.outgoing, source, id);
        add_index(&mut self.incoming, target, id);
        add_index(&mut self.relationships, relationship, id);
        Ok(())
    }

    pub fn get_edge(&self, id: EdgeId) -> Option<&EdgeRecord> {
        self.edges.get(&id)
    }

    pub fn replace_edge(&mut self, edge: EdgeRecord) -> Result<EdgeRecord, GraphError> {
        let id = edge.id();
        if !self.nodes.contains_key(&edge.source()) {
            return Err(GraphError::NodeNotFound(edge.source()));
        }
        if !self.nodes.contains_key(&edge.target()) {
            return Err(GraphError::NodeNotFound(edge.target()));
        }
        let Some(existing) = self.edges.get_mut(&id) else {
            return Err(GraphError::EdgeNotFound(id));
        };

        let old_source = existing.source();
        let old_target = existing.target();
        let old_relationship = existing.relationship().to_owned();
        let new_source = edge.source();
        let new_target = edge.target();
        let new_relationship = edge.relationship().to_owned();
        let old = std::mem::replace(existing, edge);

        remove_index(&mut self.outgoing, &old_source, &id);
        remove_index(&mut self.incoming, &old_target, &id);
        remove_index(&mut self.relationships, &old_relationship, &id);
        add_index(&mut self.outgoing, new_source, id);
        add_index(&mut self.incoming, new_target, id);
        add_index(&mut self.relationships, new_relationship, id);
        Ok(old)
    }

    pub fn edges_of_type(&self, relationship: &str) -> Vec<&EdgeRecord> {
        self.relationships
            .get(relationship)
            .into_iter()
            .flatten()
            .filter_map(|id| self.edges.get(id))
            .collect()
    }

    pub fn remove_edge(&mut self, id: EdgeId) -> Result<EdgeRecord, GraphError> {
        let edge = self.edges.remove(&id).ok_or(GraphError::EdgeNotFound(id))?;
        remove_index(&mut self.outgoing, &edge.source(), &id);
        remove_index(&mut self.incoming, &edge.target(), &id);
        remove_index(
            &mut self.relationships,
            &edge.relationship().to_owned(),
            &id,
        );
        Ok(edge)
    }

    pub fn edges_from(&self, node_id: NodeId) -> Result<Vec<&EdgeRecord>, GraphError> {
        if !self.nodes.contains_key(&node_id) {
            return Err(GraphError::NodeNotFound(node_id));
        }
        Ok(self
            .outgoing
            .get(&node_id)
            .into_iter()
            .flatten()
            .filter_map(|id| self.edges.get(id))
            .collect())
    }

    pub fn edges_to(&self, node_id: NodeId) -> Result<Vec<&EdgeRecord>, GraphError> {
        if !self.nodes.contains_key(&node_id) {
            return Err(GraphError::NodeNotFound(node_id));
        }
        Ok(self
            .incoming
            .get(&node_id)
            .into_iter()
            .flatten()
            .filter_map(|id| self.edges.get(id))
            .collect())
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
            result.push(TraversalVisit {
                node_id: current,
                depth,
            });
            if depth == max_depth {
                continue;
            }

            let mut candidate_edges = BTreeSet::new();
            if matches!(direction, Direction::Outgoing | Direction::Both) {
                candidate_edges.extend(self.outgoing.get(&current).into_iter().flatten().copied());
            }
            if matches!(direction, Direction::Incoming | Direction::Both) {
                candidate_edges.extend(self.incoming.get(&current).into_iter().flatten().copied());
            }

            for edge_id in candidate_edges {
                let edge = self
                    .edges
                    .get(&edge_id)
                    .expect("adjacency index must reference an edge");
                if relationship.is_some_and(|kind| edge.relationship() != kind) {
                    continue;
                }
                let next = match direction {
                    Direction::Outgoing => edge.target(),
                    Direction::Incoming => edge.source(),
                    Direction::Both if edge.source() == current => edge.target(),
                    Direction::Both => edge.source(),
                };
                if visited.insert(next) {
                    queue.push_back((next, depth + 1));
                }
            }
        }

        Ok(result)
    }
}

fn collect_indexed_values(
    indexes: &BTreeMap<String, BTreeMap<ValueKey, BTreeSet<NodeId>>>,
    node: &NodeRecord,
) -> Vec<(String, ValueKey)> {
    indexes
        .keys()
        .filter_map(|property| {
            node.properties()
                .get(property)
                .map(|value| (property.clone(), ValueKey::from_value(value)))
        })
        .collect()
}

fn add_index<K: Ord, V: Ord>(index: &mut BTreeMap<K, BTreeSet<V>>, key: K, value: V) {
    index.entry(key).or_default().insert(value);
}

fn remove_index<K: Ord, V: Ord>(index: &mut BTreeMap<K, BTreeSet<V>>, key: &K, value: &V) {
    let remove_key = if let Some(values) = index.get_mut(key) {
        values.remove(value);
        values.is_empty()
    } else {
        false
    };
    if remove_key {
        let _ = index.remove(key);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use aevdb_core::{Properties, Value};

    fn node(id: u64) -> NodeRecord {
        NodeRecord::new(NodeId(id), Vec::<String>::new(), Properties::new()).expect("valid node")
    }

    fn labeled_node(id: u64, label: &str) -> NodeRecord {
        NodeRecord::new(NodeId(id), vec![label.to_owned()], Properties::new()).expect("valid node")
    }

    fn edge(id: u64, source: u64, target: u64, kind: &str) -> EdgeRecord {
        EdgeRecord::new(
            EdgeId(id),
            NodeId(source),
            NodeId(target),
            kind,
            Properties::new(),
        )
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
        assert_eq!(
            graph.insert_node(node(1)),
            Err(GraphError::DuplicateNode(NodeId(1)))
        );
        assert_eq!(
            graph.insert_edge(edge(1, 1, 2, "LINKS")),
            Err(GraphError::NodeNotFound(NodeId(2)))
        );
    }

    #[test]
    fn indexes_labels_relationships_and_adjacency() {
        let mut graph = Graph::new();
        graph.insert_node(labeled_node(1, "Person")).unwrap();
        graph.insert_node(labeled_node(2, "Person")).unwrap();
        graph.insert_edge(edge(9, 1, 2, "KNOWS")).unwrap();
        assert_eq!(graph.nodes_with_label("Person").len(), 2);
        assert_eq!(graph.edges_of_type("KNOWS").len(), 1);
        assert_eq!(graph.edges_from(NodeId(1)).unwrap().len(), 1);
        assert_eq!(graph.edges_to(NodeId(2)).unwrap().len(), 1);
    }

    #[test]
    fn property_index_tracks_insert_replace_and_delete() {
        let mut graph = Graph::new();
        graph.create_property_index("name").unwrap();

        let mut first = Properties::new();
        first.insert("name".to_owned(), Value::String("Ada".to_owned()));
        graph
            .insert_node(NodeRecord::new(NodeId(1), Vec::<String>::new(), first).unwrap())
            .unwrap();

        assert_eq!(
            graph
                .find_nodes_by_property("name", &Value::String("Ada".to_owned()))
                .unwrap()
                .len(),
            1
        );

        let mut second = Properties::new();
        second.insert("name".to_owned(), Value::String("Grace".to_owned()));
        graph
            .replace_node(NodeRecord::new(NodeId(1), Vec::<String>::new(), second).unwrap())
            .unwrap();

        assert!(
            graph
                .find_nodes_by_property("name", &Value::String("Ada".to_owned()))
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            graph
                .find_nodes_by_property("name", &Value::String("Grace".to_owned()))
                .unwrap()
                .len(),
            1
        );

        graph.remove_node(NodeId(1)).unwrap();
        assert!(
            graph
                .find_nodes_by_property("name", &Value::String("Grace".to_owned()))
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn deleting_node_cascades_and_cleans_all_indexes() {
        let mut graph = Graph::new();
        graph.insert_node(labeled_node(1, "Person")).unwrap();
        graph.insert_node(labeled_node(2, "Person")).unwrap();
        graph.insert_node(node(3)).unwrap();
        graph.insert_edge(edge(1, 1, 2, "A")).unwrap();
        graph.insert_edge(edge(2, 3, 1, "B")).unwrap();
        graph.insert_edge(edge(3, 2, 3, "C")).unwrap();
        graph.remove_node(NodeId(1)).unwrap();
        assert_eq!(graph.node_count(), 2);
        assert_eq!(graph.edge_count(), 1);
        assert_eq!(graph.nodes_with_label("Person").len(), 1);
        assert_eq!(graph.edges_of_type("A").len(), 0);
        assert_eq!(graph.edges_from(NodeId(3)).unwrap().len(), 0);
        assert!(graph.get_edge(EdgeId(3)).is_some());
    }

    #[test]
    fn replacing_node_updates_label_index() {
        let mut graph = Graph::new();
        graph.insert_node(labeled_node(1, "Old")).unwrap();
        graph.replace_node(labeled_node(1, "New")).unwrap();
        assert!(graph.nodes_with_label("Old").is_empty());
        assert_eq!(graph.nodes_with_label("New").len(), 1);
    }

    #[test]
    fn replacing_edge_updates_adjacency_and_relationship_indexes() {
        let mut graph = Graph::new();
        graph.insert_node(node(1)).unwrap();
        graph.insert_node(node(2)).unwrap();
        graph.insert_node(node(3)).unwrap();
        graph.insert_edge(edge(1, 1, 2, "OLD")).unwrap();
        graph.replace_edge(edge(1, 1, 3, "NEW")).unwrap();
        assert!(graph.edges_of_type("OLD").is_empty());
        assert_eq!(graph.edges_of_type("NEW").len(), 1);
        assert!(graph.edges_to(NodeId(2)).unwrap().is_empty());
        assert_eq!(graph.edges_to(NodeId(3)).unwrap().len(), 1);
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

        let visits = graph
            .traverse(NodeId(1), Direction::Outgoing, Some("KNOWS"), 2)
            .unwrap();
        assert_eq!(
            visits,
            vec![
                TraversalVisit {
                    node_id: NodeId(1),
                    depth: 0
                },
                TraversalVisit {
                    node_id: NodeId(2),
                    depth: 1
                },
                TraversalVisit {
                    node_id: NodeId(3),
                    depth: 2
                },
            ]
        );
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
        let visits = graph
            .traverse(NodeId(1), Direction::Outgoing, None, 20)
            .unwrap();
        assert_eq!(visits.len(), 3);
    }

    #[test]
    fn traversal_both_direction_handles_self_loops_once() {
        let mut graph = Graph::new();
        graph.insert_node(node(1)).unwrap();
        graph.insert_edge(edge(1, 1, 1, "SELF")).unwrap();
        let visits = graph.traverse(NodeId(1), Direction::Both, None, 1).unwrap();
        assert_eq!(visits.len(), 1);
    }

    #[test]
    fn replaces_node_properties() {
        let mut graph = Graph::new();
        graph.insert_node(node(1)).unwrap();
        let mut props = Properties::new();
        props.insert("active".to_owned(), Value::Bool(true));
        let replacement = NodeRecord::new(NodeId(1), vec!["User".to_owned()], props).unwrap();
        graph.replace_node(replacement).unwrap();
        assert_eq!(
            graph.get_node(NodeId(1)).unwrap().labels(),
            &["User".to_owned()]
        );
    }
}

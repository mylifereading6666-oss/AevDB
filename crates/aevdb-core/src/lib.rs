//! Shared data types and contracts for AevDB.
//! Storage and networking implementations do not belong in this crate.

use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

/// A stable identifier for a node within a database.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub struct NodeId(pub u64);

/// A stable identifier for an edge within a database.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub struct EdgeId(pub u64);

/// A property value supported by the logical graph model.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum Value {
    Null,
    Bool(bool),
    Int(i64),
    Float(f64),
    String(String),
    Bytes(Vec<u8>),
    Array(Vec<Value>),
    Object(BTreeMap<String, Value>),
}

impl Value {
    /// Rejects non-finite floating-point values and invalid nested object keys.
    pub fn validate(&self) -> Result<(), ModelError> {
        match self {
            Self::Float(value) if !value.is_finite() => Err(ModelError::NonFiniteFloat),
            Self::Array(values) => {
                for value in values {
                    value.validate()?;
                }
                Ok(())
            }
            Self::Object(values) => {
                for (key, value) in values {
                    validate_name("property key", key)?;
                    value.validate()?;
                }
                Ok(())
            }
            _ => Ok(()),
        }
    }
}

/// A deterministic map of property names to values.
pub type Properties = BTreeMap<String, Value>;

/// A node in the labeled property graph.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct NodeRecord {
    id: NodeId,
    labels: Vec<String>,
    properties: Properties,
}

impl NodeRecord {
    pub fn new(
        id: NodeId,
        labels: impl IntoIterator<Item = String>,
        properties: Properties,
    ) -> Result<Self, ModelError> {
        let mut unique_labels = BTreeSet::new();
        for label in labels {
            validate_name("label", &label)?;
            unique_labels.insert(label);
        }
        validate_properties(&properties)?;
        Ok(Self {
            id,
            labels: unique_labels.into_iter().collect(),
            properties,
        })
    }

    pub fn id(&self) -> NodeId {
        self.id
    }

    pub fn labels(&self) -> &[String] {
        &self.labels
    }

    pub fn properties(&self) -> &Properties {
        &self.properties
    }
}

/// A directed relationship between two nodes.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct EdgeRecord {
    id: EdgeId,
    source: NodeId,
    target: NodeId,
    relationship: String,
    properties: Properties,
}

impl EdgeRecord {
    pub fn new(
        id: EdgeId,
        source: NodeId,
        target: NodeId,
        relationship: impl Into<String>,
        properties: Properties,
    ) -> Result<Self, ModelError> {
        let relationship = relationship.into();
        validate_name("relationship type", &relationship)?;
        validate_properties(&properties)?;
        Ok(Self {
            id,
            source,
            target,
            relationship,
            properties,
        })
    }

    pub fn id(&self) -> EdgeId {
        self.id
    }

    pub fn source(&self) -> NodeId {
        self.source
    }

    pub fn target(&self) -> NodeId {
        self.target
    }

    pub fn relationship(&self) -> &str {
        &self.relationship
    }

    pub fn properties(&self) -> &Properties {
        &self.properties
    }
}

/// Errors raised while constructing or validating graph model values.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ModelError {
    EmptyName { kind: &'static str },
    InvalidName { kind: &'static str },
    NonFiniteFloat,
}

impl fmt::Display for ModelError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::EmptyName { kind } => write!(formatter, "{kind} must not be empty"),
            Self::InvalidName { kind } => {
                write!(formatter, "{kind} must not contain a NUL character")
            }
            Self::NonFiniteFloat => write!(formatter, "floating-point properties must be finite"),
        }
    }
}

impl std::error::Error for ModelError {}

fn validate_name(kind: &'static str, value: &str) -> Result<(), ModelError> {
    if value.is_empty() {
        return Err(ModelError::EmptyName { kind });
    }
    if value.contains('\0') {
        return Err(ModelError::InvalidName { kind });
    }
    Ok(())
}

fn validate_properties(properties: &Properties) -> Result<(), ModelError> {
    for (key, value) in properties {
        validate_name("property key", key)?;
        value.validate()?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn identifiers_are_distinct_types() {
        let node = NodeId(1);
        let edge = EdgeId(1);
        assert_eq!(node.0, edge.0);
    }

    #[test]
    fn node_labels_are_sorted_and_deduplicated() {
        let node = NodeRecord::new(
            NodeId(7),
            vec!["Person".to_owned(), "Admin".to_owned(), "Person".to_owned()],
            Properties::new(),
        )
        .expect("valid node");
        assert_eq!(node.labels(), &["Admin".to_owned(), "Person".to_owned()]);
    }

    #[test]
    fn nodes_may_have_no_labels() {
        let node = NodeRecord::new(NodeId(1), Vec::<String>::new(), Properties::new())
            .expect("unlabeled nodes are valid");
        assert!(node.labels().is_empty());
    }

    #[test]
    fn edge_preserves_direction_and_relationship() {
        let edge = EdgeRecord::new(
            EdgeId(3),
            NodeId(1),
            NodeId(2),
            "FOLLOWS",
            Properties::new(),
        )
        .expect("valid edge");
        assert_eq!(edge.source(), NodeId(1));
        assert_eq!(edge.target(), NodeId(2));
        assert_eq!(edge.relationship(), "FOLLOWS");
    }

    #[test]
    fn rejects_empty_property_names() {
        let mut properties = Properties::new();
        properties.insert("".to_owned(), Value::Bool(true));
        let result = NodeRecord::new(NodeId(1), Vec::<String>::new(), properties);
        assert_eq!(
            result,
            Err(ModelError::EmptyName {
                kind: "property key"
            })
        );
    }

    #[test]
    fn rejects_non_finite_floats_even_when_nested() {
        let mut properties = Properties::new();
        properties.insert(
            "metadata".to_owned(),
            Value::Array(vec![Value::Float(f64::NAN)]),
        );
        assert_eq!(
            NodeRecord::new(NodeId(1), Vec::<String>::new(), properties),
            Err(ModelError::NonFiniteFloat)
        );
    }
}

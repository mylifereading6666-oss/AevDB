//! AevQL's first read-only query subset.
//!
//! Supported grammar:
//! MATCH (n:Label) [WHERE n.property = literal] RETURN n
//!
//! The planner selects an exact-match property index when one exists and
//! otherwise uses the label index. This is intentionally not a full Cypher
//! implementation; unsupported syntax fails closed with a parse error.

use crate::{Graph, GraphError, NodeRecord, Value};
use std::fmt;

#[derive(Debug, Clone, PartialEq)]
pub enum AevQlError {
    Parse(String),
    Graph(GraphError),
}

impl fmt::Display for AevQlError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Parse(reason) => write!(formatter, "AevQL parse error: {reason}"),
            Self::Graph(error) => write!(formatter, "AevQL execution error: {error}"),
        }
    }
}

impl std::error::Error for AevQlError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Graph(error) => Some(error),
            Self::Parse(_) => None,
        }
    }
}

impl From<GraphError> for AevQlError {
    fn from(error: GraphError) -> Self {
        Self::Graph(error)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AevQlAccessPath {
    LabelIndex,
    PropertyIndexThenLabelFilter,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AevQlPlan {
    label: String,
    predicate: Option<(String, Value)>,
    access_path: AevQlAccessPath,
}

impl AevQlPlan {
    pub fn compile(graph: &Graph, source: &str) -> Result<Self, AevQlError> {
        let (label, predicate) = parse(source)?;
        let access_path = match &predicate {
            Some((property, _)) if graph.has_property_index(property) => {
                AevQlAccessPath::PropertyIndexThenLabelFilter
            }
            _ => AevQlAccessPath::LabelIndex,
        };
        Ok(Self {
            label,
            predicate,
            access_path,
        })
    }

    pub fn access_path(&self) -> AevQlAccessPath {
        self.access_path
    }

    pub fn label(&self) -> &str {
        &self.label
    }

    pub fn execute(&self, graph: &Graph) -> Result<Vec<NodeRecord>, AevQlError> {
        let records = match (&self.predicate, self.access_path) {
            (Some((property, value)), AevQlAccessPath::PropertyIndexThenLabelFilter) => {
                graph.find_nodes_by_property(property, value)?
            }
            _ => graph.nodes_with_label(&self.label),
        };

        let results = records
            .into_iter()
            .filter(|node| node.labels().iter().any(|label| label == &self.label))
            .filter(|node| {
                self.predicate.as_ref().is_none_or(|(property, value)| {
                    node.properties().get(property) == Some(value)
                })
            })
            .cloned()
            .collect();
        Ok(results)
    }
}

pub fn execute(graph: &Graph, source: &str) -> Result<Vec<NodeRecord>, AevQlError> {
    AevQlPlan::compile(graph, source)?.execute(graph)
}

fn parse(source: &str) -> Result<(String, Option<(String, Value)>), AevQlError> {
    let source = source.trim();
    let upper = source.to_ascii_uppercase();
    if !upper.starts_with("MATCH ") {
        return Err(AevQlError::Parse("query must start with MATCH".to_owned()));
    }
    let return_marker = "RETURN N";
    let return_position = upper
        .rfind(return_marker)
        .ok_or_else(|| AevQlError::Parse("query must end with RETURN n".to_owned()))?;
    if !upper[return_position + return_marker.len()..].trim().is_empty() {
        return Err(AevQlError::Parse("unexpected text after RETURN n".to_owned()));
    }

    let body = source[5..return_position].trim();
    let body_upper = body.to_ascii_uppercase();
    let (pattern, condition) = if let Some(position) = body_upper.find(" WHERE ") {
        (body[..position].trim(), Some(body[position + 7..].trim()))
    } else {
        (body, None)
    };

    let label = pattern
        .strip_prefix("(n:")
        .and_then(|value| value.strip_suffix(')'))
        .map(str::trim)
        .filter(|value| !value.is_empty() && !value.contains('\0'))
        .ok_or_else(|| {
            AevQlError::Parse("expected a node pattern in the form (n:Label)".to_owned())
        })?
        .to_owned();

    let predicate = condition
        .map(parse_predicate)
        .transpose()?;
    Ok((label, predicate))
}

fn parse_predicate(source: &str) -> Result<(String, Value), AevQlError> {
    let (left, right) = source
        .split_once('=')
        .ok_or_else(|| AevQlError::Parse("WHERE currently supports equality only".to_owned()))?;
    let property = left
        .trim()
        .strip_prefix("n.")
        .map(str::trim)
        .filter(|value| !value.is_empty() && !value.contains('\0'))
        .ok_or_else(|| {
            AevQlError::Parse("expected a property reference such as n.status".to_owned())
        })?
        .to_owned();
    let literal = parse_literal(right.trim())?;
    Ok((property, literal))
}

fn parse_literal(source: &str) -> Result<Value, AevQlError> {
    if source.starts_with('"') && source.ends_with('"') && source.len() >= 2 {
        let mut output = String::new();
        let mut chars = source[1..source.len() - 1].chars();
        while let Some(character) = chars.next() {
            if character == '\\' {
                let escaped = chars.next().ok_or_else(|| {
                    AevQlError::Parse("incomplete string escape".to_owned())
                })?;
                output.push(match escaped {
                    '"' => '"',
                    '\\' => '\\',
                    'n' => '\n',
                    'r' => '\r',
                    't' => '\t',
                    _ => return Err(AevQlError::Parse("unsupported string escape".to_owned())),
                });
            } else {
                output.push(character);
            }
        }
        return Ok(Value::String(output));
    }
    match source.to_ascii_lowercase().as_str() {
        "null" => return Ok(Value::Null),
        "true" => return Ok(Value::Bool(true)),
        "false" => return Ok(Value::Bool(false)),
        _ => {}
    }
    if let Ok(value) = source.parse::<i64>() {
        return Ok(Value::Int(value));
    }
    if let Ok(value) = source.parse::<f64>() {
        if value.is_finite() {
            return Ok(Value::Float(value));
        }
    }
    Err(AevQlError::Parse(format!("unsupported literal: {source}")))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{NodeId, NodeRecord, Properties};

    fn sample_graph(with_index: bool) -> Graph {
        let mut graph = Graph::new();
        for (id, label, status) in [
            (1, "Person", "active"),
            (2, "Person", "inactive"),
            (3, "Company", "active"),
        ] {
            let mut properties = Properties::new();
            properties.insert("status".to_owned(), Value::String(status.to_owned()));
            graph
                .insert_node(
                    NodeRecord::new(
                        NodeId(id),
                        vec![label.to_owned()],
                        properties,
                    )
                    .unwrap(),
                )
                .unwrap();
        }
        if with_index {
            graph.create_property_index("status").unwrap();
        }
        graph
    }

    #[test]
    fn uses_property_index_and_filters_label() {
        let graph = sample_graph(true);
        let plan = AevQlPlan::compile(
            &graph,
            r#"MATCH (n:Person) WHERE n.status = "active" RETURN n"#,
        )
        .unwrap();
        assert_eq!(
            plan.access_path(),
            AevQlAccessPath::PropertyIndexThenLabelFilter
        );
        let results = plan.execute(&graph).unwrap();
        assert_eq!(results.len(), 1);
        assert_eq!(results[0].id(), NodeId(1));
    }

    #[test]
    fn falls_back_to_label_index_without_property_index() {
        let graph = sample_graph(false);
        let plan = AevQlPlan::compile(
            &graph,
            r#"MATCH (n:Person) WHERE n.status = "active" RETURN n"#,
        )
        .unwrap();
        assert_eq!(plan.access_path(), AevQlAccessPath::LabelIndex);
        assert_eq!(plan.execute(&graph).unwrap().len(), 1);
    }

    #[test]
    fn parses_numeric_and_boolean_literals() {
        assert_eq!(parse_literal("42").unwrap(), Value::Int(42));
        assert_eq!(parse_literal("true").unwrap(), Value::Bool(true));
    }

    #[test]
    fn rejects_unsupported_or_malformed_queries() {
        let graph = sample_graph(false);
        assert!(AevQlPlan::compile(&graph, "DELETE n").is_err());
        assert!(AevQlPlan::compile(&graph, "MATCH (n) RETURN n").is_err());
        assert!(AevQlPlan::compile(
            &graph,
            "MATCH (n:Person) WHERE n.status > 1 RETURN n"
        )
        .is_err());
    }
}

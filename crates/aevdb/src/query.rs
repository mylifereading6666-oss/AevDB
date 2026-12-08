//! AevQL read-only graph query language.
//!
//! Supported forms:
//! MATCH (n:Label) [WHERE n.property = literal] RETURN n|n.property[, ...] [ORDER BY n.property ASC|DESC] [LIMIT n]
//! MATCH (a:Label)-[r:RELATIONSHIP]->(b:Label) [WHERE a.property = literal|b.property = literal]
//!   RETURN a|b|a.property|b.property[, ...] [ORDER BY alias.property ASC|DESC] [LIMIT n]

use crate::{Graph, GraphError, NodeRecord, Value};
use std::cmp::Ordering;
use std::collections::BTreeMap;
use std::fmt;

#[derive(Debug, Clone, PartialEq)]
pub enum AevQlError { Parse(String), Graph(GraphError) }
impl fmt::Display for AevQlError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self { Self::Parse(s) => write!(f, "AevQL parse error: {s}"), Self::Graph(e) => write!(f, "AevQL execution error: {e}") }
    }
}
impl std::error::Error for AevQlError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self { Self::Graph(e) => Some(e), Self::Parse(_) => None }
    }
}
impl From<GraphError> for AevQlError { fn from(e: GraphError) -> Self { Self::Graph(e) } }

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AevQlAccessPath { LabelIndex, PropertyIndex, RelationshipIndex }

#[derive(Debug, Clone, PartialEq, Eq)]
enum Pattern {
    Node { alias: String, label: String },
    Edge { from_alias: String, from_label: String, relationship: String, to_alias: String, to_label: String },
}
#[derive(Debug, Clone, PartialEq)]
struct Predicate { alias: String, property: String, value: Value }
#[derive(Debug, Clone, PartialEq, Eq)]
struct Projection { alias: String, property: Option<String> }
#[derive(Debug, Clone, PartialEq, Eq)]
struct OrderBy { alias: String, property: String, descending: bool }

/// A result row containing returned node aliases and projected property values.
#[derive(Debug, Clone, PartialEq)]
pub struct AevQlRow {
    pub nodes: BTreeMap<String, NodeRecord>,
    pub values: BTreeMap<String, Value>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AevQlPlan {
    pattern: Pattern,
    predicate: Option<Predicate>,
    projections: Vec<Projection>,
    order_by: Option<OrderBy>,
    limit: Option<usize>,
    access_path: AevQlAccessPath,
    estimated_rows: usize,
}

impl AevQlPlan {
    pub fn compile(graph: &Graph, source: &str) -> Result<Self, AevQlError> {
        let parsed = parse(source)?;
        let (access_path, estimated_rows) = match (&parsed.pattern, &parsed.predicate) {
            (Pattern::Node { label, .. }, Some(predicate)) if graph.has_property_index(&predicate.property) => {
                let label_rows = graph.nodes_with_label(label).len();
                let property_rows = graph.find_nodes_by_property(&predicate.property, &predicate.value)?.len();
                if property_rows <= label_rows {
                    (AevQlAccessPath::PropertyIndex, property_rows)
                } else {
                    (AevQlAccessPath::LabelIndex, label_rows)
                }
            }
            (Pattern::Node { label, .. }, _) => (AevQlAccessPath::LabelIndex, graph.nodes_with_label(label).len()),
            (Pattern::Edge { relationship, .. }, _) => (AevQlAccessPath::RelationshipIndex, graph.edges_of_type(relationship).len()),
        };
        Ok(Self { pattern: parsed.pattern, predicate: parsed.predicate, projections: parsed.projections,
            order_by: parsed.order_by, limit: parsed.limit, access_path, estimated_rows })
    }
    pub fn access_path(&self) -> AevQlAccessPath { self.access_path }
    pub fn estimated_rows(&self) -> usize { self.estimated_rows }
    pub fn limit(&self) -> Option<usize> { self.limit }

    pub fn execute_rows(&self, graph: &Graph) -> Result<Vec<AevQlRow>, AevQlError> {
        let mut full_rows: Vec<BTreeMap<String, NodeRecord>> = match &self.pattern {
            Pattern::Node { alias, label } => {
                let candidates = match (&self.predicate, self.access_path) {
                    (Some(p), AevQlAccessPath::PropertyIndex) => graph.find_nodes_by_property(&p.property, &p.value)?,
                    _ => graph.nodes_with_label(label),
                };
                candidates.into_iter()
                    .filter(|n| n.labels().iter().any(|item| item == label))
                    .filter(|n| self.predicate.as_ref().is_none_or(|p| p.alias == *alias && n.properties().get(&p.property) == Some(&p.value)))
                    .map(|n| BTreeMap::from([(alias.clone(), n.clone())])).collect()
            }
            Pattern::Edge { from_alias, from_label, relationship, to_alias, to_label } => {
                graph.edges_of_type(relationship).into_iter().filter_map(|edge| {
                    let from = graph.get_node(edge.source())?;
                    let to = graph.get_node(edge.target())?;
                    if !from.labels().iter().any(|l| l == from_label) || !to.labels().iter().any(|l| l == to_label) { return None; }
                    if let Some(p) = &self.predicate {
                        let candidate = if p.alias == *from_alias { from } else if p.alias == *to_alias { to } else { return None; };
                        if candidate.properties().get(&p.property) != Some(&p.value) { return None; }
                    }
                    Some(BTreeMap::from([(from_alias.clone(), from.clone()), (to_alias.clone(), to.clone())]))
                }).collect()
            }
        };
        if let Some(order) = &self.order_by {
            full_rows.sort_by(|a, b| {
                let av = a.get(&order.alias).and_then(|n| n.properties().get(&order.property));
                let bv = b.get(&order.alias).and_then(|n| n.properties().get(&order.property));
                let result = compare_optional_values(av, bv);
                if order.descending { result.reverse() } else { result }
            });
        }
        if let Some(limit) = self.limit { full_rows.truncate(limit); }
        Ok(full_rows.into_iter().map(|full| {
            let mut nodes = BTreeMap::new();
            let mut values = BTreeMap::new();
            for p in &self.projections {
                if let Some(property) = &p.property {
                    if let Some(value) = full.get(&p.alias).and_then(|n| n.properties().get(property)) {
                        values.insert(format!("{}.{}", p.alias, property), value.clone());
                    }
                } else if let Some(node) = full.get(&p.alias) {
                    nodes.insert(p.alias.clone(), node.clone());
                }
            }
            AevQlRow { nodes, values }
        }).collect())
    }

    /// Compatibility helper returning full nodes from each result row.
    pub fn execute(&self, graph: &Graph) -> Result<Vec<NodeRecord>, AevQlError> {
        Ok(self.execute_rows(graph)?.into_iter().flat_map(|r| r.nodes.into_values()).collect())
    }
}
pub fn execute(graph: &Graph, source: &str) -> Result<Vec<NodeRecord>, AevQlError> { AevQlPlan::compile(graph, source)?.execute(graph) }
pub fn execute_rows(graph: &Graph, source: &str) -> Result<Vec<AevQlRow>, AevQlError> { AevQlPlan::compile(graph, source)?.execute_rows(graph) }

struct ParsedQuery { pattern: Pattern, predicate: Option<Predicate>, projections: Vec<Projection>, order_by: Option<OrderBy>, limit: Option<usize> }

fn parse(source: &str) -> Result<ParsedQuery, AevQlError> {
    let source = source.trim();
    let upper = source.to_ascii_uppercase();
    if !upper.starts_with("MATCH ") { return Err(AevQlError::Parse("query must start with MATCH".to_owned())); }
    let return_pos = upper.find(" RETURN ").ok_or_else(|| AevQlError::Parse("query must contain RETURN".to_owned()))?;
    let pattern_where = source[6..return_pos].trim();
    let tail = source[return_pos + 8..].trim();
    let (tail, limit) = split_limit(tail)?;
    let (fields, order_by) = split_order(tail)?;
    let projections = fields.split(',').map(parse_projection).collect::<Result<Vec<_>, _>>()?;
    if projections.is_empty() { return Err(AevQlError::Parse("RETURN requires a field".to_owned())); }
    let up = pattern_where.to_ascii_uppercase();
    let (pattern_text, where_text) = if let Some(i) = up.find(" WHERE ") { (&pattern_where[..i], Some(pattern_where[i + 7..].trim())) } else { (pattern_where, None) };
    let pattern = parse_pattern(pattern_text.trim())?;
    let predicate = where_text.map(parse_predicate).transpose()?;
    let aliases: Vec<&str> = match &pattern { Pattern::Node { alias, .. } => vec![alias], Pattern::Edge { from_alias, to_alias, .. } => vec![from_alias, to_alias] };
    if predicate.as_ref().is_some_and(|p| !aliases.contains(&p.alias.as_str())) { return Err(AevQlError::Parse("WHERE references an unknown node alias".to_owned())); }
    if order_by.as_ref().is_some_and(|o| !aliases.contains(&o.alias.as_str())) { return Err(AevQlError::Parse("ORDER BY references an unknown node alias".to_owned())); }
    for p in &projections { if !aliases.contains(&p.alias.as_str()) { return Err(AevQlError::Parse("RETURN references an unknown node alias".to_owned())); } }
    Ok(ParsedQuery { pattern, predicate, projections, order_by, limit })
}

fn split_limit(source: &str) -> Result<(&str, Option<usize>), AevQlError> {
    if let Some(i) = source.to_ascii_uppercase().rfind(" LIMIT ") {
        let value = source[i + 7..].trim().parse::<usize>().map_err(|_| AevQlError::Parse("LIMIT must be an integer".to_owned()))?;
        if value == 0 || value > 100_000 { return Err(AevQlError::Parse("LIMIT must be between 1 and 100000".to_owned())); }
        Ok((source[..i].trim(), Some(value)))
    } else { Ok((source, None)) }
}
fn split_order(source: &str) -> Result<(&str, Option<OrderBy>), AevQlError> {
    if let Some(i) = source.to_ascii_uppercase().rfind(" ORDER BY ") {
        let parts: Vec<&str> = source[i + 10..].split_whitespace().collect();
        if parts.is_empty() || parts.len() > 2 { return Err(AevQlError::Parse("ORDER BY expects alias.property and optional ASC or DESC".to_owned())); }
        let (alias, property) = parse_reference(parts[0])?;
        let descending = match parts.get(1).map(|v| v.to_ascii_uppercase()) {
            None => false, Some(v) if v == "ASC" => false, Some(v) if v == "DESC" => true,
            _ => return Err(AevQlError::Parse("ORDER BY direction must be ASC or DESC".to_owned())),
        };
        Ok((source[..i].trim(), Some(OrderBy { alias, property, descending })))
    } else { Ok((source, None)) }
}
fn parse_pattern(source: &str) -> Result<Pattern, AevQlError> {
    if let Some((left, right)) = source.split_once("-[") {
        let (rel, target) = right.split_once("]->").ok_or_else(|| AevQlError::Parse("expected directed edge pattern -[r:TYPE]->".to_owned()))?;
        let (from_alias, from_label) = parse_node_pattern(left)?;
        let rel = rel.strip_suffix(']').unwrap_or(rel);
        let (_, relationship) = rel.split_once(':').ok_or_else(|| AevQlError::Parse("relationship requires alias:TYPE".to_owned()))?;
        let (to_alias, to_label) = parse_node_pattern(target)?;
        if from_alias == to_alias || relationship.trim().is_empty() { return Err(AevQlError::Parse("pattern aliases and relationship type must be distinct and non-empty".to_owned())); }
        return Ok(Pattern::Edge { from_alias, from_label, relationship: relationship.trim().to_owned(), to_alias, to_label });
    }
    let (alias, label) = parse_node_pattern(source)?;
    Ok(Pattern::Node { alias, label })
}
fn parse_node_pattern(source: &str) -> Result<(String, String), AevQlError> {
    let inner = source.trim().strip_prefix('(').and_then(|v| v.strip_suffix(')')).ok_or_else(|| AevQlError::Parse("expected node pattern (alias:Label)".to_owned()))?;
    let (alias, label) = inner.split_once(':').ok_or_else(|| AevQlError::Parse("node pattern requires alias:Label".to_owned()))?;
    if !valid_identifier(alias.trim()) || !valid_identifier(label.trim()) { return Err(AevQlError::Parse("invalid node alias or label".to_owned())); }
    Ok((alias.trim().to_owned(), label.trim().to_owned()))
}
fn parse_projection(source: &str) -> Result<Projection, AevQlError> {
    let source = source.trim();
    if source.contains('.') { let (alias, property) = parse_reference(source)?; return Ok(Projection { alias, property: Some(property) }); }
    if valid_identifier(source) { return Ok(Projection { alias: source.to_owned(), property: None }); }
    Err(AevQlError::Parse("RETURN supports node aliases or alias.property fields".to_owned()))
}
fn parse_reference(source: &str) -> Result<(String, String), AevQlError> {
    let (a, p) = source.split_once('.').ok_or_else(|| AevQlError::Parse("expected alias.property".to_owned()))?;
    if !valid_identifier(a.trim()) || !valid_identifier(p.trim()) { return Err(AevQlError::Parse("invalid property reference".to_owned())); }
    Ok((a.trim().to_owned(), p.trim().to_owned()))
}
fn parse_predicate(source: &str) -> Result<Predicate, AevQlError> {
    let (left, right) = source.split_once('=').ok_or_else(|| AevQlError::Parse("WHERE currently supports equality only".to_owned()))?;
    let (alias, property) = parse_reference(left.trim())?;
    Ok(Predicate { alias, property, value: parse_literal(right.trim())? })
}
fn valid_identifier(value: &str) -> bool {
    let mut chars = value.chars();
    matches!(chars.next(), Some(c) if c.is_ascii_alphabetic() || c == '_') && chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
}
fn parse_literal(source: &str) -> Result<Value, AevQlError> {
    if source.starts_with('"') && source.ends_with('"') && source.len() >= 2 {
        let mut output = String::new();
        let mut chars = source[1..source.len() - 1].chars();
        while let Some(ch) = chars.next() {
            if ch == '\\' {
                let escaped = chars.next().ok_or_else(|| AevQlError::Parse("incomplete string escape".to_owned()))?;
                output.push(match escaped { '"' => '"', '\\' => '\\', 'n' => '\n', 'r' => '\r', 't' => '\t', _ => return Err(AevQlError::Parse("unsupported string escape".to_owned())) });
            } else { output.push(ch); }
        }
        return Ok(Value::String(output));
    }
    match source.to_ascii_lowercase().as_str() { "null" => return Ok(Value::Null), "true" => return Ok(Value::Bool(true)), "false" => return Ok(Value::Bool(false)), _ => {} }
    if let Ok(v) = source.parse::<i64>() { return Ok(Value::Int(v)); }
    if let Ok(v) = source.parse::<f64>() { if v.is_finite() { return Ok(Value::Float(v)); } }
    Err(AevQlError::Parse(format!("unsupported literal: {source}")))
}
fn compare_optional_values(a: Option<&Value>, b: Option<&Value>) -> Ordering {
    match (a, b) {
        (None, None) => Ordering::Equal, (None, Some(_)) => Ordering::Less, (Some(_), None) => Ordering::Greater,
        (Some(Value::Null), Some(Value::Null)) => Ordering::Equal,
        (Some(Value::Bool(a)), Some(Value::Bool(b))) => a.cmp(b),
        (Some(Value::Int(a)), Some(Value::Int(b))) => a.cmp(b),
        (Some(Value::Int(a)), Some(Value::Float(b))) => (*a as f64).total_cmp(b),
        (Some(Value::Float(a)), Some(Value::Int(b))) => a.total_cmp(&(*b as f64)),
        (Some(Value::Float(a)), Some(Value::Float(b))) => a.total_cmp(b),
        (Some(Value::String(a)), Some(Value::String(b))) => a.cmp(b),
        (a, b) => format!("{a:?}").cmp(&format!("{b:?}")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{EdgeId, EdgeRecord, NodeId, Properties};
    fn sample() -> Graph {
        let mut g = Graph::new();
        for (id, label, name, age) in [(1, "Person", "Ada", 36), (2, "Person", "Grace", 45), (3, "Company", "Analytical", 10)] {
            let mut p = Properties::new(); p.insert("name".to_owned(), Value::String(name.to_owned())); p.insert("age".to_owned(), Value::Int(age));
            g.insert_node(NodeRecord::new(NodeId(id), vec![label.to_owned()], p).unwrap()).unwrap();
        }
        g.create_property_index("age").unwrap();
        g.insert_edge(EdgeRecord::new(EdgeId(1), NodeId(1), NodeId(2), "KNOWS", Properties::new()).unwrap()).unwrap();
        g
    }
    #[test] fn property_index_path_is_selected() {
        let g = sample(); let plan = AevQlPlan::compile(&g, "MATCH (n:Person) WHERE n.age = 36 RETURN n").unwrap();
        assert_eq!(plan.access_path(), AevQlAccessPath::PropertyIndex); assert_eq!(plan.execute_rows(&g).unwrap().len(), 1);
    }
    #[test] fn edge_pattern_matches_relationship_and_endpoint_labels() {
        let g = sample(); let rows = execute_rows(&g, "MATCH (a:Person)-[r:KNOWS]->(b:Person) RETURN a,b").unwrap();
        assert_eq!(rows.len(), 1); assert_eq!(rows[0].nodes["a"].id(), crate::NodeId(1)); assert_eq!(rows[0].nodes["b"].id(), crate::NodeId(2));
    }
    #[test] fn projection_ordering_and_limit_work() {
        let g = sample(); let rows = execute_rows(&g, "MATCH (n:Person) RETURN n.name ORDER BY n.age DESC LIMIT 1").unwrap();
        assert_eq!(rows.len(), 1); assert_eq!(rows[0].values["n.name"], Value::String("Grace".to_owned()));
    }
    #[test] fn invalid_alias_and_limit_are_rejected() {
        let g = sample(); assert!(execute_rows(&g, "MATCH (n:Person) RETURN n LIMIT 0").is_err());
        assert!(execute_rows(&g, "MATCH (n:Person) RETURN n ORDER BY x.age").is_err());
    }
}

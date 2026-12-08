//! Shared data types and contracts for AevDB.
//! Storage and networking implementations do not belong in this crate.

/// A stable identifier for a node within a database.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct NodeId(pub u64);

/// A stable identifier for an edge within a database.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct EdgeId(pub u64);

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn identifiers_are_distinct_types() {
        let node = NodeId(1);
        let edge = EdgeId(1);
        assert_eq!(node.0, edge.0);
    }
}

use dynamic_graphql::{SimpleObject, Union};
#[cfg(feature = "vectors")]
use raphtory::db::api::view::{IntoDynamic, StaticGraphViewOps};
#[cfg(feature = "vectors")]
use raphtory_vectors::DocumentEntity;

use super::{edge::GqlEdge, node::GqlNode};

#[derive(Union)]
#[graphql(name = "DocumentEntity")]
/// The node or edge a vector-index document was made from.
pub(crate) enum GqlDocumentEntity {
    /// The document was made from this node.
    Node(GqlNode),
    /// The document was made from this edge.
    Edge(GqlEdge),
}

impl<G: StaticGraphViewOps + IntoDynamic> From<DocumentEntity<G>> for GqlDocumentEntity {
    fn from(value: DocumentEntity<G>) -> Self {
        match value {
            DocumentEntity::Node(node) => Self::Node(GqlNode::from(node)),
            DocumentEntity::Edge(edge) => Self::Edge(GqlEdge::from(edge)),
        }
    }
}

/// Document in a vector graph
#[derive(SimpleObject)]
#[graphql(name = "Document")]
pub struct GqlDocument {
    /// The node or edge this document was made from.
    pub(crate) entity: GqlDocumentEntity,
    /// Content of the document.
    pub(crate) content: String,
    /// The document's embedding vector.
    pub(crate) embedding: Vec<f32>,
    /// Distance from the query (lower is closer); 0 for documents added without
    /// a query.
    pub(crate) score: f32,
}

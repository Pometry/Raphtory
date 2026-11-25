mod metadata;
mod props;
mod temporal_props;

pub use metadata::*;
pub use props::*;
pub use temporal_props::*;

use crate::{
    db::{
        api::{state::ops::DynNodeFilter, view::internal::DynamicGraph},
        graph::{
            edges::{DynEdgeItem, Edges},
            nodes::Nodes,
            path::PathFromNode,
        },
    },
    errors::GraphError,
    export::{
        edge_metadata, edge_updates, node_metadata, node_updates, path_node_metadata,
        path_node_updates, ArrowExportTable,
    },
};

/// A collection of nodes or edges whose properties and metadata we access.
#[derive(Clone)]
pub(crate) enum CollectionOf {
    Nodes(Nodes<'static, DynamicGraph, DynamicGraph, DynNodeFilter>),
    Path(PathFromNode<'static, DynamicGraph>),
    Edges(Edges<'static, DynamicGraph, DynEdgeItem>),
}

impl CollectionOf {
    /// The metadata arrow table of the collection.
    fn metadata_arrow_table(&self) -> Result<ArrowExportTable, GraphError> {
        match self {
            CollectionOf::Nodes(nodes) => node_metadata(nodes),
            CollectionOf::Path(path) => path_node_metadata(path),
            CollectionOf::Edges(edges) => edge_metadata(edges),
        }
    }

    /// The update arrow table of the collection, with times in epoch milliseconds.
    fn updates_arrow_table(&self, latest_only: bool) -> Result<ArrowExportTable, GraphError> {
        match self {
            CollectionOf::Nodes(nodes) => node_updates(nodes, latest_only, false),
            CollectionOf::Path(path) => path_node_updates(path, latest_only, false),
            CollectionOf::Edges(edges) => edge_updates(edges, latest_only, false),
        }
    }
}

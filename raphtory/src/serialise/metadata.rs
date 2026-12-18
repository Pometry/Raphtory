use crate::{
    db::api::view::internal::GraphView,
    errors::GraphError,
    prelude::{GraphViewOps, ParquetEncoder},
};
use raphtory_api::core::storage::graph_folder::{
    make_path_pointer, DataFolder, GraphFolder, GraphMetadata, GraphPaths, Metadata, GRAPH_PATH,
};
use std::fmt::Debug;

/// Build the [`GraphMetadata`] summary for a graph.
pub fn build_graph_metadata(graph: impl GraphView) -> GraphMetadata {
    GraphMetadata {
        node_count: graph.count_nodes(),
        edge_count: graph.count_edges(),
        graph_type: graph.graph_type(),
        is_diskgraph: graph.disk_storage_path().is_some(),
    }
}

/// Build the [`GraphMetadata`] summary when exporting a graph as parquet.
pub fn build_export_metadata(graph: impl GraphView) -> GraphMetadata {
    // Graphs exported as parquet are not disk graphs, regardless of the source graph.
    GraphMetadata {
        is_diskgraph: false,
        ..build_graph_metadata(graph)
    }
}

/// Encode `graph`'s data into a fresh directory inside `folder` and atomically point the folder's
/// metadata at it, deleting any previously-stored graph data.
pub fn replace_graph_in_folder(
    folder: &DataFolder,
    graph: impl ParquetEncoder + GraphView + Debug,
) -> Result<(), GraphError> {
    let data_path = folder.as_ref();
    let new_relative_graph_path = make_path_pointer(data_path, GRAPH_PATH)?;

    graph.encode_parquet(data_path.join(&new_relative_graph_path))?;

    let graph_meta = Metadata {
        path: new_relative_graph_path,
        meta: build_export_metadata(&graph),
        src_version: None,
        src_event_id: None,
    };

    folder.replace_graph_path(graph_meta)?;

    Ok(())
}

pub fn assert_metadata_correct<'graph>(folder: &GraphFolder, graph: &impl GraphViewOps<'graph>) {
    let metadata = folder.read_graph_meta().unwrap();
    assert_eq!(metadata.meta.node_count, graph.count_nodes());
    assert_eq!(metadata.meta.edge_count, graph.count_edges());
    assert_eq!(metadata.meta.graph_type, graph.graph_type());
}

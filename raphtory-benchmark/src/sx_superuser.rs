use raphtory::{
    arrow_loader::df_loaders::edges::ColumnNames, graph_loader::fetch_file,
    io::parquet_loaders::load_edges_from_parquet, prelude::*,
};
use raphtory_api::core::utils::hashing::calculate_hash;

/// Load the SNAP sx-superuser temporal network (src, dst, time) from the Raphtory data repo.
pub fn sx_superuser_graph() -> Graph {
    let path = fetch_file(
        "sx-superuser.parquet",
        true,
        "https://raw.githubusercontent.com/Raphtory/Data/main/sx-superuser.parquet",
        600,
    )
    .expect("Failed to download sx-superuser.parquet");
    let graph = Graph::new();
    load_edges_from_parquet(
        &graph,
        path,
        ColumnNames::new("time", None, "src", "dst", None),
        true,
        &[],
        &[],
        None,
        None,
        None,
        None,
    )
    .expect("Failed to load sx-superuser.parquet");
    graph
}

/// The sx-superuser graph with each edge assigned to one of `num_layers` layers by hashing its endpoints.
pub fn layered_sx_superuser_graph(num_layers: u64) -> Graph {
    let graph = Graph::new();
    for edge in sx_superuser_graph().edges().explode() {
        let (src, dst) = (edge.src().id(), edge.dst().id());
        let layer = (calculate_hash(&(&src, &dst)) % num_layers).to_string();
        graph
            .add_edge(edge.time().unwrap(), src, dst, NO_PROPS, Some(&layer))
            .expect("Failed to add edge");
    }
    graph
}

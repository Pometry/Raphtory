use raphtory::{
    arrow_loader::df_loaders::edges::ColumnNames, errors::GraphError,
    io::parquet_loaders::load_edges_from_parquet, prelude::*,
};
use std::path::{Path, PathBuf};

#[cfg(target_os = "macos")]
use tikv_jemallocator::Jemalloc;

#[cfg(target_os = "macos")]
#[global_allocator]
static GLOBAL: Jemalloc = Jemalloc;
/// Load ETH data from Parquet files into a Raphtory Graph.
fn load_eth_graph(parquet_path: &Path, graph: &Graph) -> Result<(), GraphError> {
    // ── Transactions (from_address -> to_address at block_timestamp) ─────
    load_edges_from_parquet(
        graph,
        parquet_path,
        ColumnNames::new("block_timestamp", None, "from_address", "to_address", None),
        true,
        &[
            "hash",
            "value",
            "gas",
            "gas_price",
            "receipt_gas_used",
            "receipt_status",
            "block_number",
            "transaction_index",
        ],
        &[],
        None,
        Some("eth"),
        None,
        None,
    )?;
    graph.flush()?;
    println!("  ✓ ETH edges");

    println!(
        "\n✅ Graph loaded: {} nodes, {} edges",
        graph.count_nodes(),
        graph.count_edges()
    );
    Ok(())
}

fn main() {
    let parquet_path = std::env::args()
        .nth(1)
        .map(PathBuf::from)
        .unwrap_or_else(|| panic!("Usage: snb_loader <data_dir>"));
    let graph_path = std::env::args()
        .nth(2)
        .map(PathBuf::from)
        .unwrap_or_else(|| parquet_path.join("..").join("graph"));
    if graph_path.exists() {
        let now = std::time::Instant::now();
        let graph = Graph::load(&graph_path).unwrap();
        println!(
            "Graph loaded from {graph_path:?} num nodes: {}, num edges: {}",
            graph.count_nodes(),
            graph.count_edges()
        );
        println!("Time taken: {:?}", now.elapsed());
    } else {
        let graph = Graph::new_at_path(&graph_path).unwrap();
        load_eth_graph(&parquet_path, &graph).unwrap()
    }
}

use criterion::{criterion_group, criterion_main, Criterion};
use raphtory_benchmark::{
    common::run_graph_ops_benches,
    sx_superuser::{layered_sx_superuser_graph, sx_superuser_graph},
};

pub fn graph(c: &mut Criterion) {
    let group_name = "analysis_graph";
    let graph = sx_superuser_graph();
    let layered_graph = layered_sx_superuser_graph(10);

    run_graph_ops_benches(c, group_name, graph, layered_graph);
}

criterion_group!(benches, graph);
criterion_main!(benches);

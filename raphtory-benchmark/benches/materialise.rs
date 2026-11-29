use criterion::{criterion_group, criterion_main, Criterion};
use raphtory_benchmark::common::bench_materialise;
use raphtory_benchmark::sx_superuser::sx_superuser_graph;

pub fn bench(c: &mut Criterion) {
    let graph = sx_superuser_graph();
    bench_materialise("materialise", c, || graph.clone());
}

criterion_group!(benches, bench);
criterion_main!(benches);

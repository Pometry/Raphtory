use criterion::{criterion_group, criterion_main, Criterion};
use raphtory_benchmark::common::run_encode_benchmark;
use raphtory_benchmark::sx_superuser::sx_superuser_graph;

fn bench(c: &mut Criterion) {
    let graph = sx_superuser_graph();
    let mut group = c.benchmark_group("encode_sx_superuser");
    group.sample_size(10);
    run_encode_benchmark(&mut group, graph);
    group.finish();
}

criterion_group!(benches, bench);
criterion_main!(benches);

#[cfg(feature = "vectors")]
pub mod vectors;

use criterion::{
    measurement::WallTime, BatchSize, Bencher, BenchmarkGroup, BenchmarkId, Criterion,
};
use rand::{distr::Uniform, seq::*, RngExt, SeedableRng};
use raphtory::{db::api::view::StaticGraphViewOps, prelude::*};
use raphtory_api::core::{storage::timeindex::AsTime, utils::logging::global_info_logger};
use std::{collections::HashSet, hint::black_box, iter};
use tempfile::TempDir;
use tracing::info;

fn make_index_gen() -> Box<dyn Iterator<Item = u64>> {
    let rng = rand::rng();
    let range = Uniform::new(u64::MIN, u64::MAX).unwrap();
    Box::new(rng.sample_iter(range))
}

fn make_time_gen() -> Box<dyn Iterator<Item = i64>> {
    let rng = rand::rng();
    let range = Uniform::new(i64::MIN, i64::MAX).unwrap();
    Box::new(rng.sample_iter(range))
}

pub fn bootstrap_graph(num_nodes: usize, as_gid: impl Fn(u64) -> GID) -> Graph {
    let graph = Graph::new();
    let mut indexes = make_index_gen();
    let mut times = make_time_gen();
    let num_edges = num_nodes / 2;
    for _ in 0..num_edges {
        let source = indexes.next().unwrap();
        let target = indexes.next().unwrap();
        let time = times.next().unwrap();
        graph
            .add_edge(time, as_gid(source), as_gid(target), NO_PROPS, None)
            .unwrap();
    }
    graph
}

pub fn bench<F>(
    group: &mut BenchmarkGroup<WallTime>,
    name: &str,
    parameter: Option<usize>,
    mut task: F,
) where
    F: FnMut(&mut Bencher<'_, WallTime>),
{
    match parameter {
        Some(parameter) => group.bench_with_input(
            BenchmarkId::new(name, parameter),
            &parameter,
            |b: &mut Bencher, _| task(b),
        ),
        None => group.bench_function(name, task),
    };
}

pub fn run_ingestion_benchmarks<F>(
    group: &mut BenchmarkGroup<WallTime>,
    mut make_graph: F,
    parameter: Option<usize>,
) where
    F: FnMut() -> Graph,
{
    let mut indexes = make_index_gen();
    let mut times = make_time_gen();
    let mut index_sample = || indexes.next().unwrap();
    let mut time_sample = || times.next().unwrap();

    bench(
        group,
        "existing node varying time",
        parameter,
        |b: &mut Bencher| {
            b.iter_batched_ref(
                || (make_graph(), time_sample()),
                |(g, t): &mut (Graph, i64)| g.add_node(*t, 0, NO_PROPS, None, None),
                BatchSize::SmallInput,
            )
        },
    );
    bench(
        group,
        "new node constant time",
        parameter,
        |b: &mut Bencher| {
            b.iter_batched_ref(
                || (make_graph(), index_sample()),
                |(g, v): &mut (Graph, u64)| g.add_node(0, *v, NO_PROPS, None, None),
                BatchSize::SmallInput,
            )
        },
    );
    bench(
        group,
        "existing edge varying time",
        parameter,
        |b: &mut Bencher| {
            b.iter_batched_ref(
                || (make_graph(), time_sample()),
                |(g, t)| g.add_edge(*t, 0, 0, NO_PROPS, None),
                BatchSize::SmallInput,
            )
        },
    );
    bench(
        group,
        "new edge constant time",
        parameter,
        |b: &mut Bencher| {
            b.iter_batched_ref(
                || (make_graph(), index_sample(), index_sample()),
                |(g, s, d)| g.add_edge(0, *s, *d, NO_PROPS, None),
                BatchSize::SmallInput,
            )
        },
    );
}

pub fn run_large_ingestion_benchmarks<F, F2>(
    group: &mut BenchmarkGroup<WallTime>,
    mut make_graph: F,
    mut make_graph_str: F2,
    parameter: Option<usize>,
) where
    F: FnMut() -> Graph,
    F2: FnMut() -> Graph,
{
    let updates = 1000;

    bench(
        group,
        "1k fixed edge updates with varying time",
        parameter,
        |b: &mut Bencher| {
            b.iter_batched_ref(
                || {
                    (
                        make_graph(),
                        make_time_gen().take(updates).collect::<Vec<i64>>(),
                    )
                },
                |(g, times)| {
                    for t in times.iter() {
                        g.add_edge(*t, 0, 0, NO_PROPS, None).unwrap();
                    }
                },
                BatchSize::SmallInput,
            )
        },
    );

    bench(
        group,
        "1k fixed edge updates with varying time and numeric string input",
        parameter,
        |b: &mut Bencher| {
            b.iter_batched_ref(
                || {
                    (
                        make_graph_str(),
                        make_time_gen().take(updates).collect::<Vec<i64>>(),
                    )
                },
                |(g, times)| {
                    for t in times.iter() {
                        g.add_edge(*t, "0", "0", NO_PROPS, None).unwrap();
                    }
                },
                BatchSize::SmallInput,
            )
        },
    );

    bench(
        group,
        "1k fixed edge updates with varying time and string input",
        parameter,
        |b: &mut Bencher| {
            b.iter_batched_ref(
                || {
                    (
                        make_graph_str(),
                        make_time_gen().take(updates).collect::<Vec<i64>>(),
                    )
                },
                |(g, times)| {
                    for t in times.iter() {
                        g.add_edge(*t, "test", "other", NO_PROPS, None).unwrap();
                    }
                },
                BatchSize::SmallInput,
            )
        },
    );

    bench(
        group,
        "1k random edge additions",
        parameter,
        |b: &mut Bencher| {
            b.iter_batched_ref(
                || {
                    (
                        make_graph(),
                        make_index_gen(),
                        make_index_gen(),
                        make_time_gen().take(updates).collect::<Vec<i64>>(),
                    )
                },
                |(g, src_gen, dst_gen, times)| {
                    for t in times.iter() {
                        g.add_edge(
                            *t,
                            src_gen.next().unwrap(),
                            dst_gen.next().unwrap(),
                            NO_PROPS,
                            None,
                        )
                        .unwrap();
                    }
                },
                BatchSize::SmallInput,
            )
        },
    );

    bench(
        group,
        "1k random edge additions with numeric string input",
        parameter,
        |b: &mut Bencher| {
            b.iter_batched_ref(
                || {
                    (
                        make_graph_str(),
                        make_index_gen().map(|v| v.to_string()),
                        make_index_gen().map(|v| v.to_string()),
                        make_time_gen().take(updates).collect::<Vec<i64>>(),
                    )
                },
                |(g, src_gen, dst_gen, times)| {
                    for t in times.iter() {
                        g.add_edge(
                            *t,
                            src_gen.next().unwrap(),
                            dst_gen.next().unwrap(),
                            NO_PROPS,
                            None,
                        )
                        .unwrap();
                    }
                },
                BatchSize::SmallInput,
            )
        },
    );
}

pub fn run_analysis_benchmarks<F, G>(
    group: &mut BenchmarkGroup<WallTime>,
    make_graph: F,
    parameter: Option<usize>,
) where
    F: Fn() -> G,
    G: StaticGraphViewOps,
{
    global_info_logger();
    // the setup reads its own view: a window or layer view keeps the masks its first count
    // resolves (unless RAPHTORY_VIEW_MASKS=0), so the timed views below start without them
    let setup = make_graph();
    info!(
        "Num layers {:?}, node count: {}, edge_count: {}",
        setup.unique_layers().count(),
        setup.count_nodes(),
        setup.count_edges()
    );
    let edges: HashSet<(GID, GID)> = setup.edges().id().collect();

    let edges_t = setup
        .edges()
        .explode()
        .into_iter()
        .map(|e| (e.src().id(), e.dst().id(), e.time().expect("need time")))
        .collect::<Vec<_>>();

    let nodes: HashSet<GID> = setup.nodes().id().collect();

    drop(setup);

    let graph = make_graph();
    let graph_cached = make_graph().cache_view();

    bench(group, "cache_view_build", parameter, |b: &mut Bencher| {
        b.iter(|| black_box(make_graph().cache_view()))
    });

    bench(group, "num_edges", parameter, |b: &mut Bencher| {
        b.iter(|| graph.count_edges())
    });

    bench(group, "num_edges_cached", parameter, |b: &mut Bencher| {
        b.iter(|| graph_cached.count_edges())
    });

    bench(group, "num_edges_temporal", parameter, |b: &mut Bencher| {
        b.iter(|| graph.count_temporal_edges())
    });

    bench(
        group,
        "num_edges_temporal_cached",
        parameter,
        |b: &mut Bencher| b.iter(|| graph_cached.count_temporal_edges()),
    );

    bench(group, "has_edge_existing", parameter, |b: &mut Bencher| {
        let mut rng = rand::rng();
        let (src, dst) = edges
            .iter()
            .choose(&mut rng)
            .expect("has_edge_existing: non-empty graph (graph().edges().iter() is empty)");
        b.iter(|| graph.has_edge(src, dst))
    });

    bench(
        group,
        "has_edge_existing_cached",
        parameter,
        |b: &mut Bencher| {
            let mut rng = rand::rng();
            let (src, dst) = edges
                .iter()
                .choose(&mut rng)
                .expect("has_edge_existing: non-empty graph (graph().edges().iter() is empty)");
            b.iter(|| graph_cached.has_edge(src, dst))
        },
    );

    bench(
        group,
        "has_edge_nonexisting",
        parameter,
        |b: &mut Bencher| {
            let mut rng = rand::rng();
            let edge = loop {
                let edge: (&GID, &GID) = (
                    nodes.iter().choose(&mut rng).expect("has_edge_nonexisting: non-empty graph (graph().nodes().id().iter() is empty)"),
                    nodes.iter().choose(&mut rng).expect("has_edge_nonexisting: non-empty graph (graph().nodes().id().iter() is empty)"),
                );
                if !edges.contains(&(edge.0.clone(), edge.1.clone())) {
                    break edge;
                }
            };
            b.iter(|| graph.has_edge(edge.0, edge.1))
        },
    );

    bench(
        group,
        "has_edge_nonexisting_cached",
        parameter,
        |b: &mut Bencher| {
            let mut rng = rand::rng();
            let edge = loop {
                let edge: (&GID, &GID) = (
                    nodes.iter().choose(&mut rng).expect("has_edge_nonexisting: non-empty graph (graph().nodes().id().iter() is empty)"),
                    nodes.iter().choose(&mut rng).expect("has_edge_nonexisting: non-empty graph (graph().nodes().id().iter() is empty)"),
                );
                if !edges.contains(&(edge.0.clone(), edge.1.clone())) {
                    break edge;
                }
            };
            b.iter(|| graph_cached.has_edge(edge.0, edge.1))
        },
    );

    bench(group, "active edge", parameter, |b: &mut Bencher| {
        let mut rng = rand::rng();
        let (edge, active_t) = edges_t
            .choose(&mut rng)
            .and_then(|(src, dst, t)| graph.edge(src, dst).map(|e| (e, t.t())))
            .expect("active edge");
        b.iter(|| {
            edge.window(active_t.saturating_sub(5), active_t + 5)
                .explode_layers()
                .iter()
                .for_each(|e| {
                    black_box(e);
                });
        });
    });

    bench(group, "active edge_cached", parameter, |b: &mut Bencher| {
        let mut rng = rand::rng();
        let (edge, active_t) = edges_t
            .choose(&mut rng)
            .and_then(|(src, dst, t)| graph_cached.edge(src, dst).map(|e| (e, t.t())))
            .expect("active edge");
        b.iter(|| {
            edge.window(active_t.saturating_sub(5), active_t + 5)
                .explode_layers()
                .iter()
                .for_each(|e| {
                    black_box(e);
                });
        });
    });

    bench(group, "edge has layer", parameter, |b: &mut Bencher| {
        let mut rng = rand::rng();
        let edge = edges
            .iter()
            .choose(&mut rng)
            .and_then(|(src, dst)| graph.edge(src, dst))
            .expect("active edge");

        let layers = graph.unique_layers().collect::<Vec<_>>();
        b.iter(|| {
            for name in layers.iter() {
                black_box(edge.has_layer(name));
            }
        });
    });

    bench(
        group,
        "edge has layer_cached",
        parameter,
        |b: &mut Bencher| {
            let mut rng = rand::rng();
            let edge = edges
                .iter()
                .choose(&mut rng)
                .and_then(|(src, dst)| graph_cached.edge(src, dst))
                .expect("active edge");

            let layers = graph_cached.unique_layers().collect::<Vec<_>>();
            b.iter(|| {
                for name in layers.iter() {
                    black_box(edge.has_layer(name));
                }
            });
        },
    );

    bench(group, "num_nodes", parameter, |b: &mut Bencher| {
        b.iter(|| graph.count_nodes())
    });

    bench(group, "num_nodes_cached", parameter, |b: &mut Bencher| {
        b.iter(|| graph_cached.count_nodes())
    });

    bench(group, "has_node_existing", parameter, |b: &mut Bencher| {
        let mut rng = rand::rng();
        let v = nodes
            .iter()
            .choose(&mut rng)
            .expect("has_node_existing: non-empty graph (graph().nodes().id().iter() is empty)");
        b.iter(|| graph.has_node(v))
    });

    bench(
        group,
        "has_node_existing_cached",
        parameter,
        |b: &mut Bencher| {
            let mut rng = rand::rng();
            let v = nodes.iter().choose(&mut rng).expect(
                "has_node_existing: non-empty graph (graph().nodes().id().iter() is empty)",
            );
            b.iter(|| graph_cached.has_node(v))
        },
    );

    bench(
        group,
        "has_node_nonexisting",
        parameter,
        |b: &mut Bencher| {
            let mut rng = rand::rng();
            let v: u64 = loop {
                let v: u64 = rng.random();
                if !nodes.contains(&GID::U64(v)) {
                    break v;
                }
            };
            b.iter(|| graph.has_node(v))
        },
    );

    bench(
        group,
        "has_node_nonexisting_cached",
        parameter,
        |b: &mut Bencher| {
            let mut rng = rand::rng();
            let v: u64 = loop {
                let v: u64 = rng.random();
                if !nodes.contains(&GID::U64(v)) {
                    break v;
                }
            };
            b.iter(|| graph_cached.has_node(v))
        },
    );

    bench(group, "max_id", parameter, |b: &mut Bencher| {
        b.iter(|| graph.nodes().id().max())
    });

    bench(group, "max_id_cached", parameter, |b: &mut Bencher| {
        b.iter(|| graph_cached.nodes().id().max())
    });

    bench(group, "max_degree", parameter, |b: &mut Bencher| {
        b.iter(|| graph.nodes().degree().max())
    });

    bench(group, "max_degree_cached", parameter, |b: &mut Bencher| {
        b.iter(|| graph_cached.nodes().degree().max())
    });

    bench(group, "iterate_nodes", parameter, |b: &mut Bencher| {
        b.iter(|| {
            for n in graph.nodes() {
                black_box(n);
            }
        })
    });

    bench(
        group,
        "iterate_nodes_cached",
        parameter,
        |b: &mut Bencher| {
            b.iter(|| {
                for n in graph_cached.nodes() {
                    black_box(n);
                }
            })
        },
    );

    bench(group, "iterate_edges", parameter, |b: &mut Bencher| {
        b.iter(|| {
            for e in graph.edges() {
                black_box(e);
            }
        })
    });

    bench(
        group,
        "iterate_edges_cached",
        parameter,
        |b: &mut Bencher| {
            b.iter(|| {
                for e in graph_cached.edges() {
                    black_box(e);
                }
            })
        },
    );

    bench(
        group,
        "iterate_exploded_edges",
        parameter,
        |b: &mut Bencher| {
            b.iter(|| {
                for e in graph.edges() {
                    for ee in e.explode() {
                        black_box(ee);
                    }
                }
            })
        },
    );

    bench(
        group,
        "iterate_exploded_edges_cached",
        parameter,
        |b: &mut Bencher| {
            b.iter(|| {
                for e in graph_cached.edges() {
                    for ee in e.explode() {
                        black_box(ee);
                    }
                }
            })
        },
    );

    bench(
        group,
        "max_neighbour_degree",
        parameter,
        |b: &mut Bencher| {
            let v = graph
                .nodes()
                .into_iter()
                .next()
                .expect("graph should not be empty");
            b.iter(|| v.neighbours().degree().max())
        },
    );

    bench(
        group,
        "max_neighbour_degree_cached",
        parameter,
        |b: &mut Bencher| {
            let v = graph_cached
                .nodes()
                .into_iter()
                .next()
                .expect("graph should not be empty");
            b.iter(|| v.neighbours().degree().max())
        },
    );

    bench(group, "graph_latest", parameter, |b: &mut Bencher| {
        b.iter(|| graph.latest_time().expect("graph should not be empty"))
    });

    bench(
        group,
        "graph_latest_cached",
        parameter,
        |b: &mut Bencher| {
            b.iter(|| {
                graph_cached
                    .latest_time()
                    .expect("graph should not be empty")
            })
        },
    );
}

pub fn run_materialize<F, G>(
    group: &mut BenchmarkGroup<WallTime>,
    make_graph: F,
    parameter: Option<usize>,
) where
    F: Fn() -> G,
    G: StaticGraphViewOps,
{
    let graph = make_graph();
    bench(group, "materialize", parameter, |b: &mut Bencher| {
        b.iter(|| {
            let mg = graph.materialize();
            black_box(mg)
        })
    });
}

pub fn run_graph_ops_benches(
    c: &mut Criterion,
    graph_name: &str,
    graph: Graph,
    layered_graph: Graph,
) {
    let mut graph_group = c.benchmark_group(graph_name);
    let make_graph = || graph.clone();
    run_analysis_benchmarks(&mut graph_group, make_graph, None);
    graph_group.finish();
    bench_materialise(&format!("{graph_name}_materialise"), c, make_graph);

    let group_name = format!("{graph_name}_window_100");
    let make_graph = || graph.window(i64::MIN, i64::MAX);
    let mut graph_window_group_100 = c.benchmark_group(&group_name);
    // graph_window_group_100.sample_size(10);
    run_analysis_benchmarks(&mut graph_window_group_100, make_graph, None);
    graph_window_group_100.finish();
    bench_materialise(
        &format!("{graph_name}_window_100_materialise"),
        c,
        make_graph,
    );

    // graph windowed
    let group_name = format!("{graph_name}_window_10");
    let mut graph_window_group_10 = c.benchmark_group(&group_name);
    let latest = graph
        .latest_time()
        .expect("windowed graph latest time error: non-empty graph")
        .t();
    let earliest = graph
        .earliest_time()
        .expect("windowed graph earliest time error: non-empty graph")
        .t();
    let start = latest - (latest - earliest) / 10;
    // graph_window_group_10.sample_size(10);
    let make_graph = || graph.window(start, latest + 1);
    run_analysis_benchmarks(&mut graph_window_group_10, make_graph, None);
    graph_window_group_10.finish();
    bench_materialise(
        &format!("{graph_name}_window_10_materialise"),
        c,
        make_graph,
    );

    // A fresh window per iteration: a window view keeps its masks once answered, so the
    // groups below measure the answer once and then the masks. This is the cost of answering
    // a window, by window size. Compare criterion baselines
    // across storages and settings (benches/scripts/fresh_window_matrix.py in the root repo).
    let mut fresh = c.benchmark_group(format!("{graph_name}_fresh_window"));
    for (label, basis_points) in [
        ("100", 10_000),
        ("50", 5_000),
        ("30", 3_000),
        ("10", 1_000),
        ("1", 100),
        ("0_1", 10),
        ("0_01", 1),
    ] {
        // the last `basis_points` ten-thousandths of the time range
        let start = latest - (latest - earliest) * basis_points / 10_000;
        let window = || graph.window(start, latest + 1);
        fresh.bench_function(BenchmarkId::new("count_edges", label), |b| {
            b.iter(|| black_box(window().count_edges()))
        });
        fresh.bench_function(BenchmarkId::new("count_nodes", label), |b| {
            b.iter(|| black_box(window().count_nodes()))
        });
        fresh.bench_function(BenchmarkId::new("iterate_edges", label), |b| {
            b.iter(|| {
                window().edges().iter().for_each(|e| {
                    black_box(e);
                })
            })
        });
        fresh.bench_function(BenchmarkId::new("iterate_nodes", label), |b| {
            b.iter(|| {
                window().nodes().iter().for_each(|n| {
                    black_box(n);
                })
            })
        });
    }
    fresh.finish();

    // narrower windows, the last 1%, 0.1% and 0.01% of the time range: where answering a
    // window from a time index instead of scanning every row should start to pay. Compare
    // runs with and without `RAPHTORY_TIME_INDEX_READS=true` (criterion baselines).
    for (label, divisor) in [("1", 100), ("0_1", 1_000), ("0_01", 10_000)] {
        let start = latest - (latest - earliest) / divisor;
        let make_graph = || graph.window(start, latest + 1);
        let mut group = c.benchmark_group(format!("{graph_name}_window_{label}"));
        run_analysis_benchmarks(&mut group, make_graph, None);
        group.finish();
        bench_materialise(
            &format!("{graph_name}_window_{label}_materialise"),
            c,
            make_graph,
        );
    }

    // subgraph
    let mut rng = rand::rngs::StdRng::seed_from_u64(73);
    let nodes = (&&graph)
        .nodes()
        .into_iter()
        .sample(&mut rng, 1.max(graph.count_nodes() / 10))
        .into_iter()
        .flat_map(|n| iter::once(n.id()).chain(n.out_neighbours().id().next())) // at least one edge per node
        .collect::<Vec<_>>();
    let subgraph = graph.subgraph(nodes);
    let group_name = format!("{graph_name}_subgraph_10pc");
    let mut subgraph_10 = c.benchmark_group(&group_name);
    // subgraph_10.sample_size(10);

    let make_graph = || subgraph.clone();
    run_analysis_benchmarks(&mut subgraph_10, make_graph, None);
    subgraph_10.finish();
    bench_materialise(
        &format!("{graph_name}_subgraph_10pc_materialise"),
        c,
        make_graph,
    );

    // subgraph windowed
    let group_name = format!("{graph_name}_subgraph_10pc_windowed");
    let mut subgraph_10_windowed = c.benchmark_group(&group_name);
    let make_graph = || subgraph.window(start, latest + 1);
    run_analysis_benchmarks(&mut subgraph_10_windowed, make_graph, None);
    subgraph_10_windowed.finish();
    bench_materialise(
        &format!("{graph_name}_subgraph_10pc_windowed_materialise"),
        c,
        make_graph,
    );

    // layered graph windowed
    let graph = layered_graph;
    let group_name = format!("{graph_name}_window_50_layered");
    let mut graph_window_layered_group_50 = c.benchmark_group(&group_name);
    let latest = graph
        .latest_time()
        .expect("layered windowed graph latest time error: non-empty graph")
        .t();
    let earliest = graph
        .earliest_time()
        .expect("layered windowed graph earliest time error: non-empty graph")
        .t();
    let start = latest - (latest - earliest) / 2;
    let make_graph = || {
        graph
            .window(start, latest + 1)
            .layers(["0", "1", "2", "3", "4"])
            .unwrap()
    };
    run_analysis_benchmarks(&mut graph_window_layered_group_50, make_graph, None);
    graph_window_layered_group_50.finish();
    bench_materialise(
        &format!("{graph_name}_window_50_layered_materialise"),
        c,
        make_graph,
    );

    let graph = graph.persistent_graph();

    let group_name = format!("{graph_name}_persistent_window_50_layered");
    let mut graph_window_layered_group_50 = c.benchmark_group(&group_name);
    let latest = graph
        .latest_time()
        .expect("layered windowed persistent graph latest time error: non-empty graph")
        .t();
    let earliest = graph
        .earliest_time()
        .expect("layered windowed persistent graph earliest time error: non-empty graph")
        .t();
    let start = latest - (latest - earliest) / 2;
    let make_graph = || {
        graph
            .window(start, latest + 1)
            .layers(["0", "1", "2", "3", "4"])
            .unwrap()
    };
    run_analysis_benchmarks(&mut graph_window_layered_group_50, make_graph, None);
    graph_window_layered_group_50.finish();
    bench_materialise(
        &format!("{graph_name}_persistent_window_50_layered_materialise"),
        c,
        make_graph,
    );
}

pub fn run_encode_benchmark(group: &mut BenchmarkGroup<WallTime>, graph: Graph) {
    bench(group, "encode", None, |b: &mut Bencher| {
        b.iter_batched(
            || TempDir::new().unwrap(),
            |f| graph.encode(f.path()).unwrap(),
            BatchSize::NumIterations(100),
        );
    });
}

pub fn run_decode_benchmark(group: &mut BenchmarkGroup<WallTime>, graph: Graph) {
    let f = TempDir::new().unwrap();
    graph.encode(f.path()).unwrap();
    bench(group, "decode", None, |b| {
        b.iter(|| Graph::decode(f.path()).unwrap())
    })
}

pub fn bench_materialise<F, G>(name: &str, c: &mut Criterion, make_graph: F)
where
    F: Fn() -> G,
    G: StaticGraphViewOps,
{
    let mut mat_graph_group = c.benchmark_group(name);
    mat_graph_group.sample_size(10);
    run_materialize(&mut mat_graph_group, make_graph, None);
    mat_graph_group.finish();
}

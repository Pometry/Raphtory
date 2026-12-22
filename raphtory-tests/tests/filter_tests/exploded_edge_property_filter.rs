use itertools::Itertools;
use proptest::{arbitrary::any, proptest};
use raphtory::{
    core::entities::nodes::node_ref::AsNodeRef,
    db::{
        api::view::{Filter, IntoDynamic},
        graph::{
            assertions::{
                assert_graph_equal, assert_node_equal, assert_nodes_equal,
                assert_persistent_materialize_graph_equal,
            },
            views::{
                deletion_graph::PersistentGraph,
                filter::model::{ExplodedEdgeFilter, PropertyExprFactory},
            },
        },
    },
    prelude::*,
};
use raphtory_api::core::{entities::properties::prop::PropType, storage::timeindex::AsTime};
use raphtory_storage::{
    core_ops::CoreGraphOps,
    mutation::addition_ops::{GraphMutationOps, InternalAdditionOps},
};
use raphtory_tests::{
    assertions::assert_ok_or_missing_edges,
    utils::{
        build_edge_deletions, build_edge_list, build_edge_list_with_deletions,
        build_graph_from_edge_list, build_window, Update,
    },
};
use std::collections::HashMap;

fn build_filtered_graph(
    edges: &[(u64, u64, i64, String, i64)],
    filter: impl Fn(i64) -> bool,
) -> Graph {
    let g = Graph::new();
    for (index, (src, dst, t, str_prop, int_prop)) in edges.iter().enumerate() {
        if filter(*int_prop) {
            g.add_edge(
                (*t, index),
                *src,
                *dst,
                [
                    ("str_prop", Prop::str(str_prop.as_ref())),
                    ("int_prop", Prop::I64(*int_prop)),
                ],
                None,
            )
            .unwrap();
        }
    }
    if !edges.is_empty() {
        g.mutable().unwrap().resolve_layer(None);
    }
    g
}

fn build_filtered_nodes_graph(
    edges: &[(u64, u64, i64, String, i64)],
    filter: impl Fn(i64) -> bool,
) -> Graph {
    let g = Graph::new();
    let mutable = g.mutable().unwrap();
    for (src, dst, t, str_prop, int_prop) in edges {
        if filter(*int_prop) {
            g.add_edge(
                *t,
                *src,
                *dst,
                [
                    ("str_prop", str_prop.as_str().into()),
                    ("int_prop", Prop::I64(*int_prop)),
                ],
                None,
            )
            .unwrap();
        }
        mutable
            .atomic_add_node(src.as_node_ref(), None, false)
            .unwrap();
        mutable
            .atomic_add_node(dst.as_node_ref(), None, false)
            .unwrap();
    }
    if !edges.is_empty() {
        mutable.resolve_layer(None);
    }
    g
}

fn build_filtered_persistent_graph(
    edges: HashMap<(u64, u64), Vec<(i64, Update)>>,
    filter: impl Fn(i64) -> bool,
) -> (PersistentGraph, PersistentGraph) {
    let g = PersistentGraph::new();
    let g_filtered = PersistentGraph::new();
    if !edges.iter().all(|(_, v)| v.is_empty()) {
        g_filtered.mutable().unwrap().resolve_layer(None);
    }
    for ((src, dst), updates) in edges {
        for (t, update) in updates {
            match update {
                Update::Deletion => {
                    g.delete_edge(t, src, dst, None).unwrap();
                    g_filtered.delete_edge(t, src, dst, None).unwrap();
                }
                Update::Addition(str_prop, int_prop) => {
                    g.add_edge(
                        t,
                        src,
                        dst,
                        [
                            ("str_prop", str_prop.clone().into()),
                            ("int_prop", Prop::I64(int_prop)),
                        ],
                        None,
                    )
                    .unwrap();
                    if filter(int_prop) {
                        g_filtered
                            .add_edge(
                                t,
                                src,
                                dst,
                                [
                                    ("str_prop", str_prop.into()),
                                    ("int_prop", Prop::I64(int_prop)),
                                ],
                                None,
                            )
                            .unwrap();
                    } else {
                        g_filtered.delete_edge(t, src, dst, None).unwrap();
                        // properties still exist after filtering
                        let session = g_filtered.mutable().unwrap();
                        session
                            .resolve_edge_property("str_prop", PropType::Str, false)
                            .unwrap();
                        session
                            .resolve_edge_property("int_prop", PropType::I64, false)
                            .unwrap();
                    }
                }
            }
        }
    }
    (g, g_filtered)
}

#[test]
fn test_filter_gt_proptest() {
    proptest!(|(
        edges in build_edge_list(100, 100), v in any::<i64>()
    )| {
        let g = build_graph_from_edge_list(&edges);
        let filter = ExplodedEdgeFilter.property("int_prop").gt(v);
        assert_ok_or_missing_edges(&edges, g.filter(filter.clone()), |filtered| {
            let expected_filtered_g = build_filtered_graph(&edges, |vv| vv > v);
            assert_graph_equal(&filtered, &expected_filtered_g);
        });
    })
}

#[test]
fn test_filter_gt_persistent_proptest() {
    proptest!(|(
        edges in build_edge_list_with_deletions(100, 100), v in any::<i64>()
    )| {
        let (g, expected_filtered_g) = build_filtered_persistent_graph(edges, |vv| vv > v);
        let p = g.edge_meta().temporal_prop_mapper().get_id("int_prop");
        let filtered = g.filter(
                ExplodedEdgeFilter.property("int_prop").gt(v)
            );
        if p.is_some() {
            let filtered = filtered.unwrap();
            assert_graph_equal(&filtered, &expected_filtered_g);
        } else {
            assert!(filtered.is_err())
        }
    })
}

#[test]
fn test_one_edge() {
    let g = Graph::new();
    g.add_edge(0, 1, 2, [("int_prop", 0i64)], None).unwrap();
    let filtered = g
        .filter(ExplodedEdgeFilter.property("int_prop").gt(1i64))
        .unwrap();
    let gf = Graph::new();
    gf.mutable().unwrap().resolve_layer(None);
    assert_eq!(filtered.count_nodes(), 0);
    assert_eq!(filtered.count_edges(), 0);
    assert_graph_equal(&filtered, &gf);
}

#[test]
fn test_filter_ge_proptest() {
    proptest!(|(
        edges in build_edge_list(100, 100), v in any::<i64>()
    )| {
        let g = build_graph_from_edge_list(&edges);
        let filter = ExplodedEdgeFilter.property("int_prop").ge(v);
        assert_ok_or_missing_edges(&edges, g.filter(filter.clone()), |filtered| {
            let expected_filtered_g = build_filtered_graph(&edges, |vv| vv >= v);
            assert_graph_equal(&filtered, &expected_filtered_g);
        });
    })
}

#[test]
fn test_filter_ge_persistent_proptest() {
    proptest!(|(
        edges in build_edge_list_with_deletions(100, 100), v in any::<i64>()
    )| {
        let (g, expected_filtered_g) = build_filtered_persistent_graph(edges, |vv| vv >= v);
        let p = g.edge_meta().temporal_prop_mapper().get_id("int_prop");
        if p.is_some() {
        let filtered = g.filter(
            ExplodedEdgeFilter.property("int_prop").ge(v)
        ).unwrap();
        assert_graph_equal(&filtered, &expected_filtered_g);
        }

    })
}

#[test]
fn test_filter_persistent_single_filtered_edge() {
    let g = PersistentGraph::new();
    g.add_edge(0, 0, 0, [("test", 1i64)], None).unwrap();
    let gf = g
        .filter(ExplodedEdgeFilter.property("test").gt(1i64))
        .unwrap();

    assert_eq!(gf.count_edges(), 1);
    assert_eq!(gf.count_temporal_edges(), 0);

    let expected = PersistentGraph::new();
    expected.delete_edge(0, 0, 0, None).unwrap();
    //the property still exists!
    expected
        .mutable()
        .unwrap()
        .resolve_edge_property("test", PropType::I64, false)
        .unwrap();

    assert_graph_equal(&gf, &expected);
}

#[test]
fn test_filter_lt_proptest() {
    proptest!(|(
        edges in build_edge_list(100, 100), v in any::<i64>()
    )| {
        let g = build_graph_from_edge_list(&edges);
        let filter = ExplodedEdgeFilter.property("int_prop").lt(v);
        assert_ok_or_missing_edges(&edges, g.filter(filter.clone()), |filtered| {
            let expected_filtered_g = build_filtered_graph(&edges, |vv| vv < v);
            assert_graph_equal(&filtered, &expected_filtered_g);
        });
    })
}

#[test]
fn test_filter_lt_persistent_proptest() {
    proptest!(|(
        edges in build_edge_list_with_deletions(100, 100), v in any::<i64>()
    )| {
        let (g, expected_filtered_g) = build_filtered_persistent_graph(edges, |vv| vv < v);
        let p = g.edge_meta().temporal_prop_mapper().get_id("int_prop");
        let filtered = g.filter(
                ExplodedEdgeFilter.property("int_prop").lt(v)
            );
        if p.is_some() {
            let filtered = filtered.unwrap();
        assert_graph_equal(&filtered, &expected_filtered_g);
        } else {
            assert!(filtered.is_err())
        }
    })
}

#[test]
fn test_filter_le_proptest() {
    proptest!(|(
        edges in build_edge_list(100, 100), v in any::<i64>()
    )| {
        let g = build_graph_from_edge_list(&edges);
        let filter = ExplodedEdgeFilter.property("int_prop").le(v);
        assert_ok_or_missing_edges(&edges, g.filter(filter.clone()), |filtered| {
            let expected_filtered_g = build_filtered_graph(&edges, |vv| vv <= v);
            assert_graph_equal(&filtered, &expected_filtered_g);
        });
    })
}

#[test]
fn test_filter_le_persistent_proptest() {
    proptest!(|(
        edges in build_edge_list_with_deletions(100, 100), v in any::<i64>()
    )| {
        let (g, expected_filtered_g) = build_filtered_persistent_graph(edges, |vv| vv <= v);
        let p = g.edge_meta().temporal_prop_mapper().get_id("int_prop");
        let filtered = g.filter(
                ExplodedEdgeFilter.property("int_prop").le(v)
            );
        if p.is_some() {
            let filtered = filtered.unwrap();
        assert_graph_equal(&filtered, &expected_filtered_g);
        } else {
            assert!(filtered.is_err())
        }
    })
}

#[test]
fn test_filter_eq_proptest() {
    proptest!(|(
        edges in build_edge_list(100, 100), v in any::<i64>()
    )| {
        let g = build_graph_from_edge_list(&edges);
        let filter = ExplodedEdgeFilter.property("int_prop").eq(v);
        assert_ok_or_missing_edges(&edges, g.filter(filter.clone()), |filtered| {
            let expected_filtered_g = build_filtered_graph(&edges, |vv| vv == v);
            assert_graph_equal(&filtered, &expected_filtered_g);
        });
    })
}

#[test]
fn test_filter_eq_one_edge() {
    let g = Graph::new();
    g.add_edge(0, 0, 0, [("int_prop", Prop::I64(0))], None)
        .unwrap();
    let filter = ExplodedEdgeFilter.property("int_prop").eq(0i64);
    assert_graph_equal(&g.filter(filter.clone()).unwrap(), &g);
}

#[test]
fn test_filter_eq_persistent_proptest() {
    proptest!(|(
        edges in build_edge_list_with_deletions(100, 100), v in any::<i64>()
    )| {
        let (g, expected_filtered_g) = build_filtered_persistent_graph(edges, |vv| vv == v);
        let p = g.edge_meta().temporal_prop_mapper().get_id("int_prop");
        let filtered = g.filter(
                ExplodedEdgeFilter.property("int_prop").eq(v)
            );
        if p.is_some() {
            let filtered = filtered.unwrap();
        assert_graph_equal(&filtered, &expected_filtered_g);
        } else {
            assert!(filtered.is_err())
        }
    })
}

#[test]
fn test_filter_ne_proptest() {
    proptest!(|(
        edges in build_edge_list(100, 100), v in any::<i64>()
    )| {
        let g = build_graph_from_edge_list(&edges);
        let filter = ExplodedEdgeFilter.property("int_prop").ne(v);
        assert_ok_or_missing_edges(&edges, g.filter(filter), |filtered| {
            let expected_filtered_g = build_filtered_graph(&edges, |vv| vv != v);
            assert_graph_equal(&filtered, &expected_filtered_g);
        });
    })
}

#[test]
fn test_filter_ne_persistent_proptest() {
    proptest!(|(
        edges in build_edge_list_with_deletions(100, 100), v in any::<i64>()
    )| {
        let (g, expected_filtered_g) = build_filtered_persistent_graph(edges, |vv| vv != v);
        let p = g.edge_meta().temporal_prop_mapper().get_id("int_prop");
        let filtered = g.filter(
                ExplodedEdgeFilter.property("int_prop").ne(v)
            );
        if p.is_some() {
            let filtered = filtered.unwrap();
        assert_graph_equal(&filtered, &expected_filtered_g);
        } else {
            assert!(filtered.is_err())
        }
    })
}

#[test]
fn test_filter_window_proptest() {
    proptest!(|(
        edges in build_edge_list(100, 100), v in any::<i64>(), (start, end) in build_window()
    )| {
        let g = build_graph_from_edge_list(&edges);
        let filter = ExplodedEdgeFilter.property("int_prop").eq(v);
        assert_ok_or_missing_edges(&edges, g.filter(filter.clone()), |filtered| {
            let expected_filtered_g = build_filtered_graph(&edges, |vv| vv == v);
            assert_graph_equal(&filtered.window(start, end), &expected_filtered_g.window(start, end));
        });
    });
}

#[test]
fn test_filter_window_persistent_proptest() {
    proptest!(|(
        edges in build_edge_list_with_deletions(100, 100), v in any::<i64>(), (start, end) in build_window()
    )| {
        let (g, expected_filtered_g) = build_filtered_persistent_graph(edges, |vv| vv >= v);
        let p = g.edge_meta().temporal_prop_mapper().get_id("int_prop");
        let filtered = g.filter(
                ExplodedEdgeFilter.property("int_prop").ge(v)
            );
        if p.is_some() {
            let filtered = filtered.unwrap();
        assert_graph_equal(&filtered.window(start, end), &expected_filtered_g.window(start, end));
        } else {
            assert!(filtered.is_err())
        }
    })
}

#[test]
fn test_filter_materialise_is_consistent_proptest() {
    proptest!(|(
        edges in build_edge_list(100, 100), v in any::<i64>()
    )| {
        let g = build_graph_from_edge_list(&edges);
        let filter = ExplodedEdgeFilter.property("int_prop").eq(v);
        assert_ok_or_missing_edges(&edges, g.filter(filter.clone()), |filtered| {
            let mat = filtered.materialize().unwrap();
            assert_graph_equal(&filtered, &mat);
        });
    })
}

#[test]
fn test_filter_persistent_materialise_is_consistent_proptest() {
    proptest!(|(
        edges in build_edge_list_with_deletions(100, 100), v in any::<i64>()
    )| {
        let (g, expected) = build_filtered_persistent_graph(edges, |vv| vv >= v);
        let p = g.edge_meta().temporal_prop_mapper().get_id("int_prop");
        let filtered = g.filter(
                ExplodedEdgeFilter.property("int_prop").ge(v)
            );
        if p.is_some() {
            let filtered = filtered.unwrap();
        let mat = filtered.materialize().unwrap();
        assert_graph_equal(&filtered, &mat);
        assert_graph_equal(&expected, &mat);
        } else {
            assert!(filtered.is_err())
        }
    })
}

#[test]
fn test_filter_on_nodes_proptest() {
    proptest!(|(
        edges in build_edge_list(100, 100), v in any::<i64>()
    )| {
        let g = build_graph_from_edge_list(&edges);
        let filter = ExplodedEdgeFilter.property("int_prop").eq(v);
        assert_ok_or_missing_edges(&edges, g.nodes().filter(filter.clone()), |filtered| {
            let expected_filtered_g = build_filtered_nodes_graph(&edges, |vv| vv == v);
            assert_nodes_equal(&filtered, &expected_filtered_g.nodes());
        });
    })
}

#[test]
fn test_filter_on_nodes_simple() {
    let edges = [(1u64, 2u64, 0i64, "a".to_string(), 10i64)];
    let v = -1;
    let g = build_graph_from_edge_list(&edges);
    let filter = ExplodedEdgeFilter.property("int_prop").eq(v);
    assert_ok_or_missing_edges(&edges, g.nodes().filter(filter.clone()), |filtered| {
        let expected_filtered_g = build_filtered_nodes_graph(&edges, |vv| vv == v);
        assert_nodes_equal(&filtered, &expected_filtered_g.nodes());
    });
}

#[test]
fn test_filter_on_node_proptest() {
    proptest!(|(
        edges in build_edge_list(100, 2), v in any::<i64>()
    )| {
        let g = build_graph_from_edge_list(&edges);
        if let Some(node) = g.node(0) {
            let filtered_node = node.filter(
                ExplodedEdgeFilter.property("int_prop").eq(v)
            ).unwrap();
            let expected_filtered_g = build_filtered_graph(&edges, |vv| vv == v);
            if filtered_node.degree() == 0 {
                // should be filtered out
                assert!(expected_filtered_g.node(0).is_none())
            } else {
                assert_node_equal(filtered_node, expected_filtered_g.node(0).unwrap())
            }
        }
    })
}

#[test]
fn test_filter_materialise_window_is_consistent_proptest() {
    proptest!(|(
        edges in build_edge_list(100, 100), v in any::<i64>(), (start, end) in build_window()
    )| {
        let g = build_graph_from_edge_list(&edges);
        let filter = ExplodedEdgeFilter.property("int_prop").eq(v);
        assert_ok_or_missing_edges(&edges, g.filter(filter.clone()), |filtered| {
            let left = filtered.window(start, end);
            let right = filtered.window(start, end).materialize().unwrap();
            assert_graph_equal(&left, &right);
        });
    })
}

#[test]
fn test_persistent_graph() {
    let g = PersistentGraph::new();
    g.add_edge(0, 1, 2, [("int_prop", 0i64)], None).unwrap();
    g.delete_edge(2, 1, 2, None).unwrap();
    g.add_edge(5, 1, 2, [("int_prop", 5i64)], None).unwrap();
    g.delete_edge(7, 1, 2, None).unwrap();

    let edges = g
        .node(1)
        .unwrap()
        .filter(ExplodedEdgeFilter.property("int_prop").gt(1i64))
        .unwrap()
        .edges()
        .explode()
        .collect();
    println!("{:?}", edges);

    assert_eq!(edges.len(), 1);
    let gf = g
        .filter(ExplodedEdgeFilter.property("int_prop").gt(1i64))
        .unwrap();
    let gfm = gf.materialize().unwrap();

    assert_graph_equal(&gf, &gfm); // check materialise is consistent
}

#[test]
fn test_persistent_graph_explode_semantics() {
    let g = PersistentGraph::new();
    g.add_edge(0, 0, 1, [("test", 0i64)], None).unwrap();
    g.add_edge(2, 0, 1, [("test", 2i64)], None).unwrap();
    g.add_edge(5, 0, 1, [("test", 5i64)], None).unwrap();
    g.delete_edge(10, 0, 1, None).unwrap();

    let gf = g
        .filter(ExplodedEdgeFilter.property("test").ne(2i64))
        .unwrap();
    assert_eq!(
        gf.edges()
            .explode()
            .earliest_time()
            .map(|t_opt| t_opt.map(|t| t.t()))
            .collect_vec(),
        [Some(0i64), Some(5i64)]
    );
    assert_eq!(
        gf.edges()
            .explode()
            .latest_time()
            .map(|t_opt| t_opt.map(|t| t.t()))
            .collect_vec(),
        [Some(2i64), Some(10i64)]
    );
}

#[test]
fn test_persistent_graph_materialise_proptest() {
    proptest!(|(edges in build_edge_list(100, 100), edge_deletions in build_edge_deletions(100, 100), v in any::<i64>())| {
        let g = build_graph_from_edge_list(&edges);
        let g = g.persistent_graph();
        for (src, dst, t) in edge_deletions {
            g.delete_edge(t, src, dst, None).unwrap();
        }
        let filter = ExplodedEdgeFilter.property("int_prop").gt(v);
        assert_ok_or_missing_edges(&edges, g.filter(filter.clone()), |filtered| {
            let gfm = filtered.materialize().unwrap();
            assert_graph_equal(&filtered, &gfm)
        });
    })
}

#[test]
fn test_single_filtered_edge_persistent() {
    let g = PersistentGraph::new();
    g.add_edge(0, 0, 0, [("test", 0i64)], None).unwrap();
    let gf = g
        .filter(ExplodedEdgeFilter.property("test").gt(0i64))
        .unwrap();
    let gfm = gf.materialize().unwrap();
    assert_eq!(gf.node(0).unwrap().out_degree(), 1);
    assert_eq!(gfm.node(0).unwrap().out_degree(), 1);
    assert_graph_equal(&gf, &gfm);
}

#[test]
fn test_persistent_graph_materialise_window_proptest() {
    proptest!(|(edges in build_edge_list(100, 100), edge_deletions in build_edge_deletions(100, 100), v in any::<i64>(), (start, end) in build_window())| {
        let g = build_graph_from_edge_list(&edges);
        let g = g.persistent_graph();
        for (src, dst, t) in edge_deletions {
            g.delete_edge(t, src, dst, None).unwrap();
        }
        let filter = ExplodedEdgeFilter.property("int_prop").gt(v);
        assert_ok_or_missing_edges(&edges, g.window(start, end).filter(filter.clone()), |filtered| {
            let gwfm = filtered.materialize().unwrap();
            assert_persistent_materialize_graph_equal(&filtered, &gwfm);
        });
        assert_ok_or_missing_edges(&edges, g.filter(filter.clone()), |filtered| {
            let gfw = filtered.window(start, end);
            let gfwm = gfw.materialize().unwrap();
            assert_persistent_materialize_graph_equal(&gfw, &gfwm);
        });
    })
}

#[test]
fn test_persistent_failure() {
    let g = PersistentGraph::new();
    g.add_edge(-1, 0, 1, [("test", Prop::I32(-1))], None)
        .unwrap();
    g.add_edge(0, 0, 1, [("test", Prop::I32(1))], None).unwrap();

    let gwf = g
        .filter(ExplodedEdgeFilter.property("test").gt(0))
        .unwrap()
        .window(-1, 0);
    assert_eq!(gwf.count_nodes(), 0);
    assert_eq!(gwf.count_edges(), 0);
    let gm = gwf.materialize().unwrap();

    assert_persistent_materialize_graph_equal(&gwf, &gm);

    let gfw = g
        .window(-1, 0)
        .filter(ExplodedEdgeFilter.property("test").gt(0))
        .unwrap();
    assert_eq!(gfw.count_edges(), 0);
    let gm = gfw.materialize().unwrap();
    assert_persistent_materialize_graph_equal(&gfw, &gm);
}

/// ```text
/// time            0    1    10
/// a→b [x] w=10         ●          k = "kx"
/// a→b [y] w=1          ●          k = "ky"   (hidden by w > 5)
/// c→d [y] w=10         ●
/// window(0,10)    [=========)
/// ```
/// An exploded-edge filter that hides a→b's instance on layer y
/// hides y's metadata too, inside a window as well as without one, on the
/// filtered view and on its cache.
#[test]
fn windowed_metadata_of_a_filtered_view_keeps_its_layers() {
    let g = Graph::new();
    g.add_edge((1, 0), "a", "b", [("w", 10i64)], Some("x"))
        .unwrap();
    g.add_edge((1, 1), "a", "b", [("w", 1i64)], Some("y"))
        .unwrap();
    g.add_edge((1, 1), "c", "d", [("w", 10i64)], Some("y"))
        .unwrap();
    let ab = g.edge("a", "b").unwrap();
    ab.add_metadata([("k", "kx")], Some("x")).unwrap();
    ab.add_metadata([("k", "ky")], Some("y")).unwrap();

    let view = g.filter(ExplodedEdgeFilter.property("w").gt(5i64)).unwrap();
    let expected = Some(Prop::map([("x", "kx")]));
    for (label, v) in [
        ("filter", view.clone().into_dynamic()),
        ("cache_view", view.cache_view().into_dynamic()),
    ] {
        let e = v.edge("a", "b").unwrap();
        let layers: Vec<String> = e.layer_names().into_iter().map(|l| l.to_string()).collect();
        assert_eq!(layers, ["x"], "{label}");
        assert_eq!(e.metadata().get("k"), expected, "{label}");
        let windowed = v.window(0, 10).edge("a", "b").unwrap();
        assert_eq!(windowed.metadata().get("k"), expected, "{label}");
    }
}

#[test]
fn test_cache_view_keeps_deletions_persistent() {
    // an exploded filter never hides a deletion, so caching the filtered view must keep it
    let g = PersistentGraph::new();
    g.add_edge(1, "a", "b", [("w", 10i64)], None).unwrap();
    g.delete_edge(5, "a", "b", None).unwrap();

    let view = g.filter(ExplodedEdgeFilter.property("w").gt(5i64)).unwrap();
    let cached = view.cache_view();

    // the filtered view sees the deletion
    let e = view.edge("a", "b").unwrap();
    assert_eq!(e.deletions().t().collect(), vec![5]);
    assert!(e.is_deleted());
    assert_eq!(view.window(6, 10).count_edges(), 0);

    // the cached view must agree
    let e = cached.edge("a", "b").unwrap();
    assert_eq!(
        e.deletions().t().collect(),
        vec![5],
        "cache_view lost the deletion"
    );
    assert!(e.is_deleted(), "cache_view keeps a deleted edge alive");
    assert_eq!(
        cached.window(6, 10).count_edges(),
        0,
        "cache_view shows the edge after its deletion"
    );
}

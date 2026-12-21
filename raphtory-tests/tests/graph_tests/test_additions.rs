use ahash::HashSet;
use proptest::proptest;
use raphtory::{
    errors::GraphError,
    parquet_encoder::{
        DST_GID_COL, DST_VID_COL, EDGE_COL_ID, EVENT_ID_COL, LAYER_COL, LAYER_ID_COL, NODE_GID_COL,
        NODE_VID_COL, SRC_GID_COL, SRC_VID_COL, TIME_COL, TYPE_COL, TYPE_ID_COL,
    },
    prelude::*,
};
use raphtory_api::core::entities::properties::meta::{RESERVED_PROP_PREFIX, UI_PROP_PREFIX};
use raphtory_storage::{
    core_ops::CoreGraphOps,
    mutation::{addition_ops::InternalAdditionOps, MutationError},
};
use raphtory_tests::utils::{assert_valid_graph, generate_mutations, handle_update, TestInput};
use rayon::{prelude::*, ThreadPoolBuilder};
use storage::{
    api::{edges::EdgeSegmentOps, nodes::NodeSegmentOps},
    Args,
};

#[test]
fn test_concurrent_additions() {
    proptest!(|(
        graph_f in generate_mutations(0..=10, 0..=10, 0..=10, 0..=10, 0..=0, true, true),
        num_threads in 1..=10usize,
        num_free_segments in 1..=10usize,
        node_segment_size in 2..=10u32,
        edge_segment_size in 1..=10u32,
    )| {
        let TestInput { fixture, updates } = graph_f;
        let g = ThreadPoolBuilder::new()
            .num_threads(num_free_segments)
            .build()
            .unwrap()
            .install(|| {
                Graph::new_with_config(
                    Args::default()
                        .with_max_node_page_len(node_segment_size)
                        .with_max_edge_page_len(edge_segment_size),
                )
                .unwrap()
            });

        ThreadPoolBuilder::new()
            .num_threads(num_threads)
            .build()
            .unwrap()
            .install(|| {
                updates.0.into_par_iter().for_each(|mutation| {
                    handle_update(&g, mutation);
                });
            });

        assert_valid_graph(&fixture, &g);

        // check we haven't orphaned any free segments
        let storage = g.mutable().unwrap().storage();
        let free_node_segments: HashSet<_> = storage
            .nodes()
            .free_segments()
            .iter_slots()
            .map(|slot| *slot.read())
            .collect();

        for segment in storage.nodes().segments_iter() {
            // one free slot is possible as we add both endpoints of an edge to the same segment
            // if they are both new
            if segment.num_nodes() < node_segment_size - 1 {
                assert!(free_node_segments.contains(&segment.segment_id()));
            }
        }

        let free_edge_segments: HashSet<_> = storage
            .edges()
            .free_segments()
            .iter_slots()
            .map(|slot| *slot.read())
            .collect();

        for (_, segment) in storage.edges().segments().iter() {
            if segment.num_edges() < edge_segment_size {
                assert!(free_edge_segments.contains(&segment.segment_id()));
            }
        }
    });
}

fn is_reserved_name_error<T>(result: Result<T, GraphError>) -> bool {
    matches!(
        result,
        Err(GraphError::MutationError(MutationError::ReservedPropName(
            _
        )))
    )
}

#[test]
fn test_reserved_property_names() {
    let g = Graph::new();
    let reserved = [("_timestamp", 1i64)];
    assert!(is_reserved_name_error(
        g.add_node(1, 1, reserved, None, None)
    ));
    assert!(is_reserved_name_error(g.add_edge(1, 1, 2, reserved, None)));
    assert!(is_reserved_name_error(g.add_properties(1, reserved)));
    assert!(is_reserved_name_error(g.add_metadata(reserved)));
    let node = g.add_node(1, 1, NO_PROPS, None, None).unwrap();
    assert!(is_reserved_name_error(node.add_metadata(reserved)));
    let edge = g.add_edge(1, 1, 2, NO_PROPS, None).unwrap();
    assert!(is_reserved_name_error(edge.add_metadata(reserved, None)));
    assert!(g.node_meta().temporal_prop_mapper().keys().is_empty());

    // the UI stores its settings under "_ui_", so those are allowed
    let ui = [("_ui_style", 1i64)];
    g.add_node(1, 1, ui, None, None).unwrap();
    g.add_edge(1, 1, 2, ui, None).unwrap();
    g.add_properties(1, ui).unwrap();
    g.add_metadata(ui).unwrap();
    node.add_metadata([("_ui_pos", 1i64)]).unwrap();
    edge.add_metadata([("_ui_pos", 1i64)], None).unwrap();
}

#[test]
fn test_fixed_columns_use_reserved_prefix() {
    let columns = [
        NODE_GID_COL,
        NODE_VID_COL,
        TYPE_COL,
        TYPE_ID_COL,
        TIME_COL,
        EVENT_ID_COL,
        SRC_VID_COL,
        DST_VID_COL,
        SRC_GID_COL,
        DST_GID_COL,
        EDGE_COL_ID,
        LAYER_COL,
        LAYER_ID_COL,
    ];
    assert!(columns
        .iter()
        .all(|col| col.starts_with(RESERVED_PROP_PREFIX) && !col.starts_with(UI_PROP_PREFIX)));
}

mod event_id_counter {
    use arrow::{
        array::{ArrayRef, Int64Array, StringArray, UInt64Array},
        datatypes::{DataType, Field, Schema},
        record_batch::RecordBatch,
    };
    use parquet::arrow::ArrowWriter;
    use raphtory::{
        arrow_loader::{
            dataframe::{DFChunk, DFView},
            df_loaders::{
                edge_props::load_edges_metadata_from_df,
                edges::{load_edges_from_df, ColumnNames},
                nodes::{load_node_props_from_df, load_nodes_from_df},
            },
        },
        core::storage::timeindex::EventTime,
        errors::GraphError,
        io::parquet_loaders::load_graph_props_from_parquet,
        prelude::*,
    };
    use raphtory_storage::core_ops::CoreGraphOps;
    use std::{fs::File, sync::Arc};

    /// Runs `f` and asserts that it moved the event id counter forward.
    #[track_caller]
    fn assert_increments<G: CoreGraphOps>(g: &G, label: &str, f: impl FnOnce()) {
        let before = g.read_event_id();
        f();
        let after = g.read_event_id();
        assert!(
            after > before,
            "{label}: event id counter did not increment (before: {before}, after: {after})"
        );
    }

    /// Runs `f`, asserts that it failed and that it did not move the event id counter.
    #[track_caller]
    fn assert_fails_without_increment<G: CoreGraphOps, T: std::fmt::Debug>(
        g: &G,
        label: &str,
        f: impl FnOnce() -> Result<T, GraphError>,
    ) {
        let before = g.read_event_id();
        let res = f();
        let after = g.read_event_id();
        assert!(
            res.is_err(),
            "{label}: expected update to fail, got {res:?}"
        );
        assert_eq!(
            before, after,
            "{label}: failed update moved the event id counter (before: {before}, after: {after})"
        );
    }

    /// Graph with an existing node "a" and edge "a" -> "b" on the default layer and layer "l".
    fn base_graph() -> Graph {
        let g = Graph::new();
        g.add_node(0, "a", NO_PROPS, None, None).unwrap();
        g.add_edge(0, "a", "b", NO_PROPS, None).unwrap();
        g.add_edge(0, "a", "b", NO_PROPS, Some("l")).unwrap();
        g
    }

    fn df_view(
        names: &[&str],
        cols: Vec<ArrayRef>,
    ) -> DFView<impl Iterator<Item = Result<DFChunk, GraphError>> + Send> {
        let num_rows = cols.first().map(|c| c.len());
        DFView::new(
            names.iter().map(|s| s.to_string()).collect(),
            std::iter::once(Ok(DFChunk::new(cols))),
            num_rows,
        )
    }

    fn u64s(values: &[u64]) -> ArrayRef {
        Arc::new(UInt64Array::from(values.to_vec()))
    }

    fn i64s(values: &[i64]) -> ArrayRef {
        Arc::new(Int64Array::from(values.to_vec()))
    }

    fn strs(values: &[&str]) -> ArrayRef {
        Arc::new(StringArray::from(values.to_vec()))
    }

    #[test]
    fn graph_additions_increment_event_id() {
        let g = base_graph();
        assert_increments(&g, "add_node", || {
            g.add_node(1, "c", NO_PROPS, None, None).unwrap();
        });
        assert_increments(&g, "add_node existing", || {
            g.add_node(1, "c", [("p", 1i64)], None, None).unwrap();
        });
        assert_increments(&g, "add_node with layer", || {
            g.add_node(1, "c", NO_PROPS, None, Some("l2")).unwrap();
        });
        assert_increments(&g, "add_node existing with layer", || {
            g.add_node(1, "c", NO_PROPS, None, Some("l2")).unwrap();
        });
        assert_increments(&g, "create_node", || {
            g.create_node(1, "d", NO_PROPS, None, None).unwrap();
        });
        assert_increments(&g, "add_edge", || {
            g.add_edge(1, "c", "d", NO_PROPS, None).unwrap();
        });
        assert_increments(&g, "add_edge existing", || {
            g.add_edge(1, "c", "d", [("p", 1i64)], Some("l")).unwrap();
        });
        assert_increments(&g, "delete_edge", || {
            g.delete_edge(2, "c", "d", None).unwrap();
        });
        assert_increments(&g, "delete_edge new edge", || {
            g.delete_edge(2, "x", "y", None).unwrap();
        });
        assert_increments(&g, "add_properties", || {
            g.add_properties(1, [("gp", 1i64)]).unwrap();
        });
        assert_increments(&g, "add_metadata", || {
            g.add_metadata([("gm", 1i64)]).unwrap();
        });
        assert_increments(&g, "update_metadata", || {
            g.update_metadata([("gm", 2i64)]).unwrap();
        });
    }

    #[test]
    fn persistent_graph_deletions_increment_event_id() {
        let g = PersistentGraph::new();
        g.add_edge(0, "a", "b", NO_PROPS, None).unwrap();
        assert_increments(&g, "delete_edge", || {
            g.delete_edge(1, "a", "b", None).unwrap();
        });
        let e = g.edge("a", "b").unwrap();
        assert_increments(&g, "edge.delete", || {
            e.delete(2, None).unwrap();
        });
    }

    #[test]
    fn node_updates_increment_event_id() {
        let g = base_graph();
        let n = g.node("a").unwrap();
        assert_increments(&g, "node.add_updates", || {
            n.add_updates(1, [("p", 1i64)], None).unwrap();
        });
        assert_increments(&g, "node.add_updates with layer", || {
            n.add_updates(1, NO_PROPS, Some("l")).unwrap();
        });
        assert_increments(&g, "node.add_metadata", || {
            n.add_metadata([("m", 1i64)]).unwrap();
        });
        assert_increments(&g, "node.update_metadata", || {
            n.update_metadata([("m", 2i64)]).unwrap();
        });
        assert_increments(&g, "node.set_node_type", || {
            n.set_node_type("t").unwrap();
        });
    }

    #[test]
    fn edge_updates_increment_event_id() {
        let g = base_graph();
        let e = g.edge("a", "b").unwrap();
        assert_increments(&g, "edge.add_updates", || {
            e.add_updates(1, [("p", 1i64)], None).unwrap();
        });
        assert_increments(&g, "edge.add_updates with layer", || {
            e.add_updates(1, NO_PROPS, Some("l")).unwrap();
        });
        assert_increments(&g, "edge.add_metadata", || {
            e.add_metadata([("m", 1i64)], None).unwrap();
        });
        assert_increments(&g, "edge.add_metadata with layer", || {
            e.add_metadata([("m", 1i64)], Some("l")).unwrap();
        });
        assert_increments(&g, "edge.update_metadata", || {
            e.update_metadata([("m", 2i64)], None).unwrap();
        });
        assert_increments(&g, "edge.delete", || {
            e.delete(2, None).unwrap();
        });
    }

    #[test]
    fn explicit_event_ids_increment_event_id() {
        // an explicit event id below the counter must still move the counter forward
        let mut event_id = 100;
        let g = Graph::new();
        let mut next_time = || {
            event_id -= 1;
            EventTime::new(1, event_id)
        };
        assert_increments(&g, "add_node indexed", || {
            g.add_node(next_time(), "a", NO_PROPS, None, None).unwrap();
        });
        assert_increments(&g, "add_edge indexed", || {
            g.add_edge(next_time(), "a", "b", NO_PROPS, None).unwrap();
        });
        assert_increments(&g, "delete_edge indexed", || {
            g.delete_edge(next_time(), "a", "b", None).unwrap();
        });
        assert_increments(&g, "add_properties indexed", || {
            g.add_properties(next_time(), [("gp", 1i64)]).unwrap();
        });
        let n = g.node("a").unwrap();
        assert_increments(&g, "node.add_updates indexed", || {
            n.add_updates(next_time(), NO_PROPS, None).unwrap();
        });
        let e = g.edge("a", "b").unwrap();
        assert_increments(&g, "edge.add_updates indexed", || {
            e.add_updates(next_time(), NO_PROPS, None).unwrap();
        });
        assert_increments(&g, "edge.delete indexed", || {
            e.delete(next_time(), None).unwrap();
        });

        // an explicit event id above the counter moves the counter past it
        let high = g.read_event_id() + 10;
        g.add_node(EventTime::new(1, high), "a", NO_PROPS, None, None)
            .unwrap();
        assert_eq!(g.read_event_id(), high + 1);
    }

    #[test]
    fn imports_increment_event_id() {
        let src = base_graph();
        src.node("a").unwrap().add_metadata([("m", 1i64)]).unwrap();

        let g = Graph::new();
        assert_increments(&g, "import_node", || {
            g.import_node(&src.node("a").unwrap(), false).unwrap();
        });
        assert_increments(&g, "import_edge", || {
            g.import_edge(&src.edge("a", "b").unwrap(), false).unwrap();
        });
    }

    #[test]
    fn df_loaders_increment_event_id() {
        // the loaders below use integer node ids
        let g = Graph::new();
        g.add_edge(0, 10, 11, NO_PROPS, None).unwrap();

        for secondary_index in [None, Some("si")] {
            assert_increments(&g, "load_nodes_from_df", || {
                load_nodes_from_df(
                    df_view(
                        &["time", "si", "id", "p"],
                        vec![i64s(&[1, 2]), u64s(&[0, 0]), u64s(&[10, 11]), i64s(&[1, 2])],
                    ),
                    "time",
                    secondary_index,
                    "id",
                    &["p"],
                    &[],
                    None,
                    None,
                    None,
                    &g,
                    true,
                    None,
                    None,
                    None,
                )
                .unwrap();
            });

            for delete in [false, true] {
                assert_increments(&g, "load_edges_from_df", || {
                    load_edges_from_df(
                        df_view(
                            &["time", "si", "src", "dst"],
                            vec![
                                i64s(&[1, 2]),
                                u64s(&[0, 0]),
                                u64s(&[10, 11]),
                                u64s(&[11, 12]),
                            ],
                        ),
                        ColumnNames::new("time", secondary_index, "src", "dst", None),
                        true,
                        &[],
                        &[],
                        None,
                        None,
                        &g,
                        delete,
                    )
                    .unwrap();
                });
            }
        }

        assert_increments(&g, "load_node_props_from_df", || {
            load_node_props_from_df(
                df_view(&["id", "m"], vec![u64s(&[10, 11]), i64s(&[1, 2])]),
                "id",
                None,
                None,
                None,
                None,
                &["m"],
                None,
                &g,
                false,
                None,
                None,
            )
            .unwrap();
        });

        assert_increments(&g, "load_edges_metadata_from_df", || {
            load_edges_metadata_from_df(
                df_view(
                    &["src", "dst", "m"],
                    vec![u64s(&[10, 11]), u64s(&[11, 12]), i64s(&[1, 2])],
                ),
                ColumnNames::new("", None, "src", "dst", None),
                true,
                &["m"],
                None,
                None,
                &g,
            )
            .unwrap();
        });
    }

    #[test]
    fn graph_props_loader_increments_event_id() {
        let g = base_graph();
        let dir = tempfile::tempdir().unwrap();

        let schema = Arc::new(Schema::new(vec![
            Field::new("time", DataType::Int64, false),
            Field::new("si", DataType::UInt64, false),
            Field::new("p", DataType::Int64, false),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![i64s(&[1, 2]), u64s(&[0, 0]), i64s(&[1, 2])],
        )
        .unwrap();
        let path = dir.path().join("graph_props.parquet");
        let mut writer = ArrowWriter::try_new(File::create(&path).unwrap(), schema, None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();

        for secondary_index in [None, Some("si")] {
            assert_increments(&g, "load_graph_props_from_parquet properties", || {
                load_graph_props_from_parquet(
                    &g,
                    &path,
                    "time",
                    secondary_index,
                    &["p"],
                    &[],
                    None,
                    None,
                )
                .unwrap();
            });
        }
        assert_increments(&g, "load_graph_props_from_parquet metadata", || {
            load_graph_props_from_parquet(&g, &path, "time", None, &[], &["p"], None, None)
                .unwrap();
        });
    }

    /// Graph with typed properties and metadata on the graph, node "a", and edge "a" -> "b"
    /// (on the default layer and layer "l"), and node type "t" on "a".
    fn typed_graph() -> Graph {
        let g = base_graph();
        g.add_properties(0, [("gp", 1i64)]).unwrap();
        g.add_metadata([("gm", 1i64)]).unwrap();
        let n = g.node("a").unwrap();
        n.add_updates(0, [("p", 1i64)], None).unwrap();
        n.add_metadata([("m", 1i64)]).unwrap();
        n.set_node_type("t").unwrap();
        let e = g.edge("a", "b").unwrap();
        e.add_updates(0, [("p", 1i64)], None).unwrap();
        e.add_metadata([("m", 1i64)], None).unwrap();
        g
    }

    #[test]
    fn failed_graph_additions_do_not_increment_event_id() {
        let g = typed_graph();
        assert_fails_without_increment(&g, "add_node invalid time", || {
            g.add_node("not a time", "c", NO_PROPS, None, None)
        });
        assert_fails_without_increment(&g, "add_node prop type mismatch", || {
            g.add_node(1, "a", [("p", "str")], None, None)
        });
        assert_fails_without_increment(&g, "add_node new node prop type mismatch", || {
            g.add_node(1, "c", [("p", "str")], None, None)
        });
        assert_fails_without_increment(&g, "add_node node type change", || {
            g.add_node(1, "a", NO_PROPS, Some("other"), None)
        });
        assert_fails_without_increment(&g, "create_node existing", || {
            g.create_node(1, "a", NO_PROPS, None, None)
        });
        assert_fails_without_increment(&g, "add_edge invalid time", || {
            g.add_edge("not a time", "a", "b", NO_PROPS, None)
        });
        assert_fails_without_increment(&g, "add_edge prop type mismatch", || {
            g.add_edge(1, "a", "b", [("p", "str")], None)
        });
        assert_fails_without_increment(&g, "add_edge new edge prop type mismatch", || {
            g.add_edge(1, "c", "d", [("p", "str")], Some("l"))
        });
        assert_fails_without_increment(&g, "delete_edge invalid time", || {
            g.delete_edge("not a time", "a", "b", None)
        });
        assert_fails_without_increment(&g, "add_properties invalid time", || {
            g.add_properties("not a time", [("gp", 2i64)])
        });
        assert_fails_without_increment(&g, "add_properties prop type mismatch", || {
            g.add_properties(1, [("gp", "str")])
        });
        assert_fails_without_increment(&g, "add_metadata existing", || {
            g.add_metadata([("gm", 2i64)])
        });
        assert_fails_without_increment(&g, "add_metadata type mismatch", || {
            g.add_metadata([("gm2", 1i64), ("gm", 2i64)])
        });
        assert_fails_without_increment(&g, "update_metadata type mismatch", || {
            g.update_metadata([("gm", "str")])
        });
    }

    #[test]
    fn failed_node_updates_do_not_increment_event_id() {
        let g = typed_graph();
        let n = g.node("a").unwrap();
        assert_fails_without_increment(&g, "node.add_updates invalid time", || {
            n.add_updates("not a time", NO_PROPS, None)
        });
        assert_fails_without_increment(&g, "node.add_updates prop type mismatch", || {
            n.add_updates(1, [("p", "str")], None)
        });
        assert_fails_without_increment(
            &g,
            "node.add_updates prop type mismatch with layer",
            || n.add_updates(1, [("p", "str")], Some("l")),
        );
        assert_fails_without_increment(&g, "node.add_metadata existing", || {
            n.add_metadata([("m", 2i64)])
        });
        assert_fails_without_increment(&g, "node.add_metadata type mismatch", || {
            n.add_metadata([("m", "str")])
        });
        assert_fails_without_increment(&g, "node.update_metadata type mismatch", || {
            n.update_metadata([("m", "str")])
        });
        assert_fails_without_increment(&g, "node.set_node_type change", || {
            n.set_node_type("other")
        });
    }

    #[test]
    fn failed_edge_updates_do_not_increment_event_id() {
        let g = typed_graph();
        let e = g.edge("a", "b").unwrap();
        assert_fails_without_increment(&g, "edge.add_updates invalid time", || {
            e.add_updates("not a time", NO_PROPS, None)
        });
        assert_fails_without_increment(&g, "edge.add_updates prop type mismatch", || {
            e.add_updates(1, [("p", "str")], None)
        });
        assert_fails_without_increment(
            &g,
            "edge.add_updates prop type mismatch with layer",
            || e.add_updates(1, [("p", "str")], Some("l")),
        );
        assert_fails_without_increment(&g, "edge.add_metadata existing", || {
            e.add_metadata([("m", 2i64)], None)
        });
        assert_fails_without_increment(&g, "edge.add_metadata type mismatch", || {
            e.add_metadata([("m", "str")], Some("l"))
        });
        assert_fails_without_increment(&g, "edge.add_metadata missing layer", || {
            e.add_metadata([("m2", 1i64)], Some("missing"))
        });
        assert_fails_without_increment(&g, "edge.update_metadata type mismatch", || {
            e.update_metadata([("m", "str")], None)
        });
        assert_fails_without_increment(&g, "edge.update_metadata missing layer", || {
            e.update_metadata([("m", 2i64)], Some("missing"))
        });
        assert_fails_without_increment(&g, "edge.delete invalid time", || {
            e.delete("not a time", None)
        });
    }

    #[test]
    fn failed_imports_do_not_increment_event_id() {
        let src = typed_graph();
        let g = typed_graph();
        assert_fails_without_increment(&g, "import_node existing", || {
            g.import_node(&src.node("a").unwrap(), false)
        });
        assert_fails_without_increment(&g, "import_edge existing", || {
            g.import_edge(&src.edge("a", "b").unwrap(), false)
        });

        let other = Graph::new();
        other.add_node(0, "a", [("p", "str")], None, None).unwrap();
        other.add_node(0, "z", [("p", "str")], None, None).unwrap();
        assert_fails_without_increment(&g, "import_node prop type mismatch", || {
            g.import_node(&other.node("z").unwrap(), false)
        });
        assert_fails_without_increment(&g, "import_node force prop type mismatch", || {
            g.import_node(&other.node("a").unwrap(), true)
        });
    }
}

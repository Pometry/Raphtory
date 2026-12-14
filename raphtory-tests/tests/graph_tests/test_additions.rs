use ahash::HashSet;
use proptest::proptest;
use raphtory::prelude::*;
use raphtory_storage::mutation::addition_ops::InternalAdditionOps;
use raphtory_tests::utils::{assert_valid_graph, generate_mutations, GraphMutation, TestInput};
use rayon::{prelude::*, ThreadPoolBuilder};
use storage::{
    api::{edges::EdgeSegmentOps, nodes::NodeSegmentOps},
    Args,
};

#[test]
fn test_concurrent_additions() {
    proptest!(|(
        graph_f in generate_mutations(0..=10, 0..=10, 0..=10, 0..=10, 0),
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
                    match mutation {
                        GraphMutation::AddNode {
                            node,
                            time,
                            props,
                            node_type,
                            metadata,
                            layer,
                        } => {
                            g.add_node(
                                time,
                                node,
                                props,
                                node_type.as_deref(),
                                layer.as_deref(),
                            )
                            .unwrap()
                            .add_metadata(metadata)
                            .unwrap();
                        }
                        GraphMutation::AddEdge {
                            src,
                            dst,
                            time,
                            props,
                            metadata,
                            layer,
                        } => {
                            g.add_edge(time, src, dst, props, layer.as_deref())
                                .unwrap()
                                .add_metadata(metadata, None)
                                .unwrap();
                        }
                        GraphMutation::DeleteEdge { src, dst, time, layer } => {
                            g.delete_edge(time, src, dst, layer.as_deref()).unwrap();
                        }
                        GraphMutation::DropAndLoad => {}
                    }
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

mod event_id_counter {
    use arrow::{
        array::{ArrayRef, Int64Array, UInt64Array},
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
        let g = base_graph();
        assert!(g.read_event_id() > 0);
        let low = EventTime::new(1, 0);
        assert_increments(&g, "add_node indexed", || {
            g.add_node(low, "a", NO_PROPS, None, None).unwrap();
        });
        assert_increments(&g, "add_edge indexed", || {
            g.add_edge(low, "a", "b", NO_PROPS, None).unwrap();
        });
        assert_increments(&g, "delete_edge indexed", || {
            g.delete_edge(low, "a", "b", None).unwrap();
        });
        assert_increments(&g, "add_properties indexed", || {
            g.add_properties(low, [("gp", 1i64)]).unwrap();
        });
        let n = g.node("a").unwrap();
        assert_increments(&g, "node.add_updates indexed", || {
            n.add_updates(low, NO_PROPS, None).unwrap();
        });
        let e = g.edge("a", "b").unwrap();
        assert_increments(&g, "edge.add_updates indexed", || {
            e.add_updates(low, NO_PROPS, None).unwrap();
        });
        assert_increments(&g, "edge.delete indexed", || {
            e.delete(low, None).unwrap();
        });

        // an explicit event id above the counter moves the counter past it
        let high = g.read_event_id() + 10;
        g.add_node(EventTime::new(1, high), "a", NO_PROPS, None, None)
            .unwrap();
        assert_eq!(g.read_event_id(), high + 1);
        // and the same explicit event id again still increments
        assert_increments(&g, "add_node repeated indexed", || {
            g.add_node(EventTime::new(1, high), "a", NO_PROPS, None, None)
                .unwrap();
        });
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
}

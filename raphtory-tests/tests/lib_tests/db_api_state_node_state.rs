#[cfg(test)]
mod test {
    use raphtory::{
        algorithms::metrics::clustering_coefficient::local_clustering_coefficient_batch::LCCState,
        db::api::state::{
            AsOrderedNodeStateOps, GenericNodeState, NodeState, NodeStateOps, OrderedNodeStateOps,
        },
        errors::GraphError,
        prelude::*,
    };
    use std::collections::HashMap;

    #[test]
    fn new_empty_has_no_keys() {
        let g = Graph::new();
        g.add_node(0, "a", NO_PROPS, None, None).unwrap();

        let state: NodeState<f64, _> = NodeState::new_empty(g.clone());

        assert_eq!(state.len(), 0);
        assert!(state.get_by_node("a").is_none());
        assert_eq!(state.iter().count(), 0);
    }

    #[test]
    fn new_from_map_refuses_a_key_outside_the_view() {
        let g = Graph::new();
        g.add_node(0, "a", NO_PROPS, None, None).unwrap();
        let b = g.add_node(5, "b", NO_PROPS, None, None).unwrap().node;
        let view = g.window(0, 1);

        // one value, as many as the view has nodes, but for a node the view hides
        let result = NodeState::new_from_map(view, HashMap::from([(b, 1.0f64)]), |v| v);

        assert!(matches!(result, Err(GraphError::NodeMissingError(gid)) if gid == GID::from("b")));
    }

    #[test]
    fn generic_new_from_map_refuses_a_key_outside_the_view() {
        let g = Graph::new();
        g.add_node(0, "a", NO_PROPS, None, None).unwrap();
        let b = g.add_node(5, "b", NO_PROPS, None, None).unwrap().node;

        let result = GenericNodeState::new_from_map(
            g.window(0, 1),
            [(b, LCCState { lcc: 1.0 })],
            |value| value,
            None,
        );

        assert!(matches!(result, Err(GraphError::NodeMissingError(gid)) if gid == GID::from("b")));
    }

    #[test]
    fn float_state() {
        let g = Graph::new();
        g.add_node(0, 0, NO_PROPS, None, None).unwrap();
        let float_state = NodeState::new_from_values(g.clone(), [0.0f64]);
        let int_state = NodeState::new_from_values(g.clone(), [1i64]);
        let min_float = float_state.min_item().unwrap().1;
        let min_int = int_state.min_item().unwrap().1;
        assert_eq!(min_float, &0.0);
        assert_eq!(min_int, &1);
    }

    #[test]
    fn mean_does_not_wrap_on_a_large_total() {
        let g = Graph::new();
        for node in 0..3 {
            g.add_node(0, node, NO_PROPS, None, None).unwrap();
        }
        let state = NodeState::new_from_values(g.clone(), [i64::MAX; 3]);

        assert_eq!(state.mean(), i64::MAX as f64);
    }

    #[test]
    fn mean_of_an_empty_state_is_nan() {
        let state: NodeState<i64, _> = NodeState::new_empty(Graph::new());

        assert!(state.mean().is_nan());
    }

    fn assert_arrow_ids_read_back(g: &Graph) {
        let ids = g.nodes().id().arrow_compute().to_output_nodestate();
        assert_eq!(ids.len(), g.count_nodes());
        for node in g.nodes() {
            let row = ids.get_by_node(node.node).unwrap();
            assert_eq!(
                row["id"].as_ref().map(|id| &id.0),
                Some(&Prop::from(node.id()))
            );
        }
    }

    #[test]
    fn arrow_ids_read_back_as_the_node_ids() {
        let by_name = Graph::new();
        by_name.add_edge(1, "a", "b", NO_PROPS, None).unwrap();
        assert_arrow_ids_read_back(&by_name);

        let by_number = Graph::new();
        by_number.add_edge(1, 1, 2, NO_PROPS, None).unwrap();
        assert_arrow_ids_read_back(&by_number);

        assert_arrow_ids_read_back(&Graph::new());
    }
}

#[cfg(test)]
mod index_subset_test {
    use proptest::prelude::*;
    use raphtory::{core::entities::VID, db::api::state::*};
    use raphtory_api::core::storage::segmented_bitset::SegmentedBitset;
    use rayon::prelude::*;
    use std::{collections::BTreeSet, sync::Arc};
    use storage::state::StateIndex;

    /// Strides from one id per segment to more ids than the tests use.
    const STRIDES: [usize; 3] = [1, 3, 64];

    fn model(keys: &[usize]) -> Vec<VID> {
        let keys: BTreeSet<usize> = keys.iter().copied().collect();
        keys.into_iter().map(VID).collect()
    }

    fn segmented(keys: &[usize], stride: usize) -> Index<VID> {
        let keys = model(keys).into_iter().map(|vid| vid.0);
        Index::from_segmented(SegmentedBitset::frozen_from_sorted(stride, keys), true)
    }

    fn partial(keys: &[usize]) -> Index<VID> {
        keys.iter().map(|k| VID(*k)).collect()
    }

    fn full(len: usize) -> Index<VID> {
        Index::Full(Arc::new(StateIndex::new([len], len as u32)))
    }

    /// Every representation pairing must agree with `BTreeSet::is_subset`.
    #[test]
    fn agrees_with_a_set_reference() {
        proptest!(|(
            a in proptest::collection::vec(0usize..12, 0..8),
            b in proptest::collection::vec(0usize..12, 0..8),
        )| {
            let want = BTreeSet::from_iter(a.iter().copied())
                .is_subset(&BTreeSet::from_iter(b.iter().copied()));
            prop_assert_eq!(partial(&a).is_subset(&partial(&b)), want, "partial/partial");
            for stride in STRIDES {
                let (x, y) = (segmented(&a, stride), segmented(&b, stride));
                prop_assert_eq!(x.is_subset(&y), want, "segmented/segmented {}", stride);
                prop_assert_eq!(x.is_subset(&partial(&b)), want, "segmented/partial {}", stride);
                prop_assert_eq!(partial(&a).is_subset(&y), want, "partial/segmented {}", stride);
            }
        });
    }

    #[test]
    fn segmented_owned_iteration_agrees_with_a_list() {
        proptest!(|(
            a in proptest::collection::vec(0usize..300_000, 0..60),
            steps in proptest::collection::vec((any::<bool>(), 0usize..8), 0..30),
            stride in prop::sample::select(vec![1usize, 1_000, 1 << 20]),
        )| {
            let IndexIntoIter::Segmented(mut iter) = segmented(&a, stride).into_iter() else {
                unreachable!("a segmented index walks as a bitset")
            };
            let mut reference = model(&a).into_iter();
            for (from_back, n) in steps {
                let (got, want) = if from_back {
                    (iter.nth_back(n), reference.nth_back(n))
                } else {
                    (iter.nth(n), reference.nth(n))
                };
                prop_assert_eq!(got, want);
                prop_assert_eq!(iter.len(), reference.len());
                prop_assert_eq!(iter.clone().collect::<Vec<_>>(), reference.clone().collect::<Vec<_>>());
                prop_assert_eq!(iter.clone().rev().collect::<Vec<_>>(), reference.clone().rev().collect::<Vec<_>>());
            }
            prop_assert_eq!(iter.collect::<Vec<_>>(), reference.collect::<Vec<_>>());
        });
    }

    /// A segmented index behaves like the sorted set of its keys.
    #[test]
    fn segmented_agrees_with_a_model() {
        proptest!(|(
            a in proptest::collection::vec(0usize..40, 0..20),
            b in proptest::collection::vec(0usize..40, 0..20),
            probe in 0usize..45,
            stride in prop::sample::select(STRIDES.to_vec()),
        )| {
            let s = segmented(&a, stride);
            let want = model(&a);
            let keys = |index: &Index<VID>| index.iter().collect::<Vec<_>>();
            let key_set = |index: &Index<VID>| BTreeSet::from_iter(index.iter());

            prop_assert_eq!(s.len(), want.len());
            prop_assert_eq!(keys(&s), want.clone());
            prop_assert_eq!(s.clone().into_iter().collect::<Vec<_>>(), want.clone());
            prop_assert_eq!(s.clone().into_iter().nth(probe), want.get(probe).copied());
            prop_assert_eq!(s.par_iter().collect::<Vec<_>>(), want.iter().copied().enumerate().collect::<Vec<_>>());
            prop_assert_eq!(s.clone().into_par_iter().collect::<Vec<_>>(), want.clone());
            prop_assert_eq!(s.index(&VID(probe)), want.iter().position(|vid| *vid == VID(probe)));
            prop_assert_eq!(s.value(probe), want.get(probe).copied());
            prop_assert_eq!(s.contains(&VID(probe)), want.contains(&VID(probe)));
            prop_assert!(s.dynamically_exact());
            prop_assert!(!s.clone().into_inexact().dynamically_exact());

            let (a_set, b_set): (BTreeSet<VID>, BTreeSet<VID>) =
                (want.iter().copied().collect(), model(&b).into_iter().collect());
            let all: BTreeSet<VID> = (0..40).map(VID).collect();
            // `(other, its keys, exact when combined either way: ∩, ∪)`
            let others = [
                (segmented(&b, stride), b_set.clone(), "segmented", (true, true)),
                (partial(&b), b_set.clone(), "partial", (false, false)),
                (full(40), all, "full", (true, false)),
            ];
            for (other, other_set, name, (meet_exact, join_exact)) in others {
                let meet: BTreeSet<VID> = a_set.intersection(&other_set).copied().collect();
                let join: BTreeSet<VID> = a_set.union(&other_set).copied().collect();
                prop_assert_eq!(key_set(&s.intersection(&other)), meet.clone(), "segmented ∩ {}", name);
                prop_assert_eq!(key_set(&other.intersection(&s)), meet, "{} ∩ segmented", name);
                prop_assert_eq!(key_set(&s.union(&other)), join.clone(), "segmented ∪ {}", name);
                prop_assert_eq!(key_set(&other.union(&s)), join, "{} ∪ segmented", name);
                prop_assert_eq!(s.intersection(&other).dynamically_exact(), meet_exact, "exactness of segmented ∩ {}", name);
                prop_assert_eq!(s.union(&other).dynamically_exact(), join_exact, "exactness of segmented ∪ {}", name);
            }
        });
    }

    /// Many segments, with gaps so positions and keys differ.
    #[test]
    fn segmented_parallel_iteration_keeps_order_across_splits() {
        let keys: Vec<usize> = (0..300_000).filter(|k| k % 3 != 1).collect();
        let expected: Vec<VID> = keys.iter().map(|k| VID(*k)).collect();
        let index = segmented(&keys, 1_000);

        assert_eq!(index.clone().into_par_iter().collect::<Vec<_>>(), expected);
        assert_eq!(
            index.par_iter().collect::<Vec<_>>(),
            expected.iter().copied().enumerate().collect::<Vec<_>>()
        );
        // tiny pieces, so nearly every key sits next to a split
        assert_eq!(
            index
                .clone()
                .into_par_iter()
                .with_max_len(7)
                .collect::<Vec<_>>(),
            expected
        );
        assert_eq!(
            index
                .clone()
                .into_par_iter()
                .rev()
                .with_max_len(7)
                .collect::<Vec<_>>(),
            expected.iter().rev().copied().collect::<Vec<_>>()
        );
        // indexed operations, which the parquet encoder relies on
        assert_eq!(
            index.into_par_iter().chunks(1_000).collect::<Vec<_>>(),
            expected
                .chunks(1_000)
                .map(<[VID]>::to_vec)
                .collect::<Vec<_>>()
        );
    }

    #[test]
    fn full_is_only_contained_by_full() {
        assert!(full(4).is_subset(&full(4)));
        // conservatively false even though these do hold every key of a
        // 3-node graph: `Full` makes no claim about the other side's contents
        assert!(!full(3).is_subset(&segmented(&[0, 1, 2], 3)));
        assert!(!full(3).is_subset(&partial(&[0, 1, 2])));
        // and `Full` contains everything
        assert!(segmented(&[0, 1], 3).is_subset(&full(4)));
        assert!(partial(&[0, 1]).is_subset(&full(4)));
    }

    #[test]
    #[should_panic(expected = "different strides")]
    fn segmented_indexes_of_different_strides_do_not_combine() {
        segmented(&[1], 3).intersection(&segmented(&[1], 64));
    }
}

#[cfg(test)]
mod index_par_iter_test {
    use proptest::prelude::*;
    use raphtory::db::api::state::Index;
    use raphtory_api::core::storage::segmented_bitset::SegmentedBitset;
    use rayon::prelude::*;
    use std::sync::Arc;
    use storage::state::StateIndex;

    fn indexes(chunk_sizes: &[usize], max_page_len: u32) -> Vec<Index<usize>> {
        let full = Index::Full(Arc::new(StateIndex::new(
            chunk_sizes.iter().copied(),
            max_page_len,
        )));
        let keys: Vec<usize> = full.iter().collect();
        let segmented = |stride| {
            let keys = SegmentedBitset::frozen_from_sorted(stride, keys.iter().copied());
            Index::from_segmented(keys, false)
        };
        vec![
            Index::from_iter(keys.iter().rev().copied()),
            segmented(max_page_len as usize),
            segmented(3),
            full,
        ]
    }

    #[test]
    fn matches_sequential_iter() {
        proptest!(|(
            chunk_sizes in prop::collection::vec(0usize..8, 0..10),
            max_len in 1usize..4,
        )| {
            for index in indexes(&chunk_sizes, 8) {
                let expected: Vec<usize> = index.iter().collect();

                let par: Vec<usize> = index.clone().into_par_iter().collect();
                prop_assert_eq!(&par, &expected);

                let rev: Vec<usize> = index.clone().into_par_iter().rev().collect();
                prop_assert_eq!(rev, expected.iter().rev().copied().collect::<Vec<_>>());

                let enumerated: Vec<(usize, usize)> = index.par_iter().collect();
                prop_assert_eq!(enumerated, expected.iter().copied().enumerate().collect::<Vec<_>>());

                // force the producer to split into small pieces, drained from either end
                let split: Vec<usize> = index.clone().into_par_iter().with_max_len(max_len).collect();
                prop_assert_eq!(&split, &expected);
                let split_rev: Vec<usize> =
                    index.clone().into_par_iter().rev().with_max_len(max_len).collect();
                prop_assert_eq!(split_rev, expected.iter().rev().copied().collect::<Vec<_>>());
            }
        });
    }
}

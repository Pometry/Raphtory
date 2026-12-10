#[cfg(test)]
mod test {
    use raphtory::{
        db::{
            api::{
                state::{
                    ops::{node::Degree, NodeOp},
                    LazyNodeState,
                },
                view::{IntoDynamic, NodeSortBy, NodeSortKey, Select},
            },
            graph::views::filter::model::node_filter::NodeFilter,
        },
        prelude::*,
    };
    use raphtory_api::core::{entities::VID, storage::timeindex::AsTime, Direction};
    use raphtory_storage::core_ops::CoreGraphOps;
    use std::sync::Arc;

    struct TestWrapper<Op: NodeOp>(Op);
    #[test]
    fn test_compile() {
        let g = Graph::new();
        g.add_edge(0, 0, 1, NO_PROPS, None).unwrap();
        let nodes = g.nodes();

        assert_eq!(nodes.degree().collect_vec(), [1, 1]);
        assert_eq!(nodes.after(1).degree().collect_vec(), [0, 0]);

        let g_dyn = g.clone().into_dynamic();

        let deg = Degree::new(g_dyn, Direction::BOTH);
        let arc_deg: Arc<dyn NodeOp<Output = usize>> = Arc::new(deg);

        let node_state_dyn = LazyNodeState::new(arc_deg.clone(), g.nodes());

        let dyn_deg: Vec<_> = node_state_dyn.iter_values().collect();
        assert_eq!(dyn_deg, [1, 1]);
        assert_eq!(arc_deg.apply(g.core_graph(), VID(0)), 1);

        let _test_struct = TestWrapper(arc_deg);
    }

    /// a has type A and is active at t=1, b has type B and is active at t=10.
    fn typed_nodes() -> Graph {
        let g = Graph::new();
        g.add_node(1, "a", NO_PROPS, Some("A"), None).unwrap();
        g.add_node(10, "b", NO_PROPS, Some("B"), None).unwrap();
        g
    }

    #[test]
    fn lookup_finds_a_member_outside_the_window() {
        let g = typed_nodes();
        let degree = g.nodes().window(0, 5).degree();

        assert_eq!(degree.len(), 2);
        assert_eq!(degree.get_by_node("b"), Some(0));
        let (node, value) = degree.get_by_index(1).unwrap();
        assert_eq!((node.name(), value), ("b".to_string(), 0));
    }

    #[test]
    fn lookup_skips_a_node_the_selection_excludes() {
        let g = typed_nodes();
        let by_type = g.nodes().type_filter(["A"]).degree();
        assert_eq!(by_type.get_by_node("b"), None);

        let by_name = g
            .nodes()
            .select(NodeFilter.name().eq("b"))
            .unwrap()
            .degree();
        assert_eq!(by_name.get_by_node("a"), None);
        let (node, _) = by_name.get_by_index(0).unwrap();
        assert_eq!(node.name(), "b");
        assert!(by_name.get_by_index(1).is_none());
    }

    #[test]
    fn computed_values_stay_with_their_nodes_on_a_sorted_collection() {
        let g = Graph::new();
        g.add_edge(1, "a", "b", NO_PROPS, None).unwrap();
        g.add_edge(2, "a", "c", NO_PROPS, None).unwrap();
        g.add_edge(3, "c", "d", NO_PROPS, None).unwrap();
        let sorted = g.nodes().sorted(&[NodeSortBy {
            reverse: true,
            key: NodeSortKey::Name,
        }]);

        let degree = sorted.degree().compute();
        let earliest = sorted.earliest_time().dt().compute_result_type().unwrap();
        for node in g.nodes() {
            assert_eq!(degree.get_by_node(node.node), Some(&node.degree()));
            assert_eq!(
                earliest.get_by_node(node.node),
                Some(&node.earliest_time().map(|t| t.dt().unwrap()))
            );
        }
    }

    #[test]
    fn computed_nodes_keep_the_window() {
        let g = Graph::new();
        g.add_edge(1, "a", "b", NO_PROPS, None).unwrap();
        g.add_edge(10, "a", "c", NO_PROPS, None).unwrap();
        let earliest = g.nodes().window(1, 5).earliest_time().dt();

        let computed = earliest.compute_result_type().unwrap();
        let valid = earliest.compute_valid_results();
        let a_degrees: Vec<_> = computed
            .iter()
            .chain(valid.iter())
            .filter(|(node, _)| node.name() == "a")
            .map(|(node, _)| node.degree())
            .collect();
        assert_eq!(a_degrees, [1, 1]);
    }
}

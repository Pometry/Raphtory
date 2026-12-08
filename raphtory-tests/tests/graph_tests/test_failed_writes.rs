//! What a write that fails part-way leaves in the graph.
use itertools::Itertools;
use raphtory::prelude::*;
use raphtory_storage::mutation::addition_ops::InternalAdditionOps;

/// A write that takes a row for a new node and then fails, before the node's id is stored,
/// leaves that row empty. Listing the nodes skips it, and the nodes written after it are listed.
// Fails today: listing the nodes panics with "GID should be present".
#[test]
fn a_row_taken_by_a_failed_node_write_is_skipped_when_listing() {
    let g = Graph::new();
    g.add_node(0, "a", NO_PROPS, None, None).unwrap();
    // what the failed write leaves: a row taken, with nothing stored in it
    let storage = g.mutable().unwrap().storage();
    drop(storage.nodes().reserve_and_lock_segment(1, None));
    g.add_node(1, "b", NO_PROPS, None, None).unwrap();
    let names = g.nodes().name().collect_vec();
    assert_eq!(names.into_iter().sorted().collect_vec(), ["a", "b"]);
    assert_eq!(g.count_nodes(), 2);
}

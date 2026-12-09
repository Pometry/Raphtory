//! Logged writes replayed into an empty graph: what they add, and the event ids that follow.

use crate::TemporalGraph;
use raphtory_api::core::{
    entities::{properties::prop::Prop, LayerId, EID, GID, VID},
    storage::timeindex::EventTime,
};
use raphtory_core::entities::{nodes::node_ref::NodeRef, GidRef, LayerIds};
use storage::{persist::strategy::PersistenceStrategy, wal::GraphReplay, Extension};

const LAYER: LayerId = LayerId(1);

fn empty() -> TemporalGraph {
    TemporalGraph::new(Extension::new(None, Default::default()).unwrap()).unwrap()
}

fn vid(graph: &TemporalGraph, name: &str) -> Option<VID> {
    graph.resolve_node_ref(NodeRef::External(GidRef::Str(name)))
}

fn add_node(graph: &TemporalGraph, lsn: u64, t: EventTime, name: &str, vid: usize) {
    let name = Some(GID::Str(name.into()));
    let props = vec![("p".to_owned(), 0, Prop::I64(1))];
    let layer = Some("_default".to_owned());
    let replayed =
        (&mut &*graph).replay_add_node(lsn, 0, t, name, VID(vid), None, props, layer, LAYER);
    replayed.unwrap();
}

fn add_edge(graph: &TemporalGraph, lsn: u64, t: EventTime, (src, dst): (usize, usize), eid: usize) {
    let layer = Some("_default".to_owned());
    let (src, dst) = (VID(src), VID(dst));
    let replayed = (&mut &*graph).replay_add_edge(
        lsn,
        0,
        t,
        None,
        src,
        None,
        dst,
        EID(eid),
        vec![],
        layer,
        LAYER,
    );
    replayed.unwrap();
}

/// Replayed writes add their nodes and edge under the ids the log gives, and leave the event id
/// counter one above the highest event id replayed, whatever order they came in, so a later write
/// never reuses one.
#[test]
fn replay_adds_what_the_log_holds_and_moves_the_event_ids_past_it() {
    let graph = empty();
    assert_eq!(graph.read_event_id(), 0);
    add_node(&graph, 1, EventTime(5, 41), "a", 0);
    assert_eq!(graph.read_event_id(), 42);
    add_node(&graph, 2, EventTime(6, 100), "b", 1);
    add_edge(&graph, 3, EventTime(7, 70), (0, 1), 0);
    // a lower event id does not lower the counter
    assert_eq!(graph.read_event_id(), 101);

    assert_eq!(vid(&graph, "a"), Some(VID(0)));
    assert_eq!(vid(&graph, "b"), Some(VID(1)));
    assert_eq!(graph.internal_num_nodes(&LayerIds::All), 2);
    assert_eq!(graph.internal_num_edges(&LayerIds::All), 1);
    assert_eq!(graph.graph_earliest_time(), Some(5));
    assert_eq!(graph.graph_latest_time(), Some(7));

    // The next write takes the next event id.
    assert_eq!(graph.storage().next_event_id(), 101);
}

/// A replayed event id of `usize::MAX` leaves the counter there: it does not wrap to zero.
#[test]
fn replaying_the_largest_event_id_does_not_wrap_the_counter() {
    let graph = empty();
    add_node(&graph, 1, EventTime(1, usize::MAX), "a", 0);
    assert_eq!(graph.read_event_id(), usize::MAX);
    add_node(&graph, 2, EventTime(2, 3), "b", 1);
    assert_eq!(graph.read_event_id(), usize::MAX);
}

use itertools::Itertools;
use raphtory::{
    db::{api::view::StaticGraphViewOps, graph::views::window_graph::WindowedGraph},
    prelude::TimeOps,
};

/// Returns the top k docs in descending order
pub(crate) fn find_top_k<'a, I, T>(elements: I, k: usize) -> impl Iterator<Item = (T, f32)> + 'a
where
    I: Iterator<Item = (T, f32)> + 'a,
    T: 'static,
{
    elements
        .sorted_by(|(_, distance1), (_, distance2)| distance1.partial_cmp(distance2).unwrap()) // asc ordering
        .take(k)
}

pub(super) fn apply_window<G: StaticGraphViewOps>(
    graph: &G,
    window: Option<(i64, i64)>,
) -> Option<WindowedGraph<G>> {
    window.map(|(start, end)| graph.window(start, end))
}

/// Last saved document hash per entity id, so a write that leaves the document unchanged can skip
/// the save: every save is a new lance fragment.
pub(crate) type DocHashes = std::sync::Arc<parking_lot::Mutex<std::collections::HashMap<u64, u64>>>;

pub(crate) fn doc_hash(doc: &str) -> u64 {
    twox_hash::XxHash3_64::oneshot(doc.as_bytes())
}

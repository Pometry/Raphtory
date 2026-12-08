//! A segment's node rows, bucket by bucket in time order, for walks that stop early (the
//! earliest or latest time of a view: docs/time-bounds-walk.md in the root repository).
//!
//! A segment gives one [`BucketSource`] per layer family and per part or head. Each yields
//! its buckets lazily, in time order; sources may overlap in time, so a walker orders them
//! by [`BucketSource::bound`]. A head is read in chunks under short read locks, never held
//! across calls: a writer holding one segment while it waits for another is never waiting
//! on a walk.

use crate::segments::node::segment::MemNodeSegment;
use raphtory_api::core::{
    entities::{LayerId, properties::meta::STATIC_GRAPH_LAYER_ID},
    storage::timeindex::{AsTime, EventTime},
};
use roaring::RoaringBitmap;
use std::collections::VecDeque;

/// Rows with an update at a timestamp in `lower..=upper`, as positions in their segment.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Bucket {
    pub lower: i64,
    pub upper: i64,
    pub rows: RoaringBitmap,
}

/// A source changed under the walk (its head was frozen into a new part): the walk has to
/// be answered another way.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Stale;

/// Which way a walk goes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TimeOrder {
    /// From the end of the span: for the latest time.
    NewestFirst,
    /// From the start of the span: for the earliest time.
    OldestFirst,
}

impl TimeOrder {
    pub fn newest_first(self) -> bool {
        self == TimeOrder::NewestFirst
    }
}

/// The timestamps `lo..=hi` a walk covers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TimeSpan {
    pub lo: i64,
    pub hi: i64,
}

/// Buckets in time order, lazily.
pub trait BucketSource {
    /// The timestamp the next bucket is ordered by, within the span: its `upper` newest
    /// first, its `lower` oldest first. `None` when there are no more.
    fn bound(&mut self) -> Result<Option<i64>, Stale>;

    /// The next bucket; `None` when there are no more.
    fn next_bucket(&mut self) -> Result<Option<Bucket>, Stale>;
}

pub type BoxedBuckets<'a> = Box<dyn BucketSource + 'a>;

/// `(layer, events, props)` of the families the node rows of `layers` are read from: each
/// selected layer's edge events and property updates, and the static layer's property
/// updates always (node history is there), as `TimeWindow::segment_rows` reads them.
pub fn node_families(layers: impl IntoIterator<Item = LayerId>) -> Vec<(LayerId, bool, bool)> {
    let mut families: Vec<_> = layers.into_iter().map(|id| (id, true, true)).collect();
    if !families.iter().any(|(id, _, _)| *id == STATIC_GRAPH_LAYER_ID) {
        families.push((STATIC_GRAPH_LAYER_ID, false, true));
    }
    families
}

/// Reads a head, under whatever lock it needs, for the length of one call.
pub trait HeadRead {
    fn read<R>(&self, f: impl FnOnce(&MemNodeSegment) -> R) -> Result<R, Stale>;
}

/// A head the caller already holds (a locked snapshot, or a frozen head, which never changes).
impl HeadRead for &MemNodeSegment {
    fn read<R>(&self, f: impl FnOnce(&MemNodeSegment) -> R) -> Result<R, Stale> {
        Ok(f(self))
    }
}

/// Entries copied from a head per lock.
const HEAD_CHUNK: usize = 1024;

/// One layer family of a head: every timestamp with an update is a bucket of its own.
pub struct HeadBuckets<H> {
    head: H,
    layer: LayerId,
    events: bool,
    props: bool,
    span: TimeSpan,
    order: TimeOrder,
    /// `(timestamp, position)` copied and not yet taken, in walk order.
    buffer: VecDeque<(i64, u32)>,
    /// Where the next copy starts (exclusive newest first, inclusive oldest first); `None`
    /// before the first.
    resume: Option<i64>,
    /// Nothing more to copy.
    drained: bool,
}

impl<H: HeadRead> HeadBuckets<H> {
    pub fn new(
        head: H,
        layer: LayerId,
        events: bool,
        props: bool,
        span: TimeSpan,
        order: TimeOrder,
    ) -> Self {
        Self {
            head,
            layer,
            events,
            props,
            span,
            order,
            buffer: VecDeque::new(),
            resume: None,
            drained: span.lo > span.hi || !(events || props),
        }
    }

    /// Copies the next chunk when the buffer is empty: at least [`HEAD_CHUNK`] entries, and
    /// always whole timestamps.
    fn fill(&mut self) -> Result<(), Stale> {
        if !self.buffer.is_empty() || self.drained {
            return Ok(());
        }
        let TimeSpan { lo, hi } = self.span;
        let newest_first = self.order.newest_first();
        let window = match (newest_first, self.resume) {
            (true, Some(t)) => EventTime::start(lo)..EventTime::start(t),
            (true, None) => EventTime::start(lo)..EventTime::end(hi),
            (false, Some(t)) => EventTime::start(t)..EventTime::end(hi),
            (false, None) => EventTime::start(lo)..EventTime::end(hi),
        };
        let (layer, events, props) = (self.layer, self.events, self.props);
        let (chunk, more) = self.head.read(|head| {
            let Some(container) = head.get_layer(layer) else {
                return (Vec::new(), false);
            };
            let properties = container.properties();
            let mut entries = properties
                .positions_in_time_order(props, events, window, newest_first)
                .peekable();
            let mut chunk = Vec::new();
            while let Some((t, pos)) = entries.next() {
                chunk.push((t.t(), pos.0));
                let next_t = entries.peek().map(|(next, _)| next.t());
                if chunk.len() >= HEAD_CHUNK && next_t != Some(t.t()) {
                    break;
                }
            }
            (chunk, entries.peek().is_some())
        })?;
        match chunk.last() {
            Some(&(t, _)) if more => {
                self.resume = match newest_first {
                    true => Some(t),
                    false => t.checked_add(1),
                };
                self.drained = self.resume.is_none();
            }
            _ => self.drained = true,
        }
        self.buffer.extend(chunk);
        Ok(())
    }
}

impl<H: HeadRead> BucketSource for HeadBuckets<H> {
    fn bound(&mut self) -> Result<Option<i64>, Stale> {
        self.fill()?;
        Ok(self.buffer.front().map(|(t, _)| *t))
    }

    fn next_bucket(&mut self) -> Result<Option<Bucket>, Stale> {
        self.fill()?;
        let Some(&(t, _)) = self.buffer.front() else {
            return Ok(None);
        };
        let mut rows = RoaringBitmap::new();
        while let Some(&(at, pos)) = self.buffer.front() {
            if at != t {
                break;
            }
            rows.insert(pos);
            self.buffer.pop_front();
        }
        Ok(Some(Bucket {
            lower: t,
            upper: t,
            rows,
        }))
    }
}

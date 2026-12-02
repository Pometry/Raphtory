use crate::entities::{nodes::structure::adjset::AdjSet, EID, VID};
use either::Either;
use itertools::Itertools;
use raphtory_api::core::Direction;
use serde::{Deserialize, Serialize};

#[derive(Debug, Serialize, Deserialize, PartialEq, Default)]
pub enum Adj {
    #[default]
    Solo,
    List {
        // local:
        out: AdjSet<VID, EID>,
        into: AdjSet<VID, EID>,
    },
}

impl Adj {
    pub fn get_edge(&self, v: VID, dir: Direction) -> Option<EID> {
        match self {
            Adj::Solo => None,
            Adj::List { out, into } => match dir {
                Direction::OUT => out.find(v),
                Direction::IN => into.find(v),
                Direction::BOTH => self
                    .get_edge(v, Direction::OUT)
                    .or_else(|| self.get_edge(v, Direction::IN)),
            },
        }
    }

    pub(crate) fn new_out(v: VID, e: EID) -> Self {
        Adj::List {
            out: AdjSet::new(v, e),
            into: AdjSet::default(),
        }
    }

    pub(crate) fn new_into(v: VID, e: EID) -> Self {
        Adj::List {
            into: AdjSet::new(v, e),
            out: AdjSet::default(),
        }
    }

    pub fn add_edge_into(&mut self, v: VID, e: EID) -> bool {
        match self {
            Adj::Solo => {
                *self = Self::new_into(v, e);
                true
            }
            Adj::List { into, .. } => into.push(v, e),
        }
    }

    /// As [`Self::add_edge_into`], but appends without keeping the in set sorted or checking for
    /// duplicates (see [`AdjSet::push_unsorted`]). Returns `true` if the in set may now be out
    /// of order.
    pub fn add_edge_into_unsorted(&mut self, v: VID, e: EID) -> bool {
        match self {
            Adj::Solo => {
                *self = Self::new_into(v, e);
                false
            }
            Adj::List { into, .. } => into.push_unsorted(v, e),
        }
    }

    /// Sorts the in set after [`Self::add_edge_into_unsorted`]; returns the duplicates removed.
    pub fn sort_dedup_into(&mut self) -> usize {
        match self {
            Adj::Solo => 0,
            Adj::List { into, .. } => into.sort_dedup(),
        }
    }

    /// Adds an edge in the out direction, creating a new adjacency if necessary.
    /// Returns `true` if the edge was added, `false` if it already exists.
    pub fn add_edge_out(&mut self, v: VID, e: EID) -> bool {
        match self {
            Adj::Solo => {
                *self = Self::new_out(v, e);
                true
            }
            Adj::List { out, .. } => out.push(v, e),
        }
    }

    pub fn out_iter(&self) -> impl Iterator<Item = (VID, EID)> + Send + Sync + '_ {
        match self {
            Adj::Solo => Either::Left(std::iter::empty()),
            Adj::List { out, .. } => Either::Right(out.iter()),
        }
    }

    pub fn inb_iter(&self) -> impl Iterator<Item = (VID, EID)> + Send + Sync + '_ {
        match self {
            Adj::Solo => Either::Left(std::iter::empty()),
            Adj::List { into, .. } => Either::Right(into.iter()),
        }
    }

    pub fn degree(&self, dir: Direction) -> usize {
        match self {
            Adj::Solo => 0,
            Adj::List { out, into } => match dir {
                Direction::OUT => out.len(),
                Direction::IN => into.len(),
                Direction::BOTH => out
                    .iter()
                    .merge(into.iter())
                    .dedup_by(|v1, v2| v1.0 == v2.0)
                    .count(),
            },
        }
    }
}

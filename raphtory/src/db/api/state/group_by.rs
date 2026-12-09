use super::node_state_ops::ToOwnedValue;
use crate::{
    db::{
        api::{
            state::{ops::Const, Index},
            view::internal::NodeList,
        },
        graph::{nodes::Nodes, views::node_subgraph::UnfilteredSubgraph},
    },
    prelude::{GraphViewOps, NodeStateOps},
};
use dashmap::DashMap;
use raphtory_api::core::entities::VID;
use rayon::prelude::*;
use std::{fmt::Debug, hash::Hash, sync::Arc};

#[derive(Clone, Debug)]
pub struct NodeGroups<V, G> {
    pub groups: Arc<[(V, Index<VID>)]>,
    pub graph: G,
}

impl<'graph, V: Hash + Eq + Send + Sync + Clone, G: GraphViewOps<'graph>> NodeGroups<V, G> {
    pub(crate) fn new(values: impl ParallelIterator<Item = (VID, V)>, graph: G) -> Self {
        let groups: DashMap<V, Vec<VID>, ahash::RandomState> = DashMap::default();
        values.for_each(|(node, v)| {
            groups.entry(v).or_default().push(node);
        });

        let mut groups: Vec<_> = groups
            .into_par_iter()
            .map(|(value, mut nodes)| {
                nodes.sort_unstable();
                (value, nodes)
            })
            .collect();
        // A hash map yields its groups in a different order every time, so order
        // them by their first node for a group index to name the same group on
        // every call.
        groups.par_sort_unstable_by_key(|(_, nodes)| nodes[0]);

        let groups = groups
            .into_par_iter()
            .map(|(value, nodes)| (value, nodes.into_iter().collect()))
            .collect();

        Self { groups, graph }
    }

    pub fn iter(&self) -> impl Iterator<Item = (&V, Nodes<'graph, G>)> {
        self.groups.iter().map(|(v, nodes)| {
            (
                v,
                Nodes::new_filtered(
                    self.graph.clone(),
                    self.graph.clone(),
                    Const(true),
                    NodeList::from(nodes.clone()),
                ),
            )
        })
    }

    pub fn into_iter_groups(self) -> impl Iterator<Item = (V, Nodes<'graph, G>)>
    where
        V: Clone,
    {
        (0..self.len()).map(move |i| {
            let (v, nodes) = self.group(i).unwrap();
            (v.clone(), nodes)
        })
    }

    pub fn into_iter_subgraphs(self) -> impl Iterator<Item = (V, UnfilteredSubgraph<G>)>
    where
        V: Clone,
    {
        (0..self.len()).map(move |i| {
            let (v, graph) = self.group_subgraph(i).unwrap();
            (v.clone(), graph)
        })
    }

    pub fn iter_subgraphs(&self) -> impl Iterator<Item = (&V, UnfilteredSubgraph<G>)> {
        self.groups.iter().map(|(v, nodes)| {
            (
                v,
                UnfilteredSubgraph::new(self.graph.clone(), nodes.clone()),
            )
        })
    }

    pub fn group(&self, index: usize) -> Option<(&V, Nodes<'graph, G>)> {
        self.groups.get(index).map(|(v, nodes)| {
            (
                v,
                Nodes::new_filtered(
                    self.graph.clone(),
                    self.graph.clone(),
                    Const(true),
                    NodeList::from(nodes.clone()),
                ),
            )
        })
    }

    pub fn group_subgraph(&self, index: usize) -> Option<(&V, UnfilteredSubgraph<G>)> {
        self.groups.get(index).map(|(v, nodes)| {
            (
                v,
                UnfilteredSubgraph::new(self.graph.clone(), nodes.clone()),
            )
        })
    }

    pub fn len(&self) -> usize {
        self.groups.len()
    }

    pub fn is_empty(&self) -> bool {
        self.groups.is_empty()
    }
}

pub trait NodeStateGroupBy<'a, 'graph: 'a>: NodeStateOps<'a, 'graph> {
    fn groups(&'a self) -> NodeGroups<Self::OwnedValue, Self::Graph>;
}

impl<'a, 'graph: 'a, S: NodeStateOps<'a, 'graph>> NodeStateGroupBy<'a, 'graph> for S
where
    S::OwnedValue: Hash + Eq + Debug,
{
    fn groups(&'a self) -> NodeGroups<Self::OwnedValue, Self::Graph> {
        self.group_by(|v| v.to_owned_value())
    }
}

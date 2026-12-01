//! Runtime edge evaluators — given an edge's storage entry, return a typed value.
//!
//! Parallel to `node_expr/ops.rs` — same design, different subject.

use super::EdgeOp;
use crate::db::{
    api::{
        state::ops::{Const, NodeOp},
        view::internal::{EdgeTimeSemanticsOps, FilterOps, GraphView},
    },
    graph::{
        edge_reads::{self, EdgeAt},
        views::filter::model::{
            edge_filter::Endpoint,
            expr::{
                typing::{BinaryKernel, UnaryKernel},
                Truthy,
            },
        },
    },
};
use raphtory_api::core::{
    entities::{
        properties::prop::{Prop, PropType},
        LayerId, LayerIds, ELID,
    },
    storage::timeindex::EventTime,
};
use raphtory_storage::graph::{edges::edge_storage_ops::EdgeStorageOps, graph::GraphStorage};
use std::sync::Arc;
use storage::{api::edges::EdgeRefOps, EdgeEntryRef};
// ─────────────────────────────────────────────────────────────────────────────
// Arc<dyn EdgeOp> — blanket impl so Arc-boxed ops satisfy EdgeOp
// ─────────────────────────────────────────────────────────────────────────────

impl<'a, V: Clone + Send + Sync> EdgeOp for Arc<dyn EdgeOp<Output = V> + 'a> {
    type Output = V;

    fn apply(&self, storage: &GraphStorage, edge: EdgeEntryRef) -> V {
        self.as_ref().apply(storage, edge)
    }

    fn apply_layer(&self, storage: &GraphStorage, edge: EdgeEntryRef, layer: LayerId) -> V {
        self.as_ref().apply_layer(storage, edge, layer)
    }

    fn apply_exploded(
        &self,
        storage: &GraphStorage,
        edge: EdgeEntryRef,
        layer: LayerId,
        t: EventTime,
    ) -> V {
        self.as_ref().apply_exploded(storage, edge, layer, t)
    }

    fn prop_type(&self) -> PropType {
        self.as_ref().prop_type()
    }

    fn const_value(&self) -> Option<V> {
        self.as_ref().const_value()
    }
}

// ─────────────────────────────────────────────────────────────────────────────
// Const<V> — constant literal op (RHS in comparisons)
// ─────────────────────────────────────────────────────────────────────────────

impl<V: Clone + Send + Sync + 'static> EdgeOp for Const<V> {
    type Output = V;

    fn apply(&self, _storage: &GraphStorage, _edge: EdgeEntryRef) -> V {
        self.0.clone()
    }

    fn apply_layer(&self, _storage: &GraphStorage, _edge: EdgeEntryRef, _layer: LayerId) -> V {
        self.0.clone()
    }

    fn apply_exploded(
        &self,
        _storage: &GraphStorage,
        _edge: EdgeEntryRef,
        _layer: LayerId,
        _t: EventTime,
    ) -> V {
        self.0.clone()
    }

    fn const_value(&self) -> Option<V> {
        Some(self.0.clone())
    }
}

// ─────────────────────────────────────────────────────────────────────────────
// EdgePropOp<G> — latest temporal property value by pre-resolved column ID
// ─────────────────────────────────────────────────────────────────────────────

#[derive(Clone)]
pub(crate) struct EdgePropOp<G> {
    pub(crate) graph: G,
    pub(crate) prop_id: usize,
}

impl<G: GraphView> EdgeOp for EdgePropOp<G> {
    type Output = Option<Prop>;

    fn apply(&self, _storage: &GraphStorage, edge: EdgeEntryRef) -> Option<Prop> {
        edge_reads::shown(&self.graph, edge, EdgeAt::Whole)
            .and_then(|at| edge_reads::temporal_value(&self.graph, edge, at, self.prop_id))
    }

    fn apply_layer(
        &self,
        _storage: &GraphStorage,
        edge: EdgeEntryRef,
        layer: LayerId,
    ) -> Option<Prop> {
        edge_reads::shown(&self.graph, edge, EdgeAt::Layer(layer))
            .and_then(|at| edge_reads::temporal_value(&self.graph, edge, at, self.prop_id))
    }

    fn apply_exploded(
        &self,
        _storage: &GraphStorage,
        edge: EdgeEntryRef,
        layer: LayerId,
        t: EventTime,
    ) -> Option<Prop> {
        edge_reads::shown(&self.graph, edge, EdgeAt::Exploded(layer, t))
            .and_then(|at| edge_reads::temporal_value(&self.graph, edge, at, self.prop_id))
    }

    fn prop_type(&self) -> PropType {
        self.graph
            .edge_meta()
            .temporal_prop_mapper()
            .get_dtype(self.prop_id)
            .unwrap_or_default()
    }
}

// ─────────────────────────────────────────────────────────────────────────────
// EdgeMetaOp<G> — static metadata field by pre-resolved column ID
// ─────────────────────────────────────────────────────────────────────────────

#[derive(Clone)]
pub(crate) struct EdgeMetaOp<G> {
    pub(crate) graph: G,
    pub(crate) prop_id: usize,
}

impl<G: GraphView> EdgeOp for EdgeMetaOp<G> {
    type Output = Option<Prop>;

    fn apply(&self, _storage: &GraphStorage, edge: EdgeEntryRef) -> Option<Prop> {
        edge_reads::shown(&self.graph, edge, EdgeAt::Whole)
            .and_then(|at| edge_reads::metadata(&self.graph, edge, at, self.prop_id))
    }

    fn apply_layer(
        &self,
        _storage: &GraphStorage,
        edge: EdgeEntryRef,
        layer: LayerId,
    ) -> Option<Prop> {
        edge_reads::shown(&self.graph, edge, EdgeAt::Layer(layer))
            .and_then(|at| edge_reads::metadata(&self.graph, edge, at, self.prop_id))
    }

    fn apply_exploded(
        &self,
        _storage: &GraphStorage,
        edge: EdgeEntryRef,
        layer: LayerId,
        t: EventTime,
    ) -> Option<Prop> {
        edge_reads::shown(&self.graph, edge, EdgeAt::Exploded(layer, t))
            .and_then(|at| edge_reads::metadata(&self.graph, edge, at, self.prop_id))
    }

    // No declared type: the runtime shape depends on the edge's layers (a
    // multi-layer edge yields a map keyed by layer, a single-layer edge the
    // plain value), so comparisons defer to runtime coercion.
}

// ─────────────────────────────────────────────────────────────────────────────
// TemporalEdgePropOp<G> — all temporal values for a property in the view window
// ─────────────────────────────────────────────────────────────────────────────

/// The op a temporal edge property term compiles to — not constructed directly.
///
/// Collects the property's history for the edge, one of its layers or one
/// exploded instance into a `Some(Prop::List([...]))` that aggregations and
/// `any()`/`all()` tests read.
#[derive(Clone)]
pub(crate) struct TemporalEdgePropOp<G> {
    pub(crate) graph: G,
    pub(crate) prop_id: usize,
}

impl<G: GraphView> TemporalEdgePropOp<G> {
    fn history(&self, edge: EdgeEntryRef, at: EdgeAt) -> Option<Prop> {
        // A hidden edge reads an empty history. Every value in one property's
        // history has the property's type, so the list always unifies.
        let vals = edge_reads::shown(&self.graph, edge, at).map(|at| {
            edge_reads::temporal_hist(&self.graph, edge, at, self.prop_id).map(|(_, v)| v)
        });
        Prop::list(vals.into_iter().flatten()).ok()
    }
}

impl<G: GraphView> EdgeOp for TemporalEdgePropOp<G> {
    type Output = Option<Prop>;

    fn prop_type(&self) -> PropType {
        self.graph
            .edge_meta()
            .temporal_prop_mapper()
            .get_dtype(self.prop_id)
            .map_or(PropType::Empty, |dt| PropType::List(Box::new(dt)))
    }

    fn apply(&self, _storage: &GraphStorage, edge: EdgeEntryRef) -> Option<Prop> {
        self.history(edge, EdgeAt::Whole)
    }

    fn apply_layer(
        &self,
        _storage: &GraphStorage,
        edge: EdgeEntryRef,
        layer: LayerId,
    ) -> Option<Prop> {
        self.history(edge, EdgeAt::Layer(layer))
    }

    fn apply_exploded(
        &self,
        _storage: &GraphStorage,
        edge: EdgeEntryRef,
        layer: LayerId,
        t: EventTime,
    ) -> Option<Prop> {
        self.history(edge, EdgeAt::Exploded(layer, t))
    }
}

// ─────────────────────────────────────────────────────────────────────────────
// EdgeEndpointNodeOp — applies a node op to the src or dst VID of an edge
//
// What an endpoint term compiles to: EdgeFilter::src().name().eq("Alice")
// compiles the name NodeOp once, then at evaluation time looks up the src
// VID and applies the node op to it.
// ─────────────────────────────────────────────────────────────────────────────

#[derive(Clone)]
pub struct EdgeEndpointNodeOp<'g, V> {
    pub(crate) node_op: Arc<dyn NodeOp<Output = V> + 'g>,
    pub(crate) endpoint: Endpoint,
}

impl<'g, V: Clone + Send + Sync> EdgeEndpointNodeOp<'g, V> {
    fn at_endpoint(&self, storage: &GraphStorage, edge: EdgeEntryRef) -> V {
        let vid = match self.endpoint {
            Endpoint::Src => edge.src(),
            Endpoint::Dst => edge.dst(),
            Endpoint::Nbr => edge.nbr(),
        };
        self.node_op.apply(storage, vid)
    }
}

impl<'g, V: Clone + Send + Sync> EdgeOp for EdgeEndpointNodeOp<'g, V> {
    type Output = V;

    fn prop_type(&self) -> PropType {
        self.node_op.prop_type()
    }

    fn const_value(&self) -> Option<Self::Output> {
        self.node_op.const_value()
    }

    fn apply(&self, storage: &GraphStorage, edge: EdgeEntryRef) -> V {
        self.at_endpoint(storage, edge)
    }

    fn apply_layer(&self, storage: &GraphStorage, edge: EdgeEntryRef, _layer: LayerId) -> V {
        self.at_endpoint(storage, edge)
    }

    fn apply_exploded(
        &self,
        storage: &GraphStorage,
        edge: EdgeEntryRef,
        _layer: LayerId,
        _t: EventTime,
    ) -> V {
        self.at_endpoint(storage, edge)
    }
}

// ─────────────────────────────────────────────────────────────────────────────
// Per-edge predicate ops — produce Some(Prop::Bool(...)) per edge, per layer
// or per update.
// What the structural edge terms (`is_active`, `is_valid`, `is_deleted`,
// `is_self_loop`) compile to.
// ─────────────────────────────────────────────────────────────────────────────

#[derive(Clone)]
pub(crate) struct IsActiveEdgePropOp<G> {
    pub(crate) graph: G,
}

impl<G: GraphView> EdgeOp for IsActiveEdgePropOp<G> {
    type Output = Option<Prop>;

    fn apply(&self, _storage: &GraphStorage, edge: EdgeEntryRef) -> Option<Prop> {
        Some(Prop::Bool(
            edge_reads::shown(&self.graph, edge, EdgeAt::Whole)
                .is_some_and(|at| edge_reads::is_active(&self.graph, edge, at)),
        ))
    }

    fn apply_layer(
        &self,
        _storage: &GraphStorage,
        edge: EdgeEntryRef,
        layer: LayerId,
    ) -> Option<Prop> {
        Some(Prop::Bool(
            edge_reads::shown(&self.graph, edge, EdgeAt::Layer(layer))
                .is_some_and(|at| edge_reads::is_active(&self.graph, edge, at)),
        ))
    }

    fn apply_exploded(
        &self,
        _storage: &GraphStorage,
        edge: EdgeEntryRef,
        layer: LayerId,
        t: EventTime,
    ) -> Option<Prop> {
        Some(Prop::Bool(
            edge_reads::shown(&self.graph, edge, EdgeAt::Exploded(layer, t))
                .is_some_and(|at| edge_reads::is_active(&self.graph, edge, at)),
        ))
    }

    fn prop_type(&self) -> PropType {
        PropType::Bool
    }
}

#[derive(Clone)]
pub(crate) struct IsValidEdgePropOp<G> {
    pub(crate) graph: G,
}

impl<G: GraphView> EdgeOp for IsValidEdgePropOp<G> {
    type Output = Option<Prop>;

    fn apply(&self, _storage: &GraphStorage, edge: EdgeEntryRef) -> Option<Prop> {
        Some(Prop::Bool(
            edge_reads::shown(&self.graph, edge, EdgeAt::Whole)
                .is_some_and(|at| edge_reads::is_valid(&self.graph, edge, at)),
        ))
    }

    fn apply_layer(
        &self,
        _storage: &GraphStorage,
        edge: EdgeEntryRef,
        layer: LayerId,
    ) -> Option<Prop> {
        Some(Prop::Bool(
            edge_reads::shown(&self.graph, edge, EdgeAt::Layer(layer))
                .is_some_and(|at| edge_reads::is_valid(&self.graph, edge, at)),
        ))
    }

    fn apply_exploded(
        &self,
        _storage: &GraphStorage,
        edge: EdgeEntryRef,
        layer: LayerId,
        t: EventTime,
    ) -> Option<Prop> {
        Some(Prop::Bool(
            edge_reads::shown(&self.graph, edge, EdgeAt::Exploded(layer, t))
                .is_some_and(|at| edge_reads::is_valid(&self.graph, edge, at)),
        ))
    }

    fn prop_type(&self) -> PropType {
        PropType::Bool
    }
}

#[derive(Clone)]
pub(crate) struct IsDeletedEdgePropOp<G> {
    pub(crate) graph: G,
}

impl<G: GraphView> EdgeOp for IsDeletedEdgePropOp<G> {
    type Output = Option<Prop>;

    fn apply(&self, _storage: &GraphStorage, edge: EdgeEntryRef) -> Option<Prop> {
        Some(Prop::Bool(
            edge_reads::shown(&self.graph, edge, EdgeAt::Whole)
                .is_some_and(|at| edge_reads::is_deleted(&self.graph, edge, at)),
        ))
    }

    fn apply_layer(
        &self,
        _storage: &GraphStorage,
        edge: EdgeEntryRef,
        layer: LayerId,
    ) -> Option<Prop> {
        Some(Prop::Bool(
            edge_reads::shown(&self.graph, edge, EdgeAt::Layer(layer))
                .is_some_and(|at| edge_reads::is_deleted(&self.graph, edge, at)),
        ))
    }

    fn apply_exploded(
        &self,
        _storage: &GraphStorage,
        edge: EdgeEntryRef,
        layer: LayerId,
        t: EventTime,
    ) -> Option<Prop> {
        Some(Prop::Bool(
            edge_reads::shown(&self.graph, edge, EdgeAt::Exploded(layer, t))
                .is_some_and(|at| edge_reads::is_deleted(&self.graph, edge, at)),
        ))
    }

    fn prop_type(&self) -> PropType {
        PropType::Bool
    }
}

#[derive(Clone)]
pub(crate) struct IsSelfLoopEdgePropOp;

impl EdgeOp for IsSelfLoopEdgePropOp {
    type Output = Option<Prop>;

    fn apply(&self, _storage: &GraphStorage, edge: EdgeEntryRef) -> Option<Prop> {
        Some(Prop::Bool(edge.src() == edge.dst()))
    }

    fn apply_layer(
        &self,
        _storage: &GraphStorage,
        edge: EdgeEntryRef,
        _layer: LayerId,
    ) -> Option<Prop> {
        Some(Prop::Bool(edge.src() == edge.dst()))
    }

    fn apply_exploded(
        &self,
        _storage: &GraphStorage,
        edge: EdgeEntryRef,
        _layer: LayerId,
        _t: EventTime,
    ) -> Option<Prop> {
        Some(Prop::Bool(edge.src() == edge.dst()))
    }

    fn prop_type(&self) -> PropType {
        PropType::Bool
    }
}

// ─────────────────────────────────────────────────────────────────────────────
// Edge predicates: existence in a view and the boolean combinators
// ─────────────────────────────────────────────────────────────────────────────

/// Whether the edge exists in `graph`; the edge side of `NodeExistsOp`.
#[derive(Debug, Clone)]
pub struct EdgeExistsOp<G> {
    graph: G,
}

impl<G> EdgeExistsOp<G> {
    pub(crate) fn new(graph: G) -> Self {
        Self { graph }
    }
}

impl<G: GraphView> EdgeOp for EdgeExistsOp<G> {
    type Output = bool;

    fn apply(&self, _storage: &GraphStorage, edge: EdgeEntryRef) -> bool {
        self.graph.filter_edge(edge)
    }

    fn apply_layer(&self, _storage: &GraphStorage, edge: EdgeEntryRef, layer: LayerId) -> bool {
        self.graph.filter_edge_layer(edge, layer)
    }

    fn apply_exploded(
        &self,
        _storage: &GraphStorage,
        edge: EdgeEntryRef,
        layer: LayerId,
        t: EventTime,
    ) -> bool {
        self.graph
            .filter_exploded_edge(ELID::new_addition(edge.eid(), layer, edge.dir()), t)
    }

    fn prop_type(&self) -> PropType {
        PropType::Bool
    }
}

// ─────────────────────────────────────────────────────────────────────────────
// Value ops — a boolean (or element-wise boolean) built from other values
// ─────────────────────────────────────────────────────────────────────────────

/// Two values combined by `kernel` with the test's `param`, producing a value
/// of type `out`. The kernel is chosen for the test's shape when the op is built.
pub struct BinaryValueEdgeOp<'g, P> {
    pub(crate) left: Arc<dyn EdgeOp<Output = Option<Prop>> + 'g>,
    pub(crate) right: Arc<dyn EdgeOp<Output = Option<Prop>> + 'g>,
    pub(crate) param: P,
    pub(crate) kernel: BinaryKernel<P>,
    pub(crate) out: PropType,
}

impl<'g, P: Send + Sync> EdgeOp for BinaryValueEdgeOp<'g, P> {
    type Output = Option<Prop>;

    fn prop_type(&self) -> PropType {
        self.out.clone()
    }

    fn apply(&self, storage: &GraphStorage, edge: EdgeEntryRef) -> Option<Prop> {
        (self.kernel)(
            &self.param,
            self.left.apply(storage, edge),
            self.right.apply(storage, edge),
        )
    }

    fn apply_layer(
        &self,
        storage: &GraphStorage,
        edge: EdgeEntryRef,
        layer: LayerId,
    ) -> Option<Prop> {
        (self.kernel)(
            &self.param,
            self.left.apply_layer(storage, edge, layer),
            self.right.apply_layer(storage, edge, layer),
        )
    }

    fn apply_exploded(
        &self,
        storage: &GraphStorage,
        edge: EdgeEntryRef,
        layer: LayerId,
        t: EventTime,
    ) -> Option<Prop> {
        (self.kernel)(
            &self.param,
            self.left.apply_exploded(storage, edge, layer, t),
            self.right.apply_exploded(storage, edge, layer, t),
        )
    }
}

/// One value mapped by `kernel` with the test's `param`, producing a value of
/// type `out`.
pub struct UnaryValueEdgeOp<'g, P> {
    pub(crate) inner: Arc<dyn EdgeOp<Output = Option<Prop>> + 'g>,
    pub(crate) param: P,
    pub(crate) kernel: UnaryKernel<P>,
    pub(crate) out: PropType,
}

impl<'g, P: Send + Sync> EdgeOp for UnaryValueEdgeOp<'g, P> {
    type Output = Option<Prop>;

    fn prop_type(&self) -> PropType {
        self.out.clone()
    }

    fn apply(&self, storage: &GraphStorage, edge: EdgeEntryRef) -> Option<Prop> {
        (self.kernel)(&self.param, self.inner.apply(storage, edge))
    }

    fn apply_layer(
        &self,
        storage: &GraphStorage,
        edge: EdgeEntryRef,
        layer: LayerId,
    ) -> Option<Prop> {
        (self.kernel)(&self.param, self.inner.apply_layer(storage, edge, layer))
    }

    fn apply_exploded(
        &self,
        storage: &GraphStorage,
        edge: EdgeEntryRef,
        layer: LayerId,
        t: EventTime,
    ) -> Option<Prop> {
        (self.kernel)(
            &self.param,
            self.inner.apply_exploded(storage, edge, layer, t),
        )
    }
}

/// Translates a filter over exploded edges into a filter on edges
pub struct ExplodedAnyOp<G, Op> {
    pub view: G,
    pub exploded_op: Op,
}

impl<G: GraphView, Op: EdgeOp<Output = bool>> EdgeOp for ExplodedAnyOp<G, Op> {
    type Output = bool;

    fn apply(&self, storage: &GraphStorage, edge: EdgeEntryRef) -> Self::Output {
        let time_semantics = self.view.edge_time_semantics();
        time_semantics
            .edge_exploded(edge, &self.view, self.view.layer_ids())
            .any(|(ts, layer)| self.exploded_op.apply_exploded(storage, edge, layer, ts))
    }

    fn apply_layer(
        &self,
        storage: &GraphStorage,
        edge: EdgeEntryRef,
        layer: LayerId,
    ) -> Self::Output {
        let time_semantics = self.view.edge_time_semantics();
        if self.view.layer_ids().contains(&layer) {
            time_semantics
                .edge_exploded(edge, &self.view, &LayerIds::One(layer))
                .any(|(ts, layer)| self.exploded_op.apply_exploded(storage, edge, layer, ts))
        } else {
            false
        }
    }

    fn apply_exploded(
        &self,
        storage: &GraphStorage,
        edge: EdgeEntryRef,
        layer: LayerId,
        t: EventTime,
    ) -> Self::Output {
        let time_semantics = self.view.edge_time_semantics();
        time_semantics.include_exploded_edge(
            edge.edge_id().into_layer_addition(layer, edge.dir()),
            t,
            &self.view,
        ) && self.exploded_op.apply_exploded(storage, edge, layer, t)
    }

    fn prop_type(&self) -> PropType {
        PropType::Bool
    }

    fn const_value(&self) -> Option<Self::Output> {
        self.exploded_op.const_value()
    }
}

/// `and` over boolean values, stopping at the first that does not hold.
pub struct AllOfEdgeOp<'g, V> {
    pub(crate) items: Vec<Arc<dyn EdgeOp<Output = V> + 'g>>,
}

impl<'g, V: Truthy> EdgeOp for AllOfEdgeOp<'g, V> {
    type Output = Option<Prop>;

    fn prop_type(&self) -> PropType {
        PropType::Bool
    }

    fn apply(&self, storage: &GraphStorage, edge: EdgeEntryRef) -> Option<Prop> {
        let hit = self
            .items
            .iter()
            .all(|item| item.apply(storage, edge).truthy());
        Some(Prop::Bool(hit))
    }

    fn apply_layer(
        &self,
        storage: &GraphStorage,
        edge: EdgeEntryRef,
        layer: LayerId,
    ) -> Option<Prop> {
        let hit = self
            .items
            .iter()
            .all(|item| item.apply_layer(storage, edge, layer).truthy());
        Some(Prop::Bool(hit))
    }

    fn apply_exploded(
        &self,
        storage: &GraphStorage,
        edge: EdgeEntryRef,
        layer: LayerId,
        t: EventTime,
    ) -> Option<Prop> {
        let hit = self
            .items
            .iter()
            .all(|item| item.apply_exploded(storage, edge, layer, t).truthy());
        Some(Prop::Bool(hit))
    }
}

/// `or` over boolean values, stopping at the first that holds.
pub struct AnyOfEdgeOp<'g, V> {
    pub(crate) items: Vec<Arc<dyn EdgeOp<Output = V> + 'g>>,
}

impl<'g, V: Truthy> EdgeOp for AnyOfEdgeOp<'g, V> {
    type Output = Option<Prop>;

    fn prop_type(&self) -> PropType {
        PropType::Bool
    }

    fn apply(&self, storage: &GraphStorage, edge: EdgeEntryRef) -> Option<Prop> {
        let hit = self
            .items
            .iter()
            .any(|item| item.apply(storage, edge).truthy());
        Some(Prop::Bool(hit))
    }

    fn apply_layer(
        &self,
        storage: &GraphStorage,
        edge: EdgeEntryRef,
        layer: LayerId,
    ) -> Option<Prop> {
        let hit = self
            .items
            .iter()
            .any(|item| item.apply_layer(storage, edge, layer).truthy());
        Some(Prop::Bool(hit))
    }

    fn apply_exploded(
        &self,
        storage: &GraphStorage,
        edge: EdgeEntryRef,
        layer: LayerId,
        t: EventTime,
    ) -> Option<Prop> {
        let hit = self
            .items
            .iter()
            .any(|item| item.apply_exploded(storage, edge, layer, t).truthy());
        Some(Prop::Bool(hit))
    }
}

/// An edge op whose value is passed through `map`.
#[derive(Debug, Clone)]
pub struct MapEdgeOp<Op: EdgeOp, V> {
    pub(crate) op: Op,
    pub(crate) map: fn(Op::Output) -> V,
}

impl<Op: EdgeOp, V: Clone + Send + Sync> EdgeOp for MapEdgeOp<Op, V> {
    type Output = V;

    fn apply(&self, storage: &GraphStorage, edge: EdgeEntryRef) -> V {
        (self.map)(self.op.apply(storage, edge))
    }

    fn apply_layer(&self, storage: &GraphStorage, edge: EdgeEntryRef, layer: LayerId) -> V {
        (self.map)(self.op.apply_layer(storage, edge, layer))
    }

    fn apply_exploded(
        &self,
        storage: &GraphStorage,
        edge: EdgeEntryRef,
        layer: LayerId,
        t: EventTime,
    ) -> V {
        (self.map)(self.op.apply_exploded(storage, edge, layer, t))
    }

    fn prop_type(&self) -> PropType {
        self.op.prop_type()
    }
}

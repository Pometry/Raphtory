use ahash::HashSet;
use bigdecimal::BigDecimal;
use chrono::{DateTime, NaiveDateTime, Utc};
use itertools::Itertools;
use proptest::{arbitrary::any, prelude::*};
use proptest_derive::Arbitrary;
use rand::seq::SliceRandom;
use raphtory::{
    db::{
        api::{
            properties::{internal::InternalPropertiesOps, TemporalProperties},
            storage::storage::Storage,
            view::StaticGraphViewOps,
        },
        graph::{edge::EdgeView, node::NodeView},
    },
    prelude::*,
};
use raphtory_api::core::{
    entities::properties::{
        meta::STATIC_GRAPH_LAYER_NAME,
        prop::{PropArray, PropType, DECIMAL_MAX},
    },
    storage::{
        arc_str::{ArcStr, OptionAsStr},
        timeindex::AsTime,
    },
};
use raphtory_storage::{
    core_ops::CoreGraphOps,
    mutation::addition_ops::{GraphMutationOps, InternalAdditionOps},
};
use rayon::iter::ParallelIterator;
use serde::{
    de::{SeqAccess, Visitor},
    ser::SerializeSeq,
    Deserialize, Deserializer, Serialize, Serializer,
};
use std::{
    borrow::Cow,
    collections::{hash_map, HashMap},
    fmt::{Debug, Formatter},
    mem,
    ops::{Deref, RangeInclusive},
    sync::Arc,
};

/// Count of each temporal property value per timestamp, keyed by property name.
type TPropCounts = HashMap<ArcStr, Vec<(i64, HashMap<Prop, usize>)>>;

pub fn test_graph(graph: &Graph, test: impl FnOnce(&Graph)) {
    test(graph)
}

#[allow(clippy::result_large_err)] // `coalesce` hands both runs back in its `Err` by design
pub fn assert_valid_graph(fixture: &GraphFixture, graph: &Graph) {
    // helpers for extracting data from fixtures
    let get_fixture_metadata_map = |c_props: &Vec<(String, Prop)>| -> HashMap<ArcStr, Prop> {
        c_props
            .iter()
            .map(|(k, v)| (ArcStr::from(k.as_str()), v.clone()))
            .collect()
    };

    // compare histories as multiset as order for values with the same timestamp is ambiguous!
    let get_fixture_t_prop_counts = |t_props: &Vec<(i64, Vec<(String, Prop)>)>| -> TPropCounts {
        let mut grouped: HashMap<ArcStr, HashMap<i64, HashMap<Prop, usize>>> = HashMap::new();
        for (t, props) in t_props {
            for (k, v) in props {
                grouped
                    .entry(ArcStr::from(k.as_str()))
                    .or_default()
                    .entry(*t)
                    .or_default()
                    .entry(v.clone())
                    .and_modify(|v| *v += 1)
                    .or_insert(1);
            }
        }
        grouped
            .into_iter()
            .map(|(key, value)| (key, value.into_iter().sorted_by_key(|(t, _)| *t).collect()))
            .collect()
    };

    fn get_t_prop_counts<P: InternalPropertiesOps + Clone>(
        props: TemporalProperties<P>,
    ) -> TPropCounts {
        props
            .iter()
            .filter(|(_, props)| !props.is_empty())
            .map(|(key, values)| {
                let runs = values
                    .iter()
                    .map(|(t, v)| (t, HashMap::from([(v, 1usize)])))
                    .coalesce(|(lt, mut lv), (rt, rv)| {
                        if lt.t() == rt.t() {
                            for (v, count) in rv {
                                lv.entry(v).and_modify(|c| *c += count).or_insert(count);
                            }
                            Ok((lt, lv))
                        } else {
                            Err(((lt, lv), (rt, rv)))
                        }
                    })
                    .map(|(t, v)| (t.t(), v))
                    .collect();
                (key, runs)
            })
            .collect()
    }

    // graph updates without properties are currently ignored
    let expected_graph_tprops_fixture = fixture
        .graph
        .t_props
        .iter()
        .filter(|(_, v)| !v.is_empty())
        .cloned()
        .collect();

    let expected_graph_tprops: TPropCounts =
        get_fixture_t_prop_counts(&expected_graph_tprops_fixture);

    let actual_graph_tprops = get_t_prop_counts(graph.properties().temporal());
    assert_eq!(
        actual_graph_tprops, expected_graph_tprops,
        "mismatched graph temporal properties"
    );

    let expected_graph_metadata = get_fixture_metadata_map(&fixture.graph.c_props);
    let actual_graph_metadata = graph.metadata().as_map();
    assert_eq!(
        actual_graph_metadata, expected_graph_metadata,
        "mismatched graph metadata"
    );

    let get_node_t_prop_map = |node: &NodeView<&Graph>| -> TPropCounts {
        get_t_prop_counts(node.properties().temporal())
    };

    let get_edge_t_prop_counts = |edge: &EdgeView<&Graph>| -> TPropCounts {
        get_t_prop_counts(edge.properties().temporal())
    };

    // collect expected sets from fixture
    let mut expected_node_histories: HashMap<u64, Vec<i64>> = fixture
        .nodes()
        .map(|(n, updates)| {
            (
                n,
                updates.props.t_props.iter().map(|(t, _)| *t).collect_vec(),
            )
        })
        .filter(|(_, hist)| !hist.is_empty())
        .collect();
    for ((src, dst, _), updates) in fixture.edges() {
        expected_node_histories
            .entry(src)
            .or_default()
            .extend(updates.props.t_props.iter().map(|(t, _)| *t));
        if src != dst {
            expected_node_histories
                .entry(dst)
                .or_default()
                .extend(updates.props.t_props.iter().map(|(t, _)| *t));
        }
        // deletions are part of history as well
        expected_node_histories
            .entry(src)
            .or_default()
            .extend(updates.deletions.iter().copied());
        if src != dst {
            expected_node_histories
                .entry(dst)
                .or_default()
                .extend(updates.deletions.iter().copied());
        }
    }
    // sort history vecs to match node.history()
    for values in expected_node_histories.values_mut() {
        values.sort();
    }
    let expected_edge_pairs: std::collections::HashSet<(u64, u64)> = fixture
        .edges()
        .map(|((src, dst, _), _)| (src, dst))
        .collect();
    let expected_exploded_edge_count: usize = fixture
        .edges()
        .map(|(_, updates)| updates.props.t_props.len())
        .sum();
    let expected_edge_layer_updates: HashMap<(u64, u64, ArcStr), _> = fixture
        .edges()
        .map(|((s, d, layer), updates)| {
            ((s, d, ArcStr::from(layer.unwrap_or("_default"))), updates)
        })
        .collect();

    // graph-level checks
    let expected_node_ids: std::collections::HashSet<u64> = expected_node_histories
        .keys()
        .copied()
        .collect::<std::collections::HashSet<u64>>();
    let actual_node_ids: std::collections::HashSet<u64> = graph
        .nodes()
        .id()
        .par_iter_values()
        .map(|x| {
            x.as_u64()
                .unwrap_or_else(|| panic!("u64 could not be retrieved from GID: {x:?}"))
        })
        .collect();
    assert_eq!(
        expected_node_ids, actual_node_ids,
        "mismatched node id set: expected {:?}, got {:?}",
        expected_node_ids, actual_node_ids
    );

    for (_, _, layer) in expected_edge_layer_updates.keys() {
        assert!(
            graph.has_layer(layer.as_ref()),
            "graph missing expected layer {:?}",
            layer
        );
    }

    for (_, updates) in fixture.nodes() {
        if updates.props.t_props.is_empty() {
            continue;
        }
        // node_layer=None means STATIC_GRAPH_LAYER (id 0), which is not surfaced by has_layer,
        // so skip the assertion
        if let Some(layer) = updates.node_layer.as_str() {
            assert!(
                graph.has_layer(layer),
                "graph missing expected node layer {:?}",
                layer
            );
        }
    }

    // check earliest/latest time
    let mut all_times: Vec<i64> = Vec::new();
    for (_, updates) in fixture.nodes() {
        all_times.extend(updates.props.t_props.iter().map(|(t, _)| *t));
    }
    for (_, updates) in fixture.edges() {
        all_times.extend(updates.props.t_props.iter().map(|(t, _)| *t));
        all_times.extend(updates.deletions.iter().copied());
    }
    all_times.extend(expected_graph_tprops_fixture.iter().map(|(t, _)| *t));

    if all_times.is_empty() {
        assert!(graph.earliest_time().is_none(), "expected no earliest_time");
        assert!(graph.latest_time().is_none(), "expected no latest_time");
    } else {
        let expected_earliest = *all_times.iter().min().unwrap();
        let expected_latest = *all_times.iter().max().unwrap();
        assert_eq!(
            graph.earliest_time().map(|t| t.t()),
            Some(expected_earliest),
            "mismatched earliest_time"
        );
        assert_eq!(
            graph.latest_time().map(|t| t.t()),
            Some(expected_latest),
            "mismatched latest_time"
        );
    }

    // node-level checks
    for (node_id, expected_history) in expected_node_histories {
        let node = (&graph)
            .node(node_id)
            .unwrap_or_else(|| panic!("graph should have node {node_id}"));
        assert_eq!(
            expected_history,
            node.history().t().iter().collect_vec(),
            "mismatched history for node {node_id}"
        );

        match fixture.nodes.0.get(&node_id) {
            Some(updates) => {
                assert_eq!(
                    node.node_type().as_str(),
                    updates.node_type.as_str(),
                    "mismatched node_type for node {node_id}"
                );

                let expected_metadata = get_fixture_metadata_map(&updates.props.c_props);
                assert_eq!(
                    node.metadata().as_map(),
                    expected_metadata,
                    "mismatched node metadata for node {node_id}"
                );

                let expected_temporal = get_fixture_t_prop_counts(&updates.props.t_props);
                let actual_temporal = get_node_t_prop_map(&node);
                assert_eq!(
                    actual_temporal, expected_temporal,
                    "mismatched node temporal properties for node {node_id}"
                );
            }
            None => {
                // node exists only because it was an endpoint of some edge
                // it should have no node temporal props/metadata/type since fixture didn't add any
                assert!(
                    node.metadata().as_map().is_empty(),
                    "unexpected metadata on endpoint-only node {node_id}"
                );
                assert!(
                    node.properties()
                        .temporal()
                        .iter()
                        .find(|(_, v)| !v.is_empty())
                        .is_none(),
                    "unexpected temporal props on endpoint-only node {node_id}"
                );
                assert_eq!(
                    node.node_type().as_str(),
                    None,
                    "unexpected node_type on endpoint-only node {node_id}"
                );
            }
        }
    }

    // edge-level checks
    for edge in graph.edges().iter() {
        let src = edge.src().id().as_u64().unwrap();
        let dst = edge.dst().id().as_u64().unwrap();

        assert!(
            expected_edge_pairs.contains(&(src, dst)),
            "unexpected edge pair present in graph: {src}->{dst}"
        );

        for e_layered in edge.explode_layers() {
            let layer_name = e_layered.layer_name().unwrap_or(ArcStr::from("_default"));
            let key = (src, dst, layer_name.clone());
            let updates = expected_edge_layer_updates.get(&key).unwrap_or_else(|| {
                panic!(
                    "unexpected edge-layer present in graph: {src}->{dst} layer {:?}",
                    layer_name
                )
            });

            let expected_metadata = get_fixture_metadata_map(&updates.props.c_props);
            assert_eq!(
                e_layered.metadata().as_map(),
                expected_metadata,
                "mismatched edge metadata for {src}->{dst} in layer {:?}",
                layer_name
            );

            let actual_temporal = get_edge_t_prop_counts(&e_layered);
            let expected_temporal = get_fixture_t_prop_counts(&updates.props.t_props);
            assert_eq!(
                actual_temporal, expected_temporal,
                "mismatched edge temporal properties for {src}->{dst} in layer {:?}",
                layer_name
            );

            let mut expected_deletion_ts = updates.deletions.iter().copied().collect_vec();
            expected_deletion_ts.sort();
            let mut actual_del_ts = e_layered.deletions_hist().map(|(t, _)| t.t()).collect_vec();
            actual_del_ts.sort();
            assert_eq!(
                actual_del_ts, expected_deletion_ts,
                "mismatched edge deletion timestamps for {src}->{dst} in layer {:?}",
                layer_name
            );
        }
    }

    // also iterate over fixture to make sure nothing is missing
    for ((src, dst, layer), _) in fixture.edges() {
        let layer_name = layer.unwrap_or("_default");
        let lv = graph
            .layers(layer_name)
            .unwrap_or_else(|_| panic!("graph should have layer {layer_name:?}"));
        lv.edge(src, dst).unwrap_or_else(|| {
            panic!("graph should have edge {src}->{dst} in layer {layer_name:?}")
        });
    }

    assert_eq!(
        expected_edge_pairs.len(),
        graph.count_edges(),
        "mismatched number of unique edges (src,dst) pairs"
    );

    assert_eq!(
        expected_exploded_edge_count,
        graph.count_temporal_edges(),
        "mismatched number of temporal (exploded) edge events"
    );
}

#[macro_export]
macro_rules! test_storage {
    ($graph:expr, $test:expr) => {
        $crate::utils::test_graph($graph, $test);
    };
}

pub fn build_edge_list(
    len: usize,
    num_nodes: u64,
) -> impl Strategy<Value = Vec<(u64, u64, i64, String, i64)>> {
    proptest::collection::vec(
        (
            0..num_nodes,
            0..num_nodes,
            -100i64..100i64,
            any::<String>(),
            any::<i64>(),
        ),
        0..=len,
    )
}

pub fn build_edge_list_str(
    len: usize,
    num_nodes: u64,
) -> impl Strategy<Value = Vec<(String, String, i64, String, i64)>> {
    proptest::collection::vec(
        (
            (0..num_nodes).prop_map(|i| i.to_string()),
            (0..num_nodes).prop_map(|i| i.to_string()),
            i64::MIN..i64::MAX,
            any::<String>(),
            any::<i64>(),
        ),
        0..=len,
    )
}

pub fn build_edge_list_with_secondary_index(
    len: usize,
    num_nodes: u64,
) -> impl Strategy<Value = Vec<(u64, u64, i64, u64, String, i64)>> {
    Just(()).prop_flat_map(move |_| {
        // Generate a shuffled set of unique secondary indices
        let mut secondary_index: Vec<u64> = (0..len as u64).collect();
        let mut rng = rand::rng();
        secondary_index.shuffle(&mut rng);

        prop::collection::vec(
            (
                0..num_nodes,       // src
                0..num_nodes,       // dst
                i64::MIN..i64::MAX, // time
                any::<String>(),    // str_prop
                i64::MIN..i64::MAX, // int_prop
            ),
            len,
        )
        .prop_map(move |edges| {
            // add secondary indices to the edges
            edges
                .into_iter()
                .zip(secondary_index.iter())
                .map(|((src, dst, time, str_prop, int_prop), &sec_index)| {
                    (src, dst, time, sec_index, str_prop, int_prop)
                })
                .collect::<Vec<_>>()
        })
    })
}

pub fn build_edge_deletions(
    len: usize,
    num_nodes: u64,
) -> impl Strategy<Value = Vec<(u64, u64, i64)>> {
    proptest::collection::vec((0..num_nodes, 0..num_nodes, i64::MIN..i64::MAX), 0..=len)
}

#[derive(Debug, Arbitrary, PartialOrd, PartialEq, Eq, Ord)]
pub enum Update {
    Addition(String, i64),
    Deletion,
}

pub fn build_edge_list_with_deletions(
    len: usize,
    num_nodes: u64,
) -> impl Strategy<Value = HashMap<(u64, u64), Vec<(i64, Update)>>> {
    proptest::collection::hash_map(
        (0..num_nodes, 0..num_nodes),
        proptest::collection::vec(any::<(i64, Update)>(), 0..=len),
        0..=len,
    )
}

pub fn prop(p_type: &PropType) -> BoxedStrategy<Prop> {
    match p_type {
        PropType::Str => any::<String>().prop_map(Prop::str).boxed(),
        PropType::I64 => any::<i64>().prop_map(Prop::I64).boxed(),
        PropType::F64 => any::<f64>().prop_map(Prop::F64).boxed(),
        PropType::U8 => any::<u8>().prop_map(Prop::U8).boxed(),
        PropType::Bool => any::<bool>().prop_map(Prop::Bool).boxed(),
        PropType::DTime => (1900..2024, 1..=12, 1..28, 0..24, 0..60, 0..60)
            .prop_map(|(year, month, day, h, m, s)| {
                Prop::DTime(
                    format!(
                        "{:04}-{:02}-{:02}T{:02}:{:02}:{:02}Z",
                        year, month, day, h, m, s
                    )
                    .parse::<DateTime<Utc>>()
                    .unwrap(),
                )
            })
            .boxed(),
        PropType::NDTime => (1970..2024, 1..=12, 1..28, 0..24, 0..60, 0..60)
            .prop_map(|(year, month, day, h, m, s)| {
                // 2015-09-18T23:56:04
                Prop::NDTime(
                    format!(
                        "{:04}-{:02}-{:02}T{:02}:{:02}:{:02}",
                        year, month, day, h, m, s
                    )
                    .parse::<NaiveDateTime>()
                    .unwrap(),
                )
            })
            .boxed(),
        PropType::List(p_type) => proptest::collection::vec(prop(p_type), 0..10)
            .prop_map(|props| Prop::List(PropArray::try_from(props).unwrap()))
            .boxed(),
        PropType::Map(p_types) => {
            let key_val: Vec<_> = p_types
                .iter()
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect();
            let len = key_val.len();
            let samples = proptest::sample::subsequence(key_val, 0..=len); // FIXME size 0..=len breaks type merging because empty maps {} needs looking into
            samples
                .prop_flat_map(|key_vals| {
                    let props: Vec<_> = key_vals
                        .into_iter()
                        .map(|(key, val_type)| {
                            prop(&val_type).prop_map(move |val| (key.clone(), val))
                        })
                        .collect();
                    props.prop_map(Prop::map)
                })
                .boxed()
        }
        PropType::Decimal { scale } => {
            let scale = *scale;
            let dec_max = DECIMAL_MAX;
            ((scale as i128)..dec_max)
                .prop_map(move |int| Prop::Decimal(BigDecimal::new(int.into(), scale)))
                .boxed()
        }

        PropType::Empty => {
            panic!("empty type cannot be generated")
        }
        PropType::U16 => any::<u16>().prop_map(Prop::U16).boxed(),
        PropType::I32 => any::<i32>().prop_map(Prop::I32).boxed(),
        PropType::U32 => any::<u32>().prop_map(Prop::U32).boxed(),
        PropType::U64 => any::<u64>().prop_map(Prop::U64).boxed(),
        PropType::F32 => any::<f32>().prop_map(Prop::F32).boxed(),
    }
}

pub fn prop_type(nested_prop_size: usize) -> impl Strategy<Value = PropType> {
    let leaf = proptest::sample::select(&[
        PropType::Str,
        PropType::I32,
        PropType::I64,
        PropType::F32,
        PropType::F64,
        PropType::U8,
        PropType::U16,
        PropType::U32,
        PropType::U64,
        PropType::Bool,
        PropType::DTime,
        PropType::NDTime,
        PropType::Decimal { scale: 7 },
    ]);

    leaf.prop_recursive(3, 10, 10, move |inner| {
        let dict = proptest::collection::hash_map(r"\w{1,10}", inner.clone(), 0..=nested_prop_size) // FIXME size 0..=len breaks type merging because empty maps {} needs looking into
            .prop_map(PropType::map);
        let list = inner
            .clone()
            .prop_map(|p_type| PropType::List(Box::new(p_type)));
        prop_oneof![inner, list, dict]
    })
}

pub fn numeric_prop_type() -> impl Strategy<Value = PropType> {
    proptest::sample::select(&[
        PropType::U8,
        PropType::U16,
        PropType::U32,
        PropType::I32,
        PropType::U64,
        PropType::I64,
        PropType::F32,
        PropType::F64,
        PropType::Decimal { scale: 7 },
    ])
}

#[derive(Default, Clone, PartialEq, Serialize, Deserialize)]
pub struct GraphFixture {
    pub nodes: NodeFixture,
    pub edges: EdgeFixture,
    #[serde(default)]
    pub graph: PropUpdatesFixture,
}

impl Debug for GraphFixture {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        let json = serde_json::to_string(self).unwrap();
        f.write_str(&json)
    }
}

impl GraphFixture {
    pub fn edges(&self) -> impl Iterator<Item = ((u64, u64, Option<&str>), &EdgeUpdatesFixture)> {
        self.edges.iter()
    }

    pub fn nodes(&self) -> impl Iterator<Item = (u64, &NodeUpdatesFixture)> {
        self.nodes.iter()
    }
}

#[derive(Default, Clone, PartialEq, Serialize, Deserialize)]
pub struct NodeFixture(pub HashMap<u64, NodeUpdatesFixture>);

impl Debug for NodeFixture {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        let json = serde_json::to_string(self).unwrap();
        f.write_str(&json)
    }
}

impl FromIterator<(u64, NodeUpdatesFixture)> for NodeFixture {
    fn from_iter<T: IntoIterator<Item = (u64, NodeUpdatesFixture)>>(iter: T) -> Self {
        Self(iter.into_iter().collect())
    }
}

impl NodeFixture {
    pub fn iter(&self) -> impl Iterator<Item = (u64, &NodeUpdatesFixture)> {
        self.0.iter().map(|(k, v)| (*k, v))
    }
}

impl IntoIterator for NodeFixture {
    type Item = (u64, NodeUpdatesFixture);
    type IntoIter = hash_map::IntoIter<u64, NodeUpdatesFixture>;

    fn into_iter(self) -> Self::IntoIter {
        self.0.into_iter()
    }
}

#[derive(Default, Clone, PartialEq, Serialize, Deserialize)]
pub struct PropUpdatesFixture {
    pub t_props: Vec<(i64, Vec<(String, Prop)>)>,
    pub c_props: Vec<(String, Prop)>,
}

impl Debug for PropUpdatesFixture {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        let json = serde_json::to_string(self).unwrap();
        f.write_str(&json)
    }
}

#[derive(Default, Clone, PartialEq, Serialize, Deserialize)]
pub struct NodeUpdatesFixture {
    pub props: PropUpdatesFixture,
    pub node_type: Option<Cow<'static, str>>,
    #[serde(default)] // backwards compatibility with old proptest regressions
    pub node_layer: Option<Cow<'static, str>>,
}

impl Debug for NodeUpdatesFixture {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        let json = serde_json::to_string(self).unwrap();
        f.write_str(&json)
    }
}

#[derive(Default, Clone, PartialEq, Serialize, Deserialize)]
pub struct EdgeUpdatesFixture {
    pub props: PropUpdatesFixture,
    pub deletions: Vec<i64>,
}

impl Debug for EdgeUpdatesFixture {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        let json = serde_json::to_string(self).unwrap();
        f.write_str(&json)
    }
}

#[derive(Default, Clone, PartialEq)]
pub struct EdgeFixture(pub HashMap<(u64, u64, Option<Cow<'static, str>>), EdgeUpdatesFixture>);

impl Serialize for EdgeFixture {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        let mut seq = serializer.serialize_seq(Some(self.0.len()))?;
        for v in self.iter() {
            seq.serialize_element(&v)?;
        }
        seq.end()
    }
}

struct Elements;

impl<'de> Visitor<'de> for Elements {
    type Value = EdgeFixture;

    fn expecting(&self, formatter: &mut Formatter) -> std::fmt::Result {
        formatter.write_str("a sequence edge updates")
    }

    fn visit_seq<A>(self, mut seq: A) -> Result<Self::Value, A::Error>
    where
        A: SeqAccess<'de>,
    {
        let mut elements = if let Some(size) = seq.size_hint() {
            HashMap::with_capacity(size)
        } else {
            HashMap::new()
        };
        while let Some((next_key, next_value)) = seq.next_element()? {
            elements.insert(next_key, next_value);
        }
        Ok(EdgeFixture(elements))
    }
}

impl<'de> Deserialize<'de> for EdgeFixture {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        deserializer.deserialize_seq(Elements)
    }
}

impl Debug for EdgeFixture {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        let json = serde_json::to_string(self).unwrap();
        f.write_str(&json)
    }
}

impl EdgeFixture {
    pub fn iter(&self) -> impl Iterator<Item = ((u64, u64, Option<&str>), &EdgeUpdatesFixture)> {
        self.0
            .iter()
            .map(|((src, dst, layer), v)| ((*src, *dst, layer.as_str()), v))
    }
}

impl IntoIterator for EdgeFixture {
    type Item = ((u64, u64, Option<Cow<'static, str>>), EdgeUpdatesFixture);
    type IntoIter = hash_map::IntoIter<(u64, u64, Option<Cow<'static, str>>), EdgeUpdatesFixture>;

    fn into_iter(self) -> Self::IntoIter {
        self.0.into_iter()
    }
}

impl<S: Into<Cow<'static, str>>> FromIterator<((u64, u64, Option<S>), EdgeUpdatesFixture)>
    for EdgeFixture
{
    fn from_iter<T: IntoIterator<Item = ((u64, u64, Option<S>), EdgeUpdatesFixture)>>(
        iter: T,
    ) -> Self {
        Self(
            iter.into_iter()
                .map(|((s, d, l), f)| ((s, d, l.map(|l| l.into())), f))
                .collect(),
        )
    }
}

impl<V, T, I: IntoIterator<Item = (V, T, Vec<(String, Prop)>)>> From<I> for NodeFixture
where
    u64: TryFrom<V>,
    i64: TryFrom<T>,
{
    fn from(value: I) -> Self {
        Self(
            value
                .into_iter()
                .filter_map(|(node, time, props)| {
                    Some((node.try_into().ok()?, (time.try_into().ok()?, props)))
                })
                .into_group_map()
                .into_iter()
                .map(|(k, t_props)| {
                    (
                        k,
                        NodeUpdatesFixture {
                            props: PropUpdatesFixture {
                                t_props,
                                ..Default::default()
                            },
                            node_type: None,
                            node_layer: None,
                        },
                    )
                })
                .collect(),
        )
    }
}

impl From<NodeFixture> for GraphFixture {
    fn from(node_fix: NodeFixture) -> Self {
        Self {
            nodes: node_fix,
            ..Default::default()
        }
    }
}

impl From<EdgeFixture> for GraphFixture {
    fn from(edges: EdgeFixture) -> Self {
        GraphFixture {
            edges,
            ..Default::default()
        }
    }
}

impl<
        V,
        T,
        I: IntoIterator<
            Item = (
                V,
                V,
                T,
                Vec<(String, Prop)>,
                Option<impl Into<Cow<'static, str>>>,
            ),
        >,
    > From<I> for GraphFixture
where
    u64: TryFrom<V>,
    i64: TryFrom<T>,
{
    fn from(edges: I) -> Self {
        let edges = edges
            .into_iter()
            .filter_map(|(src, dst, t, props, layer)| {
                Some((
                    (
                        src.try_into().ok()?,
                        dst.try_into().ok()?,
                        layer.map(|l| l.into()),
                    ),
                    (t.try_into().ok()?, props),
                ))
            })
            .into_group_map()
            .into_iter()
            .map(|(k, t_props)| {
                (
                    k,
                    EdgeUpdatesFixture {
                        props: PropUpdatesFixture {
                            t_props,
                            c_props: vec![],
                        },
                        deletions: vec![],
                    },
                )
            })
            .collect();
        Self {
            edges: EdgeFixture(edges),
            ..Default::default()
        }
    }
}

pub fn make_node_type() -> impl Strategy<Value = Option<Cow<'static, str>>> {
    proptest::sample::select(vec![
        None,
        Some(Cow::Borrowed("one")),
        Some(Cow::Borrowed("two")),
    ])
}

pub fn make_node_layer() -> impl Strategy<Value = Option<Cow<'static, str>>> {
    proptest::sample::select(vec![
        None,
        Some(Cow::Borrowed("a")),
        Some(Cow::Borrowed("b")),
    ])
}

pub fn make_node_types() -> impl Strategy<Value = Vec<&'static str>> {
    proptest::sample::subsequence(vec!["_default", "one", "two"], 0..=3)
}

pub fn build_window() -> impl Strategy<Value = (i64, i64)> {
    any::<(i64, i64)>()
}

fn make_props(schema: Vec<(String, PropType)>) -> impl Strategy<Value = Vec<(String, Prop)>> {
    let num_props = schema.len();
    proptest::sample::subsequence(schema, 0..=num_props).prop_flat_map(|schema| {
        schema
            .into_iter()
            .map(|(k, v)| prop(&v).prop_map(move |prop| (k.clone(), prop)))
            .collect::<Vec<_>>()
    })
}

fn prop_schema(num_props: RangeInclusive<usize>) -> impl Strategy<Value = Vec<(String, PropType)>> {
    proptest::collection::hash_map(num_props.clone(), prop_type(*num_props.end()), num_props)
        .prop_map(|v| v.into_iter().map(|(k, p)| (k.to_string(), p)).collect())
}

fn t_props(
    schema: Vec<(String, PropType)>,
    num_props: RangeInclusive<usize>,
) -> impl Strategy<Value = Vec<(i64, Vec<(String, Prop)>)>> {
    proptest::collection::vec((any::<i64>(), make_props(schema)), num_props)
}

fn prop_updates(
    schema: Vec<(String, PropType)>,
    num_props: RangeInclusive<usize>,
) -> impl Strategy<Value = PropUpdatesFixture> {
    let t_props = t_props(schema.clone(), num_props);
    let c_props = make_props(schema);
    (t_props, c_props).prop_map(|(t_props, c_props)| {
        if t_props.is_empty() {
            PropUpdatesFixture {
                t_props,
                c_props: vec![],
            }
        } else {
            PropUpdatesFixture { t_props, c_props }
        }
    })
}

fn node_updates(
    schema: Vec<(String, PropType)>,
    num_updates: RangeInclusive<usize>,
) -> impl Strategy<Value = NodeUpdatesFixture> {
    (
        prop_updates(schema, num_updates),
        make_node_type(),
        make_node_layer(),
    )
        .prop_map(|(props, node_type, node_layer)| NodeUpdatesFixture {
            props,
            node_type,
            node_layer,
        })
}

fn edge_updates(
    schema: Vec<(String, PropType)>,
    num_updates: RangeInclusive<usize>,
    deletions: bool,
) -> impl Strategy<Value = EdgeUpdatesFixture> {
    let del_len = if deletions { *num_updates.end() } else { 0 };
    (
        prop_updates(schema, num_updates),
        proptest::collection::vec(-150i64..150, 0..=del_len),
    )
        .prop_map(|(props, deletions)| EdgeUpdatesFixture { props, deletions })
}

pub fn build_nodes_dyn(
    num_nodes: RangeInclusive<usize>,
    num_props: RangeInclusive<usize>,
    num_updates: RangeInclusive<usize>,
) -> impl Strategy<Value = NodeFixture> {
    let schema = prop_schema(num_props);
    schema.prop_flat_map(move |schema| {
        num_nodes
            .clone()
            .map(|node| {
                (
                    Just(node as u64),
                    node_updates(schema.clone(), num_updates.clone()),
                )
            })
            .collect_vec()
            .prop_map(|updates| {
                NodeFixture::from_iter(
                    updates
                        .into_iter()
                        .filter(|(_, v)| !v.props.t_props.is_empty()),
                )
            })
    })
}

pub fn build_edge_list_dyn(
    num_edges: RangeInclusive<usize>,
    num_nodes: RangeInclusive<usize>,
    num_properties: RangeInclusive<usize>,
    num_updates: RangeInclusive<usize>,
    del_edges: bool,
) -> impl Strategy<Value = EdgeFixture> {
    let schema = prop_schema(num_properties);
    schema.prop_flat_map(move |schema| {
        proptest::collection::hash_map(
            (
                num_nodes.clone().prop_map(|n| n as u64),
                num_nodes.clone().prop_map(|n| n as u64),
                proptest::sample::select(vec![
                    Some(Cow::Borrowed("a")),
                    Some(Cow::Borrowed("b")),
                    None,
                ]),
            ),
            edge_updates(schema.clone(), num_updates.clone(), del_edges),
            num_edges.clone(),
        )
        .prop_map(|values| {
            EdgeFixture::from_iter(
                values
                    .into_iter()
                    .filter(|(_, updates)| !updates.props.t_props.is_empty()),
            )
        })
    })
}

pub fn build_props_dyn(
    num_props: RangeInclusive<usize>,
) -> impl Strategy<Value = PropUpdatesFixture> {
    let schema = prop_schema(num_props.clone());
    schema.prop_flat_map(move |schema| prop_updates(schema, num_props.clone()))
}

pub fn build_graph_strat(
    num_nodes: usize,
    num_edges: usize,
    num_properties: usize,
    num_updates: usize,
    del_edges: bool,
) -> impl Strategy<Value = GraphFixture> {
    build_graph_strat_r(
        0..=num_nodes,
        0..=num_edges,
        0..=num_properties,
        0..=num_updates,
        del_edges,
        false,
    )
}

pub fn build_graph_strat_r(
    num_nodes: RangeInclusive<usize>,
    num_edges: RangeInclusive<usize>,
    num_properties: RangeInclusive<usize>,
    num_updates: RangeInclusive<usize>,
    del_edges: bool,
    graph_updates: bool,
) -> impl Strategy<Value = GraphFixture> {
    let nodes = build_nodes_dyn(
        num_nodes.clone(),
        num_properties.clone(),
        num_updates.clone(),
    );
    let edges = build_edge_list_dyn(
        num_edges,
        num_nodes,
        num_properties.clone(),
        num_updates,
        del_edges,
    );
    let graph = if graph_updates {
        build_props_dyn(num_properties).boxed()
    } else {
        Just(PropUpdatesFixture::default()).boxed()
    };

    (nodes, edges, graph).prop_map(|(nodes, edges, graph)| GraphFixture {
        nodes,
        edges,
        graph,
    })
}

pub fn build_node_props(
    max_num_nodes: u64,
) -> impl Strategy<Value = Vec<(u64, Option<String>, Option<i64>)>> {
    (0..max_num_nodes).prop_flat_map(|num_nodes| {
        (0..num_nodes)
            .map(|node| (Just(node), any::<Option<String>>(), any::<Option<i64>>()))
            .collect_vec()
    })
}

pub fn build_graph_from_edge_list<'a>(
    edge_list: impl IntoIterator<Item = &'a (u64, u64, i64, String, i64)>,
) -> Graph {
    let g = Graph::new();
    for (src, dst, time, str_prop, int_prop) in edge_list {
        g.add_edge(
            *time,
            src,
            dst,
            [
                ("str_prop", str_prop.as_str().into_prop()),
                ("int_prop", int_prop.into_prop()),
            ],
            None,
        )
        .unwrap();
    }
    g
}

pub(crate) fn build_graph_from_edge_list_with_event_id<'a>(
    edge_list: impl IntoIterator<Item = (u64, u64, i64, usize, &'a String, i64)>,
) -> Graph {
    let g = Graph::new();
    for (src, dst, time, event_id, str_prop, int_prop) in edge_list {
        g.add_edge(
            (time, event_id),
            src,
            dst,
            [
                ("str_prop", Prop::str(str_prop.as_ref())),
                ("int_prop", int_prop.into_prop()),
            ],
            None,
        )
        .unwrap();
    }
    g
}

pub fn build_graph(graph_fix: &GraphFixture) -> Arc<Storage> {
    let g = Arc::new(Storage::new_with_config(Args::default()).unwrap());
    apply_graph_fixture(&g, graph_fix, 0);
    g
}

/// Applies a fixture's updates to an existing graph, offsetting every node id
/// by `id_offset`.
pub fn apply_graph_fixture<
    G: StaticGraphViewOps + PropertyAdditionOps + AdditionOps + DeletionOps,
>(
    g: &G,
    graph_fix: &GraphFixture,
    id_offset: u64,
) {
    for ((src, dst, layer), updates) in graph_fix.edges() {
        let (src, dst) = (src + id_offset, dst + id_offset);
        for (t, props) in updates.props.t_props.iter() {
            g.add_edge(*t, src, dst, props.clone(), layer).unwrap();
        }
        for t in updates.deletions.iter() {
            g.delete_edge(*t, src, dst, layer).unwrap();
        }
        if let Some(e) = g.edge(src, dst) {
            if !updates.props.c_props.is_empty() {
                e.add_metadata(updates.props.c_props.clone(), layer)
                    .unwrap();
            }
        }
    }

    for (node, updates) in graph_fix.nodes() {
        let node = node + id_offset;
        let node_layer = updates.node_layer.as_str();
        for (t, props) in updates.props.t_props.iter() {
            g.add_node(*t, node, props.clone(), None, node_layer)
                .unwrap();
        }
        if let Some(node) = g.node(node) {
            node.add_metadata(updates.props.c_props.clone()).unwrap();
            if let Some(node_type) = updates.node_type.as_str() {
                node.set_node_type(node_type).unwrap();
            }
        }
    }

    for (t, props) in &graph_fix.graph.t_props {
        g.add_properties(*t, props.clone()).unwrap();
    }

    if !graph_fix.graph.c_props.is_empty() {
        g.add_metadata(graph_fix.graph.c_props.clone()).unwrap();
    }
}

pub fn build_graph_layer(graph_fix: &GraphFixture, layers: &[&str]) -> Arc<Storage> {
    let g = Arc::new(Storage::new_with_config(Args::default()).unwrap());
    let mutable = g.mutable().unwrap();
    let mut counter = 0usize;
    let actual_layer_set: HashSet<_> = graph_fix
        .edges()
        .filter(|(_, updates)| !updates.deletions.is_empty() || !updates.props.t_props.is_empty())
        .map(|((_, _, layer), _)| layer.unwrap_or("_default"))
        .chain(
            graph_fix
                .nodes()
                .filter(|(_, updates)| !updates.props.t_props.is_empty())
                .map(|(_, updates)| {
                    updates
                        .node_layer
                        .as_str()
                        .unwrap_or(STATIC_GRAPH_LAYER_NAME)
                }),
        )
        .collect();

    // make sure the graph has the layers in the right order
    for layer in layers {
        if actual_layer_set.contains(layer) {
            mutable.resolve_layer(Some(layer));
        }
    }

    let layers = g.edge_meta().layer_meta();
    for ((src, dst, layer), updates) in graph_fix.edges() {
        // properties always exist in the graph
        for (_, props) in updates.props.t_props.iter() {
            for (key, value) in props {
                mutable
                    .resolve_edge_property(key, value.dtype(), false)
                    .unwrap();
            }
        }
        for (key, value) in updates.props.c_props.iter() {
            mutable
                .resolve_edge_property(key, value.dtype(), true)
                .unwrap();
        }

        // `counter` tracks the event id `build_graph` assigns, which also advances for
        // metadata updates on nodes and edges that exist in the unfiltered graph
        if layers.contains(layer.unwrap_or("_default")) {
            for (t, props) in updates.props.t_props.iter() {
                g.add_edge((*t, counter), src, dst, props.clone(), layer)
                    .unwrap();
                counter += 1;
            }
            for t in updates.deletions.iter() {
                g.delete_edge((*t, counter), src, dst, layer).unwrap();
                counter += 1;
            }
            if let Some(e) = g.edge(src, dst) {
                if !updates.props.c_props.is_empty() {
                    e.add_metadata(updates.props.c_props.clone(), layer)
                        .unwrap();
                    counter += 1;
                }
            }
        } else {
            counter += updates.props.t_props.len() + updates.deletions.len();
            if !updates.props.c_props.is_empty() {
                counter += 1;
            }
        }
    }

    // Make sure to apply node type and metadata (c_props) whenever the node is present in
    // the resulting graph (which can happen via an edge endpoint even when the
    // node-add was skipped)
    for (node, updates) in graph_fix.nodes() {
        // Register property keys in the expected graph's meta too so it consistently surfaces an empty
        // list for a prop with no values rather than the prop key being absent on one side.
        for (_, props) in updates.props.t_props.iter() {
            for (key, value) in props {
                mutable
                    .resolve_node_property(key, value.dtype(), false)
                    .unwrap();
            }
        }
        for (key, value) in updates.props.c_props.iter() {
            mutable
                .resolve_node_property(key, value.dtype(), true)
                .unwrap();
        }

        let node_layer = updates.node_layer.as_str();
        let visible = match node_layer {
            None => true,
            Some(l) => layers.contains(l),
        };
        if visible {
            for (t, props) in updates.props.t_props.iter() {
                g.add_node((*t, counter), node, props.clone(), None, node_layer)
                    .unwrap();
                counter += 1;
            }
        } else {
            counter += updates.props.t_props.len();
        }
        if let Some(node) = g.node(node) {
            node.add_metadata(updates.props.c_props.clone()).unwrap();
            if let Some(node_type) = updates.node_type.as_str() {
                node.set_node_type(node_type).unwrap();
            }
        }
        // `build_graph` adds metadata and sets the type of every node in the unfiltered graph
        if !updates.props.t_props.is_empty() {
            counter += 1 + usize::from(updates.node_type.is_some());
        }
    }
    g
}

pub fn add_node_props<'a>(
    graph: &'a Graph,
    nodes: impl IntoIterator<Item = &'a (u64, Option<String>, Option<i64>)>,
) {
    for (node, str_prop, int_prop) in nodes {
        let props = [
            str_prop.as_deref().map(|v| ("str_prop", v.into_prop())),
            int_prop.as_ref().map(|v| ("int_prop", (*v).into())),
        ]
        .into_iter()
        .flatten();
        graph.add_node(0, *node, props, None, None).unwrap();
    }
}

pub(crate) fn add_node_props_with_event_id<'a>(
    graph: &'a Graph,
    nodes: impl IntoIterator<Item = (u64, usize, Option<&'a String>, Option<i64>)>,
) {
    for (node, event_id, str_prop, int_prop) in nodes {
        let props = [
            str_prop.map(|v| ("str_prop", Prop::str(v.as_ref()))),
            int_prop.as_ref().map(|v| ("int_prop", (*v).into())),
        ]
        .into_iter()
        .flatten();
        graph
            .add_node((0, event_id), node, props, None, None)
            .unwrap();
    }
}

pub fn node_filtered_graph(
    edge_list: &[(u64, u64, i64, String, i64)],
    nodes: &[(u64, Option<String>, Option<i64>)],
    filter: impl Fn(Option<&String>, Option<&i64>) -> bool,
) -> Graph {
    let node_map: HashMap<_, _> = nodes
        .iter()
        .map(|(n, str_v, int_v)| (n, (str_v.as_ref(), int_v.as_ref())))
        .collect();
    let g = build_graph_from_edge_list_with_event_id(
        edge_list
            .iter()
            .enumerate()
            .map(|(idx, (src, dst, t, str, v))| (*src, *dst, *t, idx, str, *v))
            .filter(|(src, dst, ..)| {
                let (src_str_v, src_int_v) = node_map.get(src).copied().unwrap_or_default();
                let (dst_str_v, dst_int_v) = node_map.get(dst).copied().unwrap_or_default();
                filter(src_str_v, src_int_v) && filter(dst_str_v, dst_int_v)
            }),
    );
    add_node_props_with_event_id(
        &g,
        nodes
            .iter()
            .enumerate()
            .map(|(event_id, (n, str_v, int_v))| {
                (*n, event_id + edge_list.len(), str_v.as_ref(), *int_v)
            })
            .filter(|(.., str_v, int_v)| filter(*str_v, int_v.as_ref())),
    );
    g
}

#[derive(Clone, Serialize, Deserialize)]
pub enum GraphMutation {
    AddNode {
        node: u64,
        time: i64,
        props: Vec<(String, Prop)>,
        node_type: Option<Cow<'static, str>>,
        metadata: Vec<(String, Prop)>,
        // backwards compatible with existing JSON regression files
        #[serde(default)]
        layer: Option<Cow<'static, str>>,
    },
    AddEdge {
        src: u64,
        dst: u64,
        time: i64,
        props: Vec<(String, Prop)>,
        metadata: Vec<(String, Prop)>,
        layer: Option<Cow<'static, str>>,
    },
    DeleteEdge {
        src: u64,
        dst: u64,
        time: i64,
        layer: Option<Cow<'static, str>>,
    },
    AddGraphProperties {
        time: i64,
        props: Vec<(String, Prop)>,
    },
    AddGraphMetadata {
        props: Vec<(String, Prop)>,
    },
    DropAndLoad,
}

#[derive(Clone, Serialize, Deserialize)]
pub struct GraphMutations(pub Vec<GraphMutation>);

impl Deref for GraphMutations {
    type Target = Vec<GraphMutation>;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl IntoIterator for GraphMutations {
    type Item = GraphMutation;
    type IntoIter = std::vec::IntoIter<Self::Item>;

    fn into_iter(self) -> Self::IntoIter {
        self.0.into_iter()
    }
}

impl Debug for GraphMutations {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        let json = serde_json::to_string(self).unwrap();
        f.write_str(&json)
    }
}

impl Debug for GraphMutation {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        let json = serde_json::to_string(self).unwrap();
        f.write_str(&json)
    }
}

#[derive(Clone, Serialize, Deserialize)]
pub struct TestInput {
    pub fixture: GraphFixture,
    pub updates: GraphMutations,
}

impl Debug for TestInput {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        let json = serde_json::to_string(self).unwrap();
        f.write_str(&json)
    }
}

pub fn generate_mutations(
    num_nodes: RangeInclusive<usize>,
    num_edges: RangeInclusive<usize>,
    num_properties: RangeInclusive<usize>,
    num_updates: RangeInclusive<usize>,
    num_drops: RangeInclusive<usize>,
    del_edges: bool,
    graph_updates: bool,
) -> impl Strategy<Value = TestInput> {
    let fixture = build_graph_strat_r(
        num_nodes,
        num_edges,
        num_properties,
        num_updates,
        del_edges,
        graph_updates,
    );

    (fixture, num_drops).prop_perturb(|(fixture, num_drops), mut rng| {
        let mut updates = Vec::new();
        let mut earliest = i64::MAX;
        let mut latest = i64::MIN;

        for (node, update_fixture) in fixture.nodes.clone() {
            let mut c_props = update_fixture.props.c_props;
            let node_type = update_fixture.node_type;
            let node_layer = update_fixture.node_layer;

            for (time, props) in update_fixture.props.t_props {
                let metadata = mem::take(&mut c_props);
                earliest = earliest.min(time);
                latest = latest.max(time);

                updates.push(GraphMutation::AddNode {
                    node,
                    time,
                    props,
                    node_type: node_type.clone(),
                    metadata,
                    layer: node_layer.clone(),
                })
            }
        }

        for ((src, dst, layer), update_fixture) in fixture.edges.clone() {
            let mut c_props = update_fixture.props.c_props;

            for (time, props) in update_fixture.props.t_props {
                let metadata = mem::take(&mut c_props);
                earliest = earliest.min(time);
                latest = latest.max(time);
                updates.push(GraphMutation::AddEdge {
                    src,
                    dst,
                    time,
                    layer: layer.clone(),
                    props,
                    metadata,
                })
            }

            for time in update_fixture.deletions {
                earliest = earliest.min(time);
                latest = latest.max(time);
                updates.push(GraphMutation::DeleteEdge {
                    time,
                    src,
                    dst,
                    layer: layer.clone(),
                })
            }
        }

        for (time, props) in fixture.graph.t_props.clone() {
            updates.push(GraphMutation::AddGraphProperties { time, props })
        }
        if !fixture.graph.c_props.is_empty() {
            updates.push(GraphMutation::AddGraphMetadata {
                props: fixture.graph.c_props.clone(),
            })
        }

        for _ in 0..num_drops {
            updates.push(GraphMutation::DropAndLoad);
        }

        updates.shuffle(&mut rng);
        TestInput {
            fixture,
            updates: GraphMutations(updates),
        }
    })
}

pub fn handle_update(graph: &Graph, update: GraphMutation) {
    match update {
        GraphMutation::AddNode {
            node,
            time,
            props,
            node_type,
            metadata,
            layer,
        } => {
            graph
                .add_node(time, node, props, node_type.as_str(), layer.as_str())
                .unwrap()
                .add_metadata(metadata)
                .unwrap();
        }
        GraphMutation::AddEdge {
            src,
            dst,
            time,
            layer,
            props,
            metadata,
        } => {
            graph
                .add_edge(time, src, dst, props, layer.as_str())
                .unwrap()
                .add_metadata(metadata, layer.as_str())
                .unwrap();
        }
        GraphMutation::DeleteEdge {
            src,
            dst,
            time,
            layer,
        } => {
            graph.delete_edge(time, src, dst, layer.as_str()).unwrap();
        }

        GraphMutation::DropAndLoad => {}
        GraphMutation::AddGraphProperties { time, props } => {
            graph.add_properties(time, props).unwrap();
        }
        GraphMutation::AddGraphMetadata { props } => {
            graph.add_metadata(props).unwrap();
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::utils::{EdgeFixture, EdgeUpdatesFixture, GraphFixture, PropUpdatesFixture};
    use raphtory_api::core::entities::properties::prop::Prop;

    #[test]
    fn test_debug_impl() {
        let edges1_props = EdgeUpdatesFixture {
            props: PropUpdatesFixture {
                t_props: vec![
                    (2433054617899119663, vec![]),
                    (
                        5623371002478468619,
                        vec![("0".to_owned(), Prop::I64(-180204069376666762))],
                    ),
                ],
                c_props: vec![],
            },
            deletions: vec![-3684372592923241629, 3668280323305195349],
        };

        let edges2_props = EdgeUpdatesFixture {
            props: PropUpdatesFixture {
                t_props: vec![
                    (
                        -7888823724540213280,
                        vec![("0".to_owned(), Prop::I64(1339447446033500001))],
                    ),
                    (-3792330935693192039, vec![]),
                    (
                        4049942931077033460,
                        vec![("0".to_owned(), Prop::I64(-544773539725842277))],
                    ),
                    (5085404190610173488, vec![]),
                    (1445770503123270290, vec![]),
                    (-5628624083683143619, vec![]),
                    (-394401628579820652, vec![]),
                    (-2398199704888544233, vec![]),
                ],
                c_props: vec![("0".to_owned(), Prop::I64(-1877019573933389749))],
            },
            deletions: vec![
                3969804007878301015,
                7040207277685112004,
                7380699292468575143,
                3332576590029503186,
                -1107894292705275349,
                6647229517972286485,
                6359226207899406831,
            ],
        };

        let edges: EdgeFixture = [
            ((2, 7, Some("b")), edges1_props),
            ((7, 2, Some("a")), edges2_props),
        ]
        .into_iter()
        .collect();

        let res = format!("{edges:?}");
        let parsed: EdgeFixture = serde_json::from_str(&res).unwrap();

        assert_eq!(edges, parsed);

        let graph_f = GraphFixture {
            edges,
            ..Default::default()
        };

        let res = format!("{graph_f:?}");
        let parsed: GraphFixture = serde_json::from_str(&res).unwrap();

        assert_eq!(graph_f, parsed);
    }
}

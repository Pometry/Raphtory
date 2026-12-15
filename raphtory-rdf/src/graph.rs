//! [`RdfView`] and [`RdfGraph`]: the RDF APIs over a persistent graph view.
//! Writing a triple is one `add_edge` or `delete_edge` event; a document goes through the bulk
//! edge loader in chunks.
use crate::{
    export::write_rdf,
    mapping::{is_rdf11_term, layer_name_of, name_of},
    query, results,
    shacl::{ShaclOptions, ShaclReport, ShaclShapes},
    RdfError, RdfFormat, SparqlFormat, SparqlOptions, SparqlResults, TermRef, TripleRef,
    WriteStats, RESERVED_NS,
};
use arrow_array::{
    builder::{ArrayBuilder, StringBuilder},
    ArrayRef, Int64Array, UInt64Array,
};
use oxigraph::io::RdfParser;
use raphtory::{
    arrow_loader::{
        dataframe::{DFChunk, DFView},
        df_loaders::edges::{load_edges_from_df_prefetch, ColumnNames},
    },
    core::entities::nodes::node_ref::AsNodeRef,
    db::{
        api::{
            state::ops::filter::NodeTypeFilterOp,
            view::{
                internal::{GraphView, InternalFilter, MaterializedGraph},
                DynamicGraph, IntoDynamic, StaticGraphViewOps,
            },
        },
        graph::views::{
            cached_view::CachedView, filter::node_filtered_graph::NodeFilteredGraph,
            node_subgraph::NodeSubgraph, valid_graph::ValidGraph,
        },
    },
    errors::GraphError,
    prelude::*,
};
use raphtory_api::{
    core::utils::time::{InputTime, TryIntoInputTime},
    GraphType,
};
use std::{
    borrow::Cow,
    fs::File,
    io::{Read, Write},
    iter,
    path::Path,
    sync::Arc,
};

/// Triples per chunk of a document handed to the bulk loader, unless set on the graph.
const DEFAULT_CHUNK_ROWS: usize = 1 << 16;

/// A whole graph viewed as RDF with persistent semantics: the place to load and retract triples.
/// `RdfGraph::from(graph)` shares an event graph's storage; its event views still show retractions.
pub type RdfGraph = RdfView<PersistentGraph>;

/// A persistent graph view seen as RDF: one triple per `(edge, layer)` pair visible in it.
#[derive(Clone, Debug)]
pub struct RdfView<G = DynamicGraph>(pub(crate) G, usize);

impl RdfGraph {
    /// A new empty graph in memory.
    pub fn new() -> Self {
        Self(PersistentGraph::new(), DEFAULT_CHUNK_ROWS)
    }

    /// Loads and retracts documents `chunk_rows` triples at a time; `None` is the default.
    pub fn with_chunk_rows(mut self, chunk_rows: impl Into<Option<usize>>) -> Self {
        self.1 = chunk_rows.into().unwrap_or(DEFAULT_CHUNK_ROWS).max(1);
        self
    }

    /// Asserts every triple of the document at `time` (Turtle if `format` is `None`).
    /// Blank nodes get fresh labels and named graphs are rejected; not atomic.
    /// A bulk load, as `load_edges`: the graph is locked for the whole load and the load is
    /// not written to the WAL.
    pub fn load_rdf<T: TryIntoInputTime>(
        &self,
        time: T,
        data: impl Read + Send,
        format: impl Into<Option<RdfFormat>>,
        base_iri: Option<&str>,
    ) -> Result<usize, RdfError> {
        let time = time.try_into_input_time()?;
        let format = format.into().unwrap_or(RdfFormat::Turtle);
        read_document(&self.0, time, data, format, base_iri, false, self.1)
    }

    /// [`load_rdf`](Self::load_rdf) of a file, in `format` or the one its extension names.
    pub fn load_rdf_path<T: TryIntoInputTime>(
        &self,
        time: T,
        path: impl AsRef<Path>,
        format: impl Into<Option<RdfFormat>>,
        base_iri: Option<&str>,
    ) -> Result<usize, RdfError> {
        let (file, format) = open_document(path.as_ref(), format.into())?;
        self.load_rdf(time, file, format, base_iri)
    }

    /// Retracts every triple of the document at `time`.
    /// Blank-node labels are used as written, so they must be the stored ones; not atomic.
    /// A bulk load, as [`load_rdf`](Self::load_rdf).
    pub fn retract_rdf<T: TryIntoInputTime>(
        &self,
        time: T,
        data: impl Read + Send,
        format: impl Into<Option<RdfFormat>>,
        base_iri: Option<&str>,
    ) -> Result<usize, RdfError> {
        let time = time.try_into_input_time()?;
        let format = format.into().unwrap_or(RdfFormat::Turtle);
        read_document(&self.0, time, data, format, base_iri, true, self.1)
    }

    /// [`retract_rdf`](Self::retract_rdf) of a file, as [`load_rdf_path`](Self::load_rdf_path).
    pub fn retract_rdf_path<T: TryIntoInputTime>(
        &self,
        time: T,
        path: impl AsRef<Path>,
        format: impl Into<Option<RdfFormat>>,
        base_iri: Option<&str>,
    ) -> Result<usize, RdfError> {
        let (file, format) = open_document(path.as_ref(), format.into())?;
        self.retract_rdf(time, file, format, base_iri)
    }

    /// Asserts one triple at `time`. Blank-node labels are used as written.
    pub fn add_triple<'a, T: TryIntoInputTime>(
        &self,
        time: T,
        triple: impl Into<TripleRef<'a>>,
    ) -> Result<(), RdfError> {
        let time = time.try_into_input_time()?;
        write_triple(&self.0, time, triple.into(), false, false)
    }

    /// Retracts one triple at `time`. Blank-node labels are used as written.
    pub fn retract_triple<'a, T: TryIntoInputTime>(
        &self,
        time: T,
        triple: impl Into<TripleRef<'a>>,
    ) -> Result<(), RdfError> {
        let time = time.try_into_input_time()?;
        write_triple(&self.0, time, triple.into(), true, false)
    }
}

impl Default for RdfGraph {
    fn default() -> Self {
        Self::new()
    }
}

impl From<Graph> for RdfGraph {
    fn from(graph: Graph) -> Self {
        Self(graph.persistent_graph(), DEFAULT_CHUNK_ROWS)
    }
}

impl From<PersistentGraph> for RdfGraph {
    fn from(graph: PersistentGraph) -> Self {
        Self(graph, DEFAULT_CHUNK_ROWS)
    }
}

impl From<MaterializedGraph> for RdfGraph {
    fn from(graph: MaterializedGraph) -> Self {
        match graph {
            MaterializedGraph::EventGraph(graph) => graph.into(),
            MaterializedGraph::PersistentGraph(graph) => graph.into(),
        }
    }
}

impl<G: GraphView> RdfView<G> {
    /// The RDF view of a persistent graph view; fails on an event graph view.
    pub fn from_view(view: G) -> Result<Self, RdfError> {
        match view.graph_type() {
            GraphType::PersistentGraph => Ok(Self(view, DEFAULT_CHUNK_ROWS)),
            GraphType::EventGraph => Err(RdfError::NotPersistent),
        }
    }

    /// The view as a Raphtory graph view.
    pub fn graph(&self) -> &G {
        &self.0
    }
}

impl<G: StaticGraphViewOps> RdfView<G> {
    /// The triples valid at the end of this view ([`GraphViewOps::valid`]).
    pub fn valid(&self) -> RdfView<ValidGraph<G>> {
        RdfView(self.0.valid(), self.1)
    }

    /// The view restricted to `nodes` ([`GraphViewOps::subgraph`]).
    pub fn subgraph<I: IntoIterator<Item = V>, V: AsNodeRef>(
        &self,
        nodes: I,
    ) -> RdfView<NodeSubgraph<G>> {
        RdfView(self.0.subgraph(nodes), self.1)
    }

    /// The view restricted to nodes of `node_types` ([`GraphViewOps::subgraph_node_types`]).
    pub fn subgraph_node_types<I: IntoIterator<Item = V>, V: AsRef<str>>(
        &self,
        node_types: I,
    ) -> RdfView<NodeFilteredGraph<G, NodeTypeFilterOp>> {
        RdfView(self.0.subgraph_node_types(node_types), self.1)
    }

    /// The view without `nodes` ([`GraphViewOps::exclude_nodes`]).
    pub fn exclude_nodes<I: IntoIterator<Item = V>, V: AsNodeRef>(
        &self,
        nodes: I,
    ) -> RdfView<NodeSubgraph<G>> {
        RdfView(self.0.exclude_nodes(nodes), self.1)
    }

    /// The view with its visible nodes and edges precomputed ([`GraphViewOps::cache_view`]).
    pub fn cache_view(&self) -> RdfView<CachedView<G>> {
        RdfView(self.0.cache_view(), self.1)
    }
}

impl<'graph, G: GraphView + 'graph> InternalFilter<'graph> for RdfView<G> {
    type Graph = G;
    type Filtered<FilteredGraph: GraphView + 'graph> = RdfView<FilteredGraph>;

    fn base_graph(&self) -> &Self::Graph {
        &self.0
    }

    fn apply_filter<FilteredGraph: GraphView + 'graph>(
        &self,
        filtered_graph: FilteredGraph,
    ) -> Self::Filtered<FilteredGraph> {
        RdfView(filtered_graph, self.1)
    }
}

impl<G: StaticGraphViewOps + IntoDynamic> RdfView<G> {
    /// Writes the triples of the view in `format` (N-Triples if `None`).
    /// Triples with a literal subject are skipped and counted.
    pub fn to_rdf<W: Write>(
        &self,
        writer: W,
        format: impl Into<Option<RdfFormat>>,
    ) -> Result<WriteStats, RdfError> {
        let format = format.into().unwrap_or(RdfFormat::NTriples);
        write_rdf(self.0.clone().into_dynamic(), writer, format)
    }

    /// [`to_rdf`](Self::to_rdf) into a string.
    pub fn to_rdf_string(&self, format: impl Into<Option<RdfFormat>>) -> Result<String, RdfError> {
        let mut document = Vec::new();
        self.to_rdf(&mut document, format)?;
        Ok(String::from_utf8(document)?)
    }

    /// [`to_rdf`](Self::to_rdf) into a file, in `format`, else its extension's, else N-Triples.
    pub fn to_rdf_path(
        &self,
        path: impl AsRef<Path>,
        format: impl Into<Option<RdfFormat>>,
    ) -> Result<WriteStats, RdfError> {
        let path = path.as_ref();
        let format = match format.into() {
            Some(format) => format,
            None if path.extension().is_none_or(|e| e.is_empty()) => RdfFormat::NTriples,
            None => RdfFormat::from_path(path)?,
        };
        let file = File::create(path).map_err(|error| {
            GraphError::IOErrorMsg(format!("cannot create '{}': {error}", path.display()))
        })?;
        self.to_rdf(file, format)
    }

    /// Runs a SPARQL 1.1 query on the triples of the view and collects the results.
    /// `DESCRIBE` can stop early at a triple with a literal subject; `CONSTRUCT` drops those.
    pub fn sparql(&self, query: &str, options: &SparqlOptions) -> Result<SparqlResults, RdfError> {
        query::sparql(&self.0.clone().into_dynamic(), query, options)
    }

    /// Runs a SPARQL 1.1 query and streams its results to `writer` in `format`.
    /// On an evaluation error `writer` may hold the start of the document.
    pub fn sparql_to_writer<W: Write + Send>(
        &self,
        query: &str,
        writer: W,
        format: impl Into<SparqlFormat>,
        options: &SparqlOptions,
    ) -> Result<WriteStats, RdfError> {
        results::sparql_to_writer(
            &self.0.clone().into_dynamic(),
            query,
            writer,
            format.into(),
            options,
        )
    }

    /// [`sparql_to_writer`](Self::sparql_to_writer) into a string.
    pub fn sparql_to_string(
        &self,
        query: &str,
        format: impl Into<SparqlFormat>,
        options: &SparqlOptions,
    ) -> Result<String, RdfError> {
        let mut document = Vec::new();
        self.sparql_to_writer(query, &mut document, format, options)?;
        Ok(String::from_utf8(document)?)
    }

    /// Validates the triples [`to_rdf`](Self::to_rdf) writes against SHACL shapes.
    pub fn validate_shacl(
        &self,
        shapes: &ShaclShapes,
        options: &ShaclOptions,
    ) -> Result<ShaclReport, RdfError> {
        shapes.validate(self.0.clone().into_dynamic(), options)
    }
}

fn unstorable(t: TermRef<'_>) -> RdfError {
    if is_rdf11_term(t) {
        RdfError::NonCanonicalTerm(t.to_string())
    } else {
        RdfError::Rdf12Term(t.to_string())
    }
}

pub(crate) fn name(t: TermRef<'_>) -> Result<String, RdfError> {
    name_of(t).ok_or_else(|| unstorable(t))
}

pub(crate) fn layer(t: TermRef<'_>) -> Result<String, RdfError> {
    layer_name_of(t).ok_or_else(|| unstorable(t))
}

/// `parsed_iris`: the IRIs were checked by a parser as `NamedNode::new` checks them, so an IRI
/// outside [`RESERVED_NS`] is its own node and layer name and needs no round trip.
fn write_triple<G: AdditionOps + DeletionOps>(
    g: &G,
    time: InputTime,
    triple: TripleRef<'_>,
    retract: bool,
    parsed_iris: bool,
) -> Result<(), RdfError> {
    let s = named(triple.subject.into(), parsed_iris, name)?;
    let p = named(triple.predicate.into(), parsed_iris, layer)?;
    let o = named(triple.object, parsed_iris, name)?;
    if retract {
        g.delete_edge(time, &*s, &*o, Some(&p))?;
    } else {
        g.add_edge(time, &*s, &*o, NO_PROPS, Some(&p))?;
    }
    Ok(())
}

pub(crate) fn named<'a>(
    t: TermRef<'a>,
    parsed_iris: bool,
    full: fn(TermRef<'_>) -> Result<String, RdfError>,
) -> Result<Cow<'a, str>, RdfError> {
    match t {
        TermRef::NamedNode(n) if parsed_iris && !n.as_str().starts_with(RESERVED_NS) => {
            Ok(Cow::Borrowed(n.as_str()))
        }
        _ => full(t).map(Cow::Owned),
    }
}

/// Reads the document in chunks of `chunk_rows` triples into the bulk edge loader. The triples
/// read before an error are written.
fn read_document<G: StaticGraphViewOps + PropertyAdditionOps + AdditionOps>(
    g: &G,
    time: InputTime,
    data: impl Read + Send,
    format: RdfFormat,
    base_iri: Option<&str>,
    retract: bool,
    chunk_rows: usize,
) -> Result<usize, RdfError> {
    let mut parser = RdfParser::from_format(format.to_oxigraph()).without_named_graphs();
    if !retract {
        parser = parser.rename_blank_nodes();
    }
    if let Some(base_iri) = base_iri {
        parser = parser.with_base_iri(base_iri).map_err(RdfError::from)?;
    }
    let parsed_iris =
        base_iri.is_none() && matches!(format, RdfFormat::NTriples | RdfFormat::NQuads);
    let (time, event_id) = match time {
        InputTime::Simple(time) => (time, None),
        InputTime::Indexed(time, event_id) => (time, Some(event_id as u64)),
    };
    // the parsers buffer their input themselves
    let mut quads = parser.for_reader(data);
    let mut count = 0;
    let mut error = None;
    let chunks = iter::from_fn(|| {
        if error.is_some() {
            return None;
        }
        let [mut src, mut dst, mut layers] = [(); 3].map(|_| StringBuilder::new());
        for quad in quads.by_ref().take(chunk_rows) {
            let names = quad.map_err(RdfError::from).and_then(|quad| {
                let triple: TripleRef<'_> = quad.as_ref().into();
                // every name is checked before any is appended, to keep the columns aligned
                let s = named(triple.subject.into(), parsed_iris, name)?;
                let p = named(triple.predicate.into(), parsed_iris, layer)?;
                let o = named(triple.object, parsed_iris, name)?;
                src.append_value(s);
                layers.append_value(p);
                dst.append_value(o);
                Ok(())
            });
            if let Err(e) = names {
                error = Some(e);
                break;
            }
        }
        let rows = src.len();
        if rows == 0 {
            return None;
        }
        count += rows;
        let mut chunk: Vec<ArrayRef> = vec![
            Arc::new(Int64Array::from_value(time, rows)),
            Arc::new(src.finish()),
            Arc::new(dst.finish()),
            Arc::new(layers.finish()),
        ];
        if let Some(event_id) = event_id {
            chunk.push(Arc::new(UInt64Array::from_value(event_id, rows)));
        }
        Some(Ok(DFChunk::new(chunk)))
    });
    let names = ["time", "src", "dst", "layer", "event_id"];
    let df_view = DFView {
        names: names.map(String::from).into(),
        chunks,
        num_rows: None,
    };
    let columns = ColumnNames::new(
        "time",
        event_id.map(|_| "event_id"),
        "src",
        "dst",
        Some("layer"),
    );
    load_edges_from_df_prefetch(df_view, columns, true, &[], &[], None, None, g, retract)?;
    match error {
        Some(error) => Err(error),
        None => Ok(count),
    }
}

pub(crate) fn open_document(
    path: &Path,
    format: Option<RdfFormat>,
) -> Result<(File, RdfFormat), RdfError> {
    let format = format.map_or_else(|| RdfFormat::from_path(path), Ok)?;
    // `File::open` opens a directory on Unix, and reading it fails later with a vaguer error
    if path.is_dir() {
        return Err(GraphError::IOErrorMsg(format!(
            "cannot open '{}': it is a directory",
            path.display()
        ))
        .into());
    }
    let file = File::open(path).map_err(|error| {
        GraphError::IOErrorMsg(format!("cannot open '{}': {error}", path.display()))
    })?;
    Ok((file, format))
}

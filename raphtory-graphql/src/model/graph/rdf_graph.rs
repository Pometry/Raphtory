//! The `rdfGraph` field of the query root and the `RdfGraph` object: a stored graph viewed as
//! RDF, with persistent semantics. Triples are written through `stageRdf` of the mutation root.
use crate::{
    config::concurrency_config::ConcurrencyConfig,
    data::Data,
    model::{
        graph::{
            filter_expr_input::GqlFilter, graph::GqlGraph, node_id::GqlNodeId,
            timeindex::GqlTimeInput, windowset::GqlGraphWindowSet, GqlAlignmentUnit, GqlGraphType,
            WindowDuration,
        },
        stage::{GqlStageError, GqlStagedGraph},
        MutRoot, QueryRoot,
    },
    plugin::schema::RegisterPlugin,
    sparql::{
        config::{shacl_options, sparql_options},
        format::GqlSparqlFormat,
        jobs::RdfJobs,
        run_limited, SparqlError,
    },
    GQLError,
};
use async_graphql::Context;
use dynamic_graphql::{
    internal::Registry, ExpandObject, ExpandObjectFields, Mutation, MutationFields, ResolvedObject,
    ResolvedObjectFields, Result,
};
use raphtory_rdf::{shacl::ShaclShapes, RdfError, RdfFormat, RdfGraph, RdfView, SparqlFormat};
use std::path::PathBuf;

/// Adds `rdfGraph` to the query root, `stageRdf` to the mutation root and, when
/// `shacl`, `validateShacl` to `RdfGraph`.
#[derive(Clone, Copy)]
pub struct RdfSchema {
    pub shacl: bool,
}

impl RegisterPlugin for RdfSchema {
    fn register(&self, registry: Registry) -> Registry {
        let registry = registry.register::<RdfGraphQuery>().register::<RdfMut>();
        if self.shacl {
            registry.register::<ShaclQuery>()
        } else {
            registry
        }
    }
}

#[derive(ExpandObject)]
pub struct RdfGraphQuery<'a>(&'a QueryRoot);

#[ExpandObjectFields]
impl<'a> RdfGraphQuery<'a> {
    /// A stored graph, event or persistent, viewed as RDF with persistent semantics.
    /// Null if the caller cannot read the graph.
    async fn rdf_graph(
        ctx: &Context<'_>,
        #[graphql(desc = "Graph path relative to the root namespace.")] path: &str,
    ) -> Result<Option<GqlRdfGraph>, GQLError> {
        let data = ctx.data_unchecked::<Data>();
        let graph = data
            .get_graph_with_read_permission(ctx, path, Some(GqlGraphType::Persistent))
            .await?;
        Ok(graph.map(|(folder, graph)| GqlGraph::new(folder, graph).into()))
    }
}

/// A graph viewed as RDF: one triple per visible edge and layer (source, layer, destination).
/// The RDF fields see exactly the triples of the view.
#[derive(ResolvedObject, Clone)]
#[graphql(name = "RdfGraph")]
pub struct GqlRdfGraph {
    graph: GqlGraph,
}

impl From<GqlGraph> for GqlRdfGraph {
    fn from(graph: GqlGraph) -> Self {
        Self { graph }
    }
}

impl GqlRdfGraph {
    fn view(&self) -> Result<RdfView, RdfError> {
        RdfView::from_view(self.graph.graph.clone())
    }
}

#[ResolvedObjectFields]
impl GqlRdfGraph {
    /// View restricted to the default layer.
    async fn default_layer(&self) -> Self {
        self.graph.default_layer().await.into()
    }

    /// View restricted to the named layers.
    async fn layers(
        &self,
        #[graphql(desc = "Layer names to include.")] names: Vec<String>,
    ) -> Result<Self, GQLError> {
        Ok(self.graph.layers(names).await?.into())
    }

    /// View with the named layers hidden.
    async fn exclude_layers(
        &self,
        #[graphql(desc = "Layer names to exclude.")] names: Vec<String>,
    ) -> Result<Self, GQLError> {
        Ok(self.graph.exclude_layers(names).await?.into())
    }

    /// View restricted to a single layer.
    async fn layer(&self, #[graphql(desc = "Layer name to include.")] name: String) -> Self {
        self.graph.layer(name).await.into()
    }

    /// View with one layer hidden.
    async fn exclude_layer(
        &self,
        #[graphql(desc = "Layer name to exclude.")] name: String,
    ) -> Self {
        self.graph.exclude_layer(name).await.into()
    }

    /// View restricted to a set of nodes and the edges between them.
    async fn subgraph(
        &self,
        #[graphql(desc = "Node ids to keep.")] nodes: Vec<GqlNodeId>,
    ) -> Result<Self, GQLError> {
        Ok(self.graph.subgraph(nodes).await?.into())
    }

    /// View of the triples valid at the end of this view: on the whole graph, the current
    /// state.
    async fn valid(&self) -> Self {
        self.graph.valid().await.into()
    }

    /// View restricted to nodes with the given node types.
    async fn subgraph_node_types(
        &self,
        #[graphql(desc = "Node types to include.")] node_types: Vec<String>,
    ) -> Result<Self, GQLError> {
        Ok(self.graph.subgraph_node_types(node_types).await?.into())
    }

    /// View with a set of nodes removed, along with their edges.
    async fn exclude_nodes(
        &self,
        #[graphql(desc = "Node ids to exclude.")] nodes: Vec<GqlNodeId>,
    ) -> Result<Self, GQLError> {
        Ok(self.graph.exclude_nodes(nodes).await?.into())
    }

    /// Windows of a fixed size that move forward by a step, as `Graph.rolling`; each window is
    /// an `RdfGraph`.
    async fn rolling(
        &self,
        #[graphql(desc = "Width of each window, as in `Graph.rolling`.")] window: WindowDuration,
        #[graphql(desc = "Gap between the starts of consecutive windows; defaults to `window`.")]
        step: Option<WindowDuration>,
        #[graphql(desc = "Unit to align the window boundaries to, as in `Graph.rolling`.")]
        alignment_unit: Option<GqlAlignmentUnit>,
    ) -> Result<GqlRdfGraphWindowSet, GQLError> {
        let windows = self.graph.rolling(window, step, alignment_unit).await?;
        Ok(GqlRdfGraphWindowSet { windows })
    }

    /// Windows that grow by a step, as `Graph.expanding`; each window is an `RdfGraph`.
    async fn expanding(
        &self,
        #[graphql(desc = "How much the window grows by on each step.")] step: WindowDuration,
        #[graphql(desc = "Unit to align the window boundaries to, as in `Graph.expanding`.")]
        alignment_unit: Option<GqlAlignmentUnit>,
    ) -> Result<GqlRdfGraphWindowSet, GQLError> {
        let windows = self.graph.expanding(step, alignment_unit).await?;
        Ok(GqlRdfGraphWindowSet { windows })
    }

    /// View of the triples that held at some point between start and end.
    async fn window(
        &self,
        #[graphql(desc = "Inclusive lower bound.")] start: GqlTimeInput,
        #[graphql(desc = "Exclusive upper bound.")] end: GqlTimeInput,
    ) -> Self {
        self.graph.window(start, end).await.into()
    }

    /// View of the state at a time.
    async fn at(
        &self,
        #[graphql(desc = "Instant to pin the view to.")] time: GqlTimeInput,
    ) -> Self {
        self.graph.at(time).await.into()
    }

    /// View of the state at the latest time.
    async fn latest(&self) -> Result<Self, GQLError> {
        Ok(self.graph.latest().await?.into())
    }

    /// View of the triples valid at a time.
    async fn snapshot_at(
        &self,
        #[graphql(desc = "Instant at which triples must be valid.")] time: GqlTimeInput,
    ) -> Self {
        self.graph.snapshot_at(time).await.into()
    }

    /// View of the triples valid at the latest time.
    async fn snapshot_latest(&self) -> Self {
        self.graph.snapshot_latest().await.into()
    }

    /// View of the triples that held at some time before `time` (exclusive), including those
    /// retracted before it; `at` gives the state at a time.
    async fn before(&self, #[graphql(desc = "Exclusive upper bound.")] time: GqlTimeInput) -> Self {
        self.graph.before(time).await.into()
    }

    /// View of the triples that held at some time after `time` (exclusive).
    async fn after(&self, #[graphql(desc = "Exclusive lower bound.")] time: GqlTimeInput) -> Self {
        self.graph.after(time).await.into()
    }

    /// Sets the start of the window to the larger of the given time and the current start.
    async fn shrink_start(
        &self,
        #[graphql(desc = "Proposed new start; has no effect if it would widen the window.")]
        start: GqlTimeInput,
    ) -> Self {
        self.graph.shrink_start(start).await.into()
    }

    /// Sets the end of the window to the smaller of the given time and the current end.
    async fn shrink_end(
        &self,
        #[graphql(desc = "Proposed new end; has no effect if it would widen the window.")]
        end: GqlTimeInput,
    ) -> Self {
        self.graph.shrink_end(end).await.into()
    }

    /// View narrowed by a node or edge filter expression, as `Graph.filter`.
    async fn filter(
        &self,
        #[graphql(desc = "Filter expression; if omitted, applies the identity filter.")]
        expr: Option<GqlFilter>,
    ) -> Result<Self, GQLError> {
        Ok(self.graph.filter(expr).await?.into())
    }

    /// The same view as a property graph.
    async fn graph(&self) -> GqlGraph {
        self.graph.clone()
    }

    /// Runs a SPARQL 1.1 query on the triples of this view and returns the serialized results.
    /// The server's `max_sparql_*` settings bound it; null if the query fails unexpectedly.
    async fn sparql(
        &self,
        ctx: &Context<'_>,
        #[graphql(desc = "The SPARQL 1.1 query.")] query: String,
        #[graphql(
            desc = "The format of the results: JSON (the default), XML, CSV or TSV for SELECT and ASK; an RDF format for CONSTRUCT and DESCRIBE (N_TRIPLES by default), where JSON is JSON-LD and XML is RDF/XML. A format that does not fit the query is an error."
        )]
        format: Option<GqlSparqlFormat>,
    ) -> Result<Option<String>, GQLError> {
        let view = self.view()?;
        let format = format.map_or(Ok(SparqlFormat::default()), GqlSparqlFormat::sparql_format)?;
        run_limited(
            ctx.data_opt::<ConcurrencyConfig>(),
            ctx.data_opt::<RdfJobs>(),
            move |config| view.sparql_to_string(&query, format, &sparql_options(config)),
        )
        .await
    }
}

/// `validateShacl` on `RdfGraph`, left out of the schema by `disable_shacl`.
#[derive(ExpandObject)]
pub struct ShaclQuery<'a>(&'a GqlRdfGraph);

#[ExpandObjectFields]
impl<'a> ShaclQuery<'a> {
    /// Validates the triples of this view against SHACL shapes and returns the report.
    /// The server's `max_shacl_*` settings bound it and recursive shapes are rejected; null if
    /// the validation fails unexpectedly.
    async fn validate_shacl(
        &self,
        ctx: &Context<'_>,
        #[graphql(desc = "The shapes graph, as an RDF document.")] shapes: String,
        #[graphql(
            desc = "The RDF format of the shapes: TURTLE (the default) or N_TRIPLES; other formats are errors."
        )]
        format: Option<GqlSparqlFormat>,
        #[graphql(
            desc = "The RDF format of the report, TURTLE by default; JSON is JSON-LD, XML is RDF/XML, and CSV and TSV are errors."
        )]
        report_format: Option<GqlSparqlFormat>,
    ) -> Result<Option<String>, GQLError> {
        let view = self.0.view()?;
        let format = match format {
            None | Some(GqlSparqlFormat::Turtle) => RdfFormat::Turtle,
            Some(GqlSparqlFormat::NTriples) => RdfFormat::NTriples,
            Some(_) => return Err(SparqlError::ShapesFormat.into()),
        };
        let report_format =
            report_format.map_or(Ok(RdfFormat::Turtle), GqlSparqlFormat::rdf_format)?;
        run_limited(
            ctx.data_opt::<ConcurrencyConfig>(),
            ctx.data_opt::<RdfJobs>(),
            move |config| {
                let options = shacl_options(config);
                let shapes = ShaclShapes::parse(shapes.as_bytes(), format, None, &options)?;
                view.validate_shacl(&shapes, &options)?
                    .to_rdf_string(report_format)
            },
        )
        .await
    }
}

#[derive(Mutation)]
pub struct RdfMut(MutRoot);

#[MutationFields]
impl RdfMut {
    /// Begins staging RDF writes to the graph at `graphPath`; the returned `StagedRdfGraph`
    /// collects loads and applies them together on `finish`. Fails with an error unless the
    /// graph is stored on disk.
    async fn stage_rdf(
        ctx: &Context<'_>,
        #[graphql(desc = "Graph path relative to the root namespace.")] graph_path: String,
        #[graphql(
            desc = "When true, promotes the staged version as the active graph after the stage is complete. When false, the staged version is saved to disk as an inactive version. While a stage is in progress, other writes to the graph fail and should be retried once it finishes."
        )]
        set_active: bool,
    ) -> Result<GqlStagedRdfGraph, GQLError> {
        Ok(GqlStagedRdfGraph(
            GqlStagedGraph::new(ctx, graph_path, set_active).await?,
        ))
    }
}

/// A graph being staged as RDF: the triples of each document are written to a staged copy,
/// applied together on `finish`.
#[derive(ResolvedObject)]
#[graphql(name = "StagedRdfGraph")]
pub struct GqlStagedRdfGraph(GqlStagedGraph);

#[ResolvedObjectFields]
impl GqlStagedRdfGraph {
    /// Version number of the staged graph.
    async fn version(&self) -> Result<u32, GQLError> {
        self.0.version().await
    }

    /// Asserts every triple of an RDF document at `time` in the staged graph, with persistent
    /// semantics. Returns the number of triples read; after a failed load, every later load
    /// in this stage fails too.
    async fn load_rdf(
        &self,
        ctx: &Context<'_>,
        #[graphql(
            desc = "Path on the server to an RDF document; must be under `parquet.allowed_paths`."
        )]
        data_path: String,
        #[graphql(desc = "The time the triples are asserted at.")] time: GqlTimeInput,
        #[graphql(
            desc = "The RDF format of the document; by default the one its file extension names. Formats that are not RDF, such as CSV, are errors."
        )]
        format: Option<GqlSparqlFormat>,
        #[graphql(desc = "The IRI that relative IRIs of the document resolve against.")]
        base_iri: Option<String>,
    ) -> Result<usize, GQLError> {
        self.read(ctx, data_path, time, format, base_iri, false)
            .await
    }

    /// Retracts every triple of an RDF document at `time` in the staged graph. Blank-node
    /// labels are used as written, so they must be the stored ones. Returns the number of
    /// triples read; after a failed load, every later load in this stage fails too.
    async fn retract_rdf(
        &self,
        ctx: &Context<'_>,
        #[graphql(
            desc = "Path on the server to an RDF document; must be under `parquet.allowed_paths`."
        )]
        data_path: String,
        #[graphql(desc = "The time the triples are retracted at.")] time: GqlTimeInput,
        #[graphql(
            desc = "The RDF format of the document; by default the one its file extension names. Formats that are not RDF, such as CSV, are errors."
        )]
        format: Option<GqlSparqlFormat>,
        #[graphql(desc = "The IRI that relative IRIs of the document resolve against.")]
        base_iri: Option<String>,
    ) -> Result<usize, GQLError> {
        self.read(ctx, data_path, time, format, base_iri, true)
            .await
    }

    /// Promote the staged snapshot and reload the graph in the server cache.
    /// Returns true on success. If any load in this stage failed, the stage is
    /// discarded instead and this fails with an error.
    async fn finish(&self, ctx: &Context<'_>) -> Result<bool, GQLError> {
        self.0.finish(ctx).await
    }
}

impl GqlStagedRdfGraph {
    async fn read(
        &self,
        ctx: &Context<'_>,
        data_path: String,
        time: GqlTimeInput,
        format: Option<GqlSparqlFormat>,
        base_iri: Option<String>,
        retract: bool,
    ) -> Result<usize, GQLError> {
        let data = ctx.data_unchecked::<Data>().clone();
        self.0
            .load(move |graph| {
                let format = format.map(GqlSparqlFormat::rdf_format).transpose()?;
                let path = PathBuf::from(data_path);
                data.is_parquet_path_allowed(&path)
                    .map_err(GqlStageError::from)?;
                let graph = RdfGraph::from(graph);
                let base_iri = base_iri.as_deref();
                let count = if retract {
                    graph.retract_rdf_path(time.0, &path, format, base_iri)?
                } else {
                    graph.load_rdf_path(time.0, &path, format, base_iri)?
                };
                Ok(count)
            })
            .await
    }
}

/// The windows of `rolling` or `expanding` on an `RdfGraph`, each an `RdfGraph`.
#[derive(ResolvedObject, Clone)]
#[graphql(name = "RdfGraphWindowSet")]
pub struct GqlRdfGraphWindowSet {
    windows: GqlGraphWindowSet,
}

#[ResolvedObjectFields]
impl GqlRdfGraphWindowSet {
    /// Number of windows in this set.
    async fn count(&self) -> Result<usize, GQLError> {
        self.windows.count().await
    }

    /// One page of windows, as `GraphWindowSet.page`.
    async fn page(
        &self,
        ctx: &Context<'_>,
        #[graphql(desc = "Maximum number of items to return on this page.")] limit: usize,
        #[graphql(desc = "Extra items to skip on top of `pageIndex` paging (default 0).")]
        offset: Option<usize>,
        #[graphql(
            desc = "Zero-based page number; multiplies `limit` to determine where to start (default 0)."
        )]
        page_index: Option<usize>,
    ) -> Result<Vec<GqlRdfGraph>> {
        let graphs = self.windows.page(ctx, limit, offset, page_index).await?;
        Ok(graphs.into_iter().map(GqlRdfGraph::from).collect())
    }

    /// Every window, as `GraphWindowSet.list`. Rejected when the server sets `disable_lists`.
    async fn list(&self, ctx: &Context<'_>) -> Result<Vec<GqlRdfGraph>> {
        let graphs = self.windows.list(ctx).await?;
        Ok(graphs.into_iter().map(GqlRdfGraph::from).collect())
    }
}

#[cfg(test)]
mod tests {
    use crate::{
        auth::AuthenticatedGraphQL,
        config::{
            app_config::AppConfig,
            concurrency_config::{ConcurrencyConfig, DEFAULT_MAX_SHACL_SHAPES_LENGTH},
        },
        model::{graph::rdf_graph::RdfSchema, App},
        plugin::schema::RegisterPlugin,
        sparql::{config::CODE_TIMEOUT, jobs::RdfJobs, SparqlError},
        test_support::setup_with_graphs,
    };
    use async_graphql::{dynamic::Schema, ServerError, Value};
    use dynamic_graphql::{Request, Variables};
    use oxigraph::{
        io::{RdfFormat as OxRdfFormat, RdfParser},
        model::{Graph, Literal, NamedNodeRef},
        sparql::results::{QueryResultsFormat, QueryResultsParser, SliceQueryResultsParserOutput},
    };
    use poem::{http::Method, Endpoint, Request as HttpRequest};
    use raphtory::{db::api::view::MaterializedGraph, prelude::PersistentGraph};
    use raphtory_rdf::{shacl::ShaclLimit, NamedNode, RdfError, RdfFormat, RdfGraph, Term, Triple};
    use serde_json::{json, Value as Json};
    use std::time::Duration;
    use tempfile::TempDir;
    use tokio::time::timeout;

    const PEOPLE: &str = r#"
        @prefix ex: <http://ex/> .
        ex:alice ex:knows ex:bob ; ex:age 42 .
        ex:bob ex:knows ex:carol .
        ex:carol ex:name "Carol" .
    "#;
    const KNOWS: &str = "PREFIX ex: <http://ex/> SELECT ?s ?o { ?s ex:knows ?o } ORDER BY ?s ?o";
    const COUNT: &str = "SELECT (COUNT(*) AS ?n) { ?s ?p ?o }";
    const KNOWN_BY: &str =
        "PREFIX ex: <http://ex/> CONSTRUCT { ?o ex:knownBy ?s } WHERE { ?s ex:knows ?o }";
    /// Every subject of `knows` has an age: as of 3 bob fails it, now bob and dave do.
    const NEEDS_AGE: &str = "@prefix sh: <http://www.w3.org/ns/shacl#> . @prefix ex: <http://ex/> .
        ex:S a sh:NodeShape ; sh:targetSubjectsOf ex:knows ;
            sh:property [ sh:path ex:age ; sh:minCount 1 ] .";
    /// The triples of `KNOWN_BY` on the current state of [`people`], in N-Triples.
    const KNOWN_BY_NOW: &str = "\
        <http://ex/alice> <http://ex/knownBy> <http://ex/dave> .
        <http://ex/carol> <http://ex/knownBy> <http://ex/bob> .";
    /// The `knows` pairs of [`people`] now.
    const NOW: &[(&str, &str)] = &[("bob", "carol"), ("dave", "alice")];
    /// The `knows` pairs of [`people`] as of 3.
    const AS_OF_3: &[(&str, &str)] = &[("alice", "bob"), ("bob", "carol")];

    /// The IRI `http://ex/<name>`.
    fn ex(name: &str) -> NamedNode {
        NamedNode::new_unchecked(format!("http://ex/{name}"))
    }

    /// Asserted at 1: `alice knows bob`, `alice age 42`, `bob knows carol`, `carol name "Carol"`.
    /// `alice knows bob` is retracted at 5, and `dave knows alice` asserted at 7.
    fn people() -> PersistentGraph {
        let rg = RdfGraph::new();
        rg.load_rdf(1, PEOPLE.as_bytes(), RdfFormat::Turtle, None)
            .unwrap();
        let knows = |s, o| Triple::new(ex(s), ex("knows"), ex(o));
        rg.retract_triple(5, &knows("alice", "bob")).unwrap();
        rg.add_triple(7, &knows("dave", "alice")).unwrap();
        rg.graph().clone()
    }

    /// The values of the solutions of SPARQL Results JSON, `None` for an unbound variable.
    fn rows(results: &str) -> Vec<Vec<Option<Term>>> {
        let parser = QueryResultsParser::from_format(QueryResultsFormat::Json);
        let SliceQueryResultsParserOutput::Solutions(solutions) =
            parser.for_slice(results).unwrap()
        else {
            panic!("not the results of a SELECT query: {results}")
        };
        solutions
            .map(|solution| solution.unwrap().values().to_vec())
            .collect()
    }

    /// The rows of `knows` pairs.
    fn pairs(pairs: &[(&str, &str)]) -> Vec<Vec<Option<Term>>> {
        pairs
            .iter()
            .map(|(s, o)| vec![Some(ex(s).into()), Some(ex(o).into())])
            .collect()
    }

    /// The triples of an RDF document.
    fn graph(document: &str, format: OxRdfFormat) -> Graph {
        RdfParser::from_format(format)
            .for_slice(document.as_bytes())
            .map(|quad| Triple::from(quad.unwrap()))
            .collect()
    }

    fn graphs() -> Vec<(&'static str, MaterializedGraph)> {
        vec![
            ("pg", people().into()),
            ("eg", people().event_graph().into()),
        ]
    }

    async fn setup(work_dir: &TempDir) -> Schema {
        setup_with_config(work_dir, ConcurrencyConfig::default()).await
    }

    async fn setup_with_config(work_dir: &TempDir, config: ConcurrencyConfig) -> Schema {
        let data = setup_with_graphs(&graphs(), work_dir.path()).await.data;
        let plugins: [Box<dyn RegisterPlugin>; 1] = [Box::new(RdfSchema { shacl: true })];
        App::create_schema_with_plugins(plugins)
            .data(data)
            .data(RdfJobs::new(&config))
            .data(config)
            .finish()
            .unwrap()
    }

    async fn execute(
        schema: &Schema,
        document: &str,
        variables: Json,
    ) -> Result<Json, ServerError> {
        let request = Request::new(document).variables(Variables::from_json(variables));
        let response = schema.execute(request).await;
        match response.errors.first() {
            Some(error) => Err(error.clone()),
            None => Ok(response.data.into_json().unwrap()),
        }
    }

    async fn sparql(schema: &Schema, query: &str) -> Result<String, ServerError> {
        let document =
            r#"query Q($q: String!) { rdfGraph(path: "pg") { valid { sparql(query: $q) } } }"#;
        let data = execute(schema, document, json!({ "q": query })).await?;
        Ok(data["rdfGraph"]["valid"]["sparql"]
            .as_str()
            .unwrap()
            .to_owned())
    }

    async fn validate_shacl(
        schema: &Schema,
        shapes: &str,
        format: &str,
    ) -> Result<Json, ServerError> {
        let document = r#"query Q($shapes: String!, $format: SparqlFormat!) {
            rdfGraph(path: "pg") { valid { validateShacl(shapes: $shapes, format: $format) } }
        }"#;
        execute(
            schema,
            document,
            json!({ "shapes": shapes, "format": format }),
        )
        .await
    }

    fn rdf_error(error: &ServerError) -> Option<&RdfError> {
        match error.source::<SparqlError>() {
            Some(SparqlError::Query(error)) => Some(error),
            _ => None,
        }
    }

    #[tokio::test]
    async fn view_chains_end_in_sparql() {
        let work_dir = TempDir::new().unwrap();
        let schema = setup(&work_dir).await;
        let document = r#"query Q($knows: String!, $knownBy: String!) {
            rdfGraph(path: "pg") {
                all: sparql(query: $knows)
                valid { sparql(query: $knows) }
                at(time: 3) { sparql(query: $knows) }
                window(start: 3, end: 6) { valid { sparql(query: $knows) } }
                knownBy: valid { sparql(query: $knownBy, format: TURTLE) }
                rolling(window: { epoch: 10 }) { list { valid { sparql(query: $knows) } } }
            }
            events: rdfGraph(path: "eg") { valid { sparql(query: $knows) } }
        }"#;
        let variables = json!({ "knows": KNOWS, "knownBy": KNOWN_BY });
        let data = execute(&schema, document, variables).await.unwrap();
        let fields = &data["rdfGraph"];
        let rows_of = |value: &Json| rows(value.as_str().unwrap());

        let all = [("alice", "bob"), ("bob", "carol"), ("dave", "alice")];
        assert_eq!(rows_of(&fields["all"]), pairs(&all));
        assert_eq!(rows_of(&fields["valid"]["sparql"]), pairs(NOW));
        assert_eq!(rows_of(&fields["at"]["sparql"]), pairs(AS_OF_3));
        assert_eq!(
            rows_of(&fields["window"]["valid"]["sparql"]),
            pairs(&[("bob", "carol")])
        );
        assert_eq!(
            graph(
                fields["knownBy"]["sparql"].as_str().unwrap(),
                OxRdfFormat::Turtle
            ),
            graph(KNOWN_BY_NOW, OxRdfFormat::NTriples)
        );
        let windows = fields["rolling"]["list"].as_array().unwrap();
        assert_eq!(
            rows_of(&windows.last().unwrap()["valid"]["sparql"]),
            pairs(NOW)
        );
        // an event graph is served as persistent
        assert_eq!(rows_of(&data["events"]["valid"]["sparql"]), pairs(NOW));
    }

    #[tokio::test]
    async fn views_validate_against_shacl_shapes() {
        let work_dir = TempDir::new().unwrap();
        let schema = setup(&work_dir).await;
        let document = r#"query Q($shapes: String!) {
            rdfGraph(path: "pg") { at(time: 3) { validateShacl(shapes: $shapes, reportFormat: N_TRIPLES) } }
        }"#;
        let data = execute(&schema, document, json!({ "shapes": NEEDS_AGE }))
            .await
            .unwrap();
        let report = graph(
            data["rdfGraph"]["at"]["validateShacl"].as_str().unwrap(),
            OxRdfFormat::NTriples,
        );
        let focus_node = NamedNodeRef::new_unchecked("http://www.w3.org/ns/shacl#focusNode");
        // as of 3, bob knows carol but has no age
        assert_eq!(
            report
                .triples_for_predicate(focus_node)
                .map(|triple| triple.object.into_owned())
                .collect::<Vec<_>>(),
            [ex("bob").into()]
        );

        let recursive = "@prefix sh: <http://www.w3.org/ns/shacl#> . @prefix ex: <http://ex/> .
            ex:S a sh:NodeShape ; sh:targetNode ex:alice ;
                sh:property [ sh:path ex:knows ; sh:node ex:S ] .";
        let document = r#"query Q($shapes: String!) {
            rdfGraph(path: "pg") { validateShacl(shapes: $shapes) }
        }"#;
        let error = execute(&schema, document, json!({ "shapes": recursive }))
            .await
            .unwrap_err();
        assert!(matches!(
            rdf_error(&error),
            Some(RdfError::ShaclLimit(ShaclLimit::RecursiveShapes))
        ));
    }

    #[tokio::test]
    async fn shapes_must_be_short_turtle_or_n_triples() {
        let work_dir = TempDir::new().unwrap();
        let schema = setup(&work_dir).await;
        let shapes = "<http://ex/S> <http://www.w3.org/ns/shacl#targetNode> <http://ex/alice> .";
        for (format, accepted) in [
            ("TURTLE", true),
            ("N_TRIPLES", true),
            ("RDF_XML", false),
            ("JSON_LD", false),
            ("JSON", false),
        ] {
            let result = validate_shacl(&schema, shapes, format).await;
            assert_eq!(result.is_ok(), accepted, "{format}: {result:?}");
            if let Err(error) = result {
                assert!(
                    error.message.contains("TURTLE or N_TRIPLES"),
                    "{format}: {error:?}"
                );
            }
        }
        let long = format!("{shapes} #{}", " ".repeat(DEFAULT_MAX_SHACL_SHAPES_LENGTH));
        let error = validate_shacl(&schema, &long, "TURTLE").await.unwrap_err();
        assert!(matches!(
            rdf_error(&error),
            Some(RdfError::ShaclLimit(ShaclLimit::ShapesTooLong {
                max: DEFAULT_MAX_SHACL_SHAPES_LENGTH
            }))
        ));
    }

    #[tokio::test]
    async fn the_limits_of_the_server_apply() {
        let work_dir = TempDir::new().unwrap();
        let config = ConcurrencyConfig {
            max_sparql_query_length: Some(COUNT.len()),
            max_shacl_shapes_length: Some(NEEDS_AGE.len()),
            max_shacl_results: Some(1),
            ..Default::default()
        };
        let schema = setup_with_config(&work_dir, config).await;
        assert_eq!(
            rows(&sparql(&schema, COUNT).await.unwrap()),
            [[Some(Literal::from(4).into())]]
        );
        let error = sparql(&schema, &format!("{COUNT} ")).await.unwrap_err();
        assert!(matches!(
            rdf_error(&error),
            Some(RdfError::QueryTooLong { .. })
        ));
        let error = validate_shacl(&schema, &format!("{NEEDS_AGE} "), "TURTLE")
            .await
            .unwrap_err();
        assert!(
            error.message.ends_with("(`max_shacl_shapes_length`)"),
            "{error:?}"
        );
        let error = validate_shacl(&schema, NEEDS_AGE, "TURTLE")
            .await
            .unwrap_err();
        assert!(matches!(
            rdf_error(&error),
            Some(RdfError::ShaclLimit(ShaclLimit::TooManyResults { max: 1 }))
        ));
        assert!(
            error.message.ends_with("(`max_shacl_results`)"),
            "{error:?}"
        );

        let work_dir = TempDir::new().unwrap();
        let config = ConcurrencyConfig {
            max_shacl_validation_ms: Some(0),
            ..Default::default()
        };
        let schema = setup_with_config(&work_dir, config).await;
        let error = validate_shacl(&schema, NEEDS_AGE, "TURTLE")
            .await
            .unwrap_err();
        assert!(
            error.message.ends_with("(`max_shacl_validation_ms`)"),
            "{error:?}"
        );
        let code = error.extensions.as_ref().and_then(|e| e.get("code"));
        assert_eq!(code, Some(&Value::from(CODE_TIMEOUT)));
    }

    #[tokio::test]
    async fn rdf_fields_of_a_request_share_the_job_slots_without_deadlock() {
        let work_dir = TempDir::new().unwrap();
        let concurrency = ConcurrencyConfig {
            heavy_query_limit: Some(1),
            ..Default::default()
        };
        let schema = setup_with_config(&work_dir, concurrency.clone()).await;
        let config = AppConfig {
            concurrency,
            ..Default::default()
        };
        // through the heavy query gate of `call`, the two fields take the one job slot in turn
        let graphql = AuthenticatedGraphQL::new(schema, config, None);
        let document = r#"query Q($q: String!) {
            rdfGraph(path: "pg") { valid { a: sparql(query: $q) b: sparql(query: $q) } }
        }"#;
        let body = json!({ "query": document, "variables": { "q": COUNT } });
        let request = HttpRequest::builder()
            .method(Method::POST)
            .content_type("application/json")
            .body(body.to_string());
        let response = timeout(Duration::from_secs(60), graphql.call(request))
            .await
            .expect("deadlocked")
            .unwrap();
        let response: Json = response.into_body().into_json().await.unwrap();
        for alias in ["a", "b"] {
            let results = response["data"]["rdfGraph"]["valid"][alias]
                .as_str()
                .unwrap();
            assert_eq!(rows(results), [[Some(Literal::from(4).into())]]);
        }
    }
}

//! A stage built on the server: parquet files there loaded into a new version of a graph,
//! applied together.

use crate::client::{remote_client::RemoteClient, ClientError};
use itertools::Itertools;
use serde::Serialize;
use serde_json::{json, Value as JsonValue};

/// Parquet files on the server added to a stage as nodes, as `StagedGraph.loadNodes` takes them.
#[derive(Clone, Debug, Default, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct NodeLoad {
    /// A parquet file or directory on the server, under its `parquet.allowed_paths`.
    pub data_path: String,
    pub time: String,
    pub id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub node_type: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub node_type_col: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub properties: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub metadata: Option<Vec<String>>,
    /// A JSON object of `{"column_name": column_type}`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub schema: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub event_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub layer: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub layer_col: Option<String>,
}

/// Parquet files on the server added to a stage as edges, as `StagedGraph.loadEdges` takes them.
#[derive(Clone, Debug, Default, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct EdgeLoad {
    /// A parquet file or directory on the server, under its `parquet.allowed_paths`.
    pub data_path: String,
    pub time: String,
    pub src: String,
    pub dst: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub properties: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub metadata: Option<Vec<String>>,
    /// A JSON object of `{"column_name": column_type}`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub schema: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub event_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub layer: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub layer_col: Option<String>,
}

#[derive(Clone, Debug)]
enum Load {
    Nodes(NodeLoad),
    Edges(EdgeLoad),
}

/// A new version of the graph at `path`, built on the server from the loads added to it and
/// sent as one request by [`Self::finish`].
#[derive(Clone, Debug)]
pub struct RemoteStage {
    client: RemoteClient,
    path: String,
    set_active: bool,
    loads: Vec<Load>,
}

impl RemoteStage {
    pub(crate) fn new(client: RemoteClient, path: String, set_active: bool) -> Self {
        Self {
            client,
            path,
            set_active,
            loads: Vec::new(),
        }
    }

    /// Adds nodes from parquet files on the server.
    pub fn load_nodes(&mut self, load: NodeLoad) -> &mut Self {
        self.loads.push(Load::Nodes(load));
        self
    }

    /// Adds edges from parquet files on the server.
    pub fn load_edges(&mut self, load: EdgeLoad) -> &mut Self {
        self.loads.push(Load::Edges(load));
        self
    }

    /// Builds the version from every load, in the order they were added, and makes it the
    /// active one when the stage was started with `set_active`. Returns its number once the
    /// version is committed. Nothing is applied when a load fails.
    pub async fn finish(&self) -> Result<u32, ClientError> {
        let loads = self.loads.iter().enumerate().map(|(i, load)| {
            let (field, args) = match load {
                Load::Nodes(load) => ("loadNodes", serde_json::to_value(load)),
                Load::Edges(load) => ("loadEdges", serde_json::to_value(load)),
            };
            let args = args?;
            // Strings and lists of strings are written the same in JSON and GraphQL.
            let args = args.as_object().into_iter().flatten();
            let args = args
                .map(|(name, value)| format!("{name}: {value}"))
                .join(", ");
            Ok::<_, ClientError>(format!("load{i}: {field}({args})"))
        });
        let loads: Vec<String> = loads.try_collect()?;
        let query = format!(
            "mutation Stage($path: String!, $setActive: Boolean!) {{ \
             stage(graphPath: $path, setActive: $setActive) {{ version {} finish }} }}",
            loads.join(" ")
        );
        let variables = json!({ "path": self.path, "setActive": self.set_active });
        let data = self.client.query(&query, variables).await?;
        let version = data.get("stage").and_then(|stage| stage.get("version"));
        match version.and_then(JsonValue::as_u64) {
            Some(version) => Ok(version as u32),
            None => Err(ClientError::InvalidResponse(format!(
                "Error while reading server response for query:\n\t{query}\nGot data:\n\t'{data:?}'"
            ))),
        }
    }
}

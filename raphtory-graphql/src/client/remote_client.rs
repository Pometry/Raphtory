use crate::{
    client::{
        error::{classify_graphql_errors, has_code, is_coded},
        ClientError, RemoteGraph, RemoteStage,
    },
    model::graph::GqlGraphType,
    permissions::CODE_WRITE_ELSEWHERE,
    url_encode::url_decode_graph,
};
use raphtory::{db::api::view::MaterializedGraph, prelude::Args};
use raphtory_api::core::storage::graph_folder::GraphFolder;
use reqwest::{multipart, multipart::Part, Client, StatusCode};
use serde_json::{json, Value as JsonValue};
use std::{
    collections::HashMap,
    io::Cursor,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::sync::{Mutex, OnceCell};
use url::Url;

/// The header naming the producer of a write.
const PRODUCER_HEADER: &str = "X-Producer-Id";
/// The header numbering a write among those of its producer.
const SEQUENCE_HEADER: &str = "X-Sequence";
/// How long a write that may not have reached the server is sent again.
const RESEND_FOR: Duration = Duration::from_secs(30);
/// The pause before a write is sent again; it doubles up to [`RESEND_PAUSE_MAX`].
const RESEND_PAUSE: Duration = Duration::from_millis(100);
const RESEND_PAUSE_MAX: Duration = Duration::from_secs(2);

/// The producer a client numbers its writes under, on a server that issues one: the server
/// then applies a write once however often it is sent, so a write whose answer was lost can be
/// sent again.
#[derive(Debug, Default)]
struct Producer {
    /// Asked of the server before the first write; `None` inside when it issues none.
    id: OnceCell<Option<String>>,
    /// The number of the last write. Held while a write is sent: the server keeps the highest
    /// number applied, so a producer's writes go one at a time, in order.
    last: Mutex<u64>,
}

/// What a failed request tells its sender.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Failure {
    /// It may not have run, or no server took it just then: sending it again may succeed.
    Again,
    /// GraphQL errors with no code, as a server gives for a field it does not have.
    Uncoded,
    /// Anything else the server refused.
    Refused,
}

/// A request that failed, and what that says about sending it again.
type Failed = (ClientError, Failure);

/// The `data` of an answer, and its `extensions`.
type Answer = (HashMap<String, JsonValue>, JsonValue);

/// Asks the server where a version it reported as pending stands.
const VERSION_STATUS: &str =
    "query VersionStatus($path: String!, $version: Int!) { versionStatus(path: $path, version: $version) { status error } }";

/// Client for interacting with a Raphtory GraphQL server.
#[derive(Clone, Debug)]
pub struct RemoteClient {
    pub(crate) url: Url,
    pub(crate) token: String,
    client: Client,
    producer: Arc<Producer>,
}

impl RemoteClient {
    /// Create a new client. Does not perform a connectivity check; use [`client::is_online`] first if needed.
    pub fn new(url: Url, token: Option<String>) -> Self {
        Self {
            url,
            token: token.unwrap_or_default(),
            client: Client::new(),
            producer: Arc::default(),
        }
    }

    /// Create a new client and verify the server is reachable (GET url, expect 200).
    /// Returns an error if the server is not reachable.
    pub async fn connect(url: Url, token: Option<String>) -> Result<Self, ClientError> {
        let token = token.unwrap_or_default();
        let client = Client::new();

        let response = client
            .get(url.clone())
            .bearer_auth(&token)
            .send()
            .await
            .map_err(|e| {
                ClientError::HttpError(format!(
                    "Could not connect to the given server - no response --{e}"
                ))
            })?;
        if response.status() != 200 {
            let text = response.text().await.unwrap_or_default();
            return Err(ClientError::HttpError(format!(
                "Could not connect to the given server - response {}",
                text
            )));
        }

        Ok(Self {
            url,
            token,
            client,
            producer: Arc::default(),
        })
    }

    /// Return a copy of this client that authenticates with `token` instead of
    /// the current one. Purely client-side — performs no server round-trip and
    /// reuses the same underlying HTTP connection pool.
    pub fn with_token(&self, token: impl Into<String>) -> Self {
        Self {
            url: self.url.clone(),
            token: token.into(),
            client: self.client.clone(),
            producer: self.producer.clone(),
        }
    }

    /// Returns true if the server could be reached and returns a healthy response.
    pub async fn is_healthy(&self) -> bool {
        // `join` fails for cannot-be-a-base URLs (`mailto:` and friends); such a
        // server is simply not reachable, so report unhealthy rather than panic.
        let Ok(health_url) = self.url.join("health") else {
            return false;
        };

        let response_res = self
            .client
            .get(health_url)
            .bearer_auth(&self.token)
            .send()
            .await;

        if let Ok(response) = response_res {
            if response.status().is_success() {
                if let Ok(v) = response.json::<JsonValue>().await {
                    if v.get("healthy") == Some(&JsonValue::Bool(true)) {
                        return true;
                    }
                }
            }
        }

        false
    }

    /// Execute a GraphQL query asynchronously.
    /// Returns the `data` object as a map; errors if the response contains GraphQL `errors`.
    pub async fn query(
        &self,
        query: &str,
        variables: JsonValue,
    ) -> Result<HashMap<String, JsonValue>, ClientError> {
        let sent = self.send(query, &variables, None).await;
        let (data, extensions) = sent.map_err(|(error, _)| error)?;
        self.settle(&extensions).await?;
        Ok(data)
    }

    /// Execute a GraphQL query that writes to a graph. On a server that issues producers the
    /// write is numbered and, when it may not have arrived (the connection was lost, or no
    /// server took writes just then), sent again for up to 30 seconds: the server applies it
    /// once and answers a repeat with [`ClientError::Duplicate`]. Writes of one client, and of
    /// its copies, are then sent one at a time. On any other server this is [`Self::query`].
    pub async fn write(
        &self,
        query: &str,
        variables: JsonValue,
    ) -> Result<HashMap<String, JsonValue>, ClientError> {
        let Some(producer) = self.producer().await? else {
            return self.query(query, variables).await;
        };
        let mut last = self.producer.last.lock().await;
        *last += 1;
        let (started, mut pause) = (Instant::now(), RESEND_PAUSE);
        loop {
            let sequenced = Some((producer, *last));
            match self.send(query, &variables, sequenced).await {
                Err((_, Failure::Again)) if started.elapsed() < RESEND_FOR => {}
                Err((error, _)) => return Err(error),
                Ok((data, extensions)) => {
                    drop(last);
                    self.settle(&extensions).await?;
                    return Ok(data);
                }
            }
            tokio::time::sleep(pause).await;
            pause = (pause * 2).min(RESEND_PAUSE_MAX);
        }
    }

    /// The id this client's writes are numbered under, asked of the server once. `None` when
    /// the server issues none; a server that could not be asked, or refused this caller, is
    /// asked again.
    async fn producer(&self) -> Result<Option<&str>, ClientError> {
        let ask = || async {
            let none = json!({});
            match self.send("mutation { newProducer }", &none, None).await {
                Ok((data, _)) => {
                    let id = data.get("newProducer").and_then(|id| id.as_str());
                    Ok(id.map(str::to_owned))
                }
                // It has no such call.
                Err((_, Failure::Uncoded)) => Ok(None),
                // Not reached, not just then, or not for this caller: nothing to remember.
                Err(failed) => Err(failed),
            }
        };
        let id = self.producer.id.get_or_try_init(ask).await;
        id.map(Option::as_deref).map_err(|(error, _)| error)
    }

    /// Sends one GraphQL request, as write `sequenced.1` of the producer `sequenced.0` when given.
    async fn send(
        &self,
        query: &str,
        variables: &JsonValue,
        sequenced: Option<(&str, u64)>,
    ) -> Result<Answer, Failed> {
        let request_body = json!({
            "query": query,
            "variables": variables
        });

        let mut request = self
            .client
            .post(self.url.clone())
            .bearer_auth(&self.token)
            .json(&request_body);
        if let Some((producer, sequence)) = sequenced {
            request = request
                .header(PRODUCER_HEADER, producer)
                .header(SEQUENCE_HEADER, sequence);
        }
        // Lost on the way there or back: the request may or may not have run.
        let lost = |error: reqwest::Error| (ClientError::from(error), Failure::Again);
        let response = request.send().await.map_err(lost)?;

        let status = response.status();
        if !status.is_success() {
            let text = response.text().await.unwrap_or_default();
            let unavailable = [
                StatusCode::BAD_GATEWAY,
                StatusCode::SERVICE_UNAVAILABLE,
                StatusCode::GATEWAY_TIMEOUT,
            ];
            let error = ClientError::HttpError(format!(
                "HTTP error: status {}, body: {text}",
                status.as_u16()
            ));
            let failure = match unavailable.contains(&status) {
                true => Failure::Again,
                false => Failure::Refused,
            };
            return Err((error, failure));
        }

        let mut graphql_result: HashMap<String, JsonValue> = response.json().await.map_err(lost)?;

        if let Some(errors) = graphql_result.remove("errors") {
            let failure = match has_code(&errors, CODE_WRITE_ELSEWHERE) {
                true => Failure::Again,
                false if is_coded(&errors) => Failure::Refused,
                false => Failure::Uncoded,
            };
            return Err((classify_graphql_errors(&errors, query), failure));
        }

        let extensions = graphql_result.remove("extensions").unwrap_or_default();
        match graphql_result.remove("data") {
            Some(JsonValue::Object(data)) => Ok((data.into_iter().collect(), extensions)),
            _ => Err((
                ClientError::InvalidResponse(format!(
                    "Error while reading server response for query:\n\t{query}"
                )),
                Failure::Refused,
            )),
        }
    }

    /// Returns once every version an answer's `extensions.pending` names (by path) is committed,
    /// asking the server where each stands. A version the server will not commit is
    /// [`ClientError::VersionLost`]. An answer without pending versions returns at once.
    async fn settle(&self, extensions: &JsonValue) -> Result<(), ClientError> {
        let Some(pending) = extensions.get("pending").and_then(JsonValue::as_object) else {
            return Ok(());
        };
        for (path, version) in pending {
            let variables = json!({ "path": path, "version": version });
            let mut pause = RESEND_PAUSE;
            loop {
                match self.send(VERSION_STATUS, &variables, None).await {
                    Ok((mut data, _)) => {
                        let status = data.remove("versionStatus").unwrap_or_default();
                        match status["status"].as_str() {
                            Some("COMMITTED") => break,
                            Some("LOST") => {
                                return Err(ClientError::VersionLost {
                                    path: path.clone(),
                                    version: version.as_u64().unwrap_or_default(),
                                    message: status["error"].as_str().unwrap_or_default().into(),
                                })
                            }
                            Some("PENDING") => {}
                            _ => {
                                return Err(ClientError::InvalidResponse(format!(
                                    "Unexpected version status: {status}"
                                )))
                            }
                        }
                    }
                    Err((_, Failure::Again)) => {}
                    Err((error, _)) => return Err(error),
                }
                tokio::time::sleep(pause).await;
                pause = (pause * 2).min(RESEND_PAUSE_MAX);
            }
        }
        Ok(())
    }

    /// Send a graph (base64-encoded string) to the server. Returns once the version is committed.
    pub async fn send_graph(
        &self,
        path: &str,
        encoded_graph: &str,
        overwrite: bool,
    ) -> Result<(), ClientError> {
        let query = r#"
            mutation SendGraph($path: String!, $graph: String!, $overwrite: Boolean!) {
                sendGraph(path: $path, graph: $graph, overwrite: $overwrite)
            }
        "#;
        let variables = json!({
            "path": json!(path),
            "graph": json!(encoded_graph),
            "overwrite": json!(overwrite),
        });

        let data = self.query(query, variables).await?;
        match data.get("sendGraph") {
            Some(JsonValue::String(_)) => Ok(()),
            _ => Err(ClientError::InvalidResponse(format!(
                "Error Sending Graph. Got response {:?}",
                data
            ))),
        }
    }

    /// Upload a graph from a local file path (zip) via multipart. Returns once the version is
    /// committed.
    pub async fn upload_graph(
        &self,
        path: &str,
        file_path: &str,
        overwrite: bool,
    ) -> Result<(), ClientError> {
        let folder = GraphFolder::from(file_path);
        let mut buffer = Vec::new();
        folder.zip_from_folder(Cursor::new(&mut buffer))?;

        // Build the operations object with `json!` so `path` is escaped — a path
        // containing a quote or backslash would otherwise break out of the
        // hand-written JSON string.
        let operations = json!({
            "query": "mutation UploadGraph($path: String!, $graph: Upload!, $overwrite: Boolean!) { uploadGraph(path: $path, graph: $graph, overwrite: $overwrite) }",
            "variables": { "path": path, "overwrite": overwrite, "graph": null },
        })
        .to_string();

        let form = multipart::Form::new()
            .text("operations", operations)
            .text("map", r#"{"0": ["variables.graph"]}"#)
            .part("0", Part::bytes(buffer).file_name(file_path.to_string()));

        let response = self
            .client
            .post(self.url.clone())
            .bearer_auth(&self.token)
            .multipart(form)
            .send()
            .await?;

        let status = response.status();
        let text = response.text().await?;

        if !status.is_success() {
            return Err(ClientError::HttpError(format!(
                "Error Uploading Graph. Status: {}. Response: {}",
                status.as_u16(),
                text
            )));
        }

        let mut data: HashMap<String, JsonValue> = serde_json::from_str(&text)?;
        match data.remove("data") {
            Some(JsonValue::Object(_)) => {
                let extensions = data.remove("extensions").unwrap_or_default();
                self.settle(&extensions).await
            }
            // Route errors through the shared classifier so `ACCESS_DENIED` /
            // `GRAPH_NOT_FOUND` map to `PermissionDenied` / `GraphNotFound` here
            // too — keeping the existence-non-disclosure shape consistent with
            // every other op instead of a bare `GraphQLErrors`.
            _ => match data.remove("errors") {
                Some(errors) => Err(classify_graphql_errors(&errors, "uploadGraph")),
                _ => Err(ClientError::InvalidResponse(format!(
                    "Error Uploading Graph. Unexpected response: {}",
                    text
                ))),
            },
        }
    }

    /// Copy graph on the server. Returns once the new version is committed.
    pub async fn copy_graph(&self, path: &str, new_path: &str) -> Result<(), ClientError> {
        let query = r#"
            mutation CopyGraph($path: String!, $newPath: String!) {
              copyGraph(path: $path, newPath: $newPath)
            }"#
        .to_owned();
        let variables = json!({
            "path": json!(path),
            "newPath": json!(new_path),
        });

        let data = self.query(&query, variables).await?;
        match data.get("copyGraph") {
            Some(JsonValue::Bool(true)) => Ok(()),
            _ => Err(ClientError::InvalidResponse(format!(
                "Error while reading server response for query:\n\t{query}\nGot data:\n\t'{data:?}'"
            ))),
        }
    }

    /// Move graph on the server. Returns once the new version is committed.
    pub async fn move_graph(&self, path: &str, new_path: &str) -> Result<(), ClientError> {
        let query = r#"
            mutation MoveGraph($path: String!, $newPath: String!) {
              moveGraph(path: $path, newPath: $newPath)
            }"#
        .to_owned();
        let variables = json!({
            "path": json!(path),
            "newPath": json!(new_path),
        });

        let data = self.query(&query, variables).await?;
        match data.get("moveGraph") {
            Some(JsonValue::Bool(true)) => Ok(()),
            _ => Err(ClientError::InvalidResponse(format!(
                "Error while reading server response for query:\n\t{query}\nGot data:\n\t'{data:?}'"
            ))),
        }
    }

    /// Delete graph on the server.
    pub async fn delete_graph(&self, path: &str) -> Result<(), ClientError> {
        let query = r#"
            mutation DeleteGraph($path: String!) {
              deleteGraph(path: $path)
            }"#
        .to_owned();
        let variables = json!({
            "path": json!(path),
        });

        let data = self.query(&query, variables).await?;
        match data.get("deleteGraph") {
            Some(JsonValue::Bool(true)) => Ok(()),
            _ => Err(ClientError::InvalidResponse(format!(
                "Error while reading server response for query:\n\t{query}\nGot data:\n\t'{data:?}'"
            ))),
        }
    }

    /// Receive graph from the server. Returns the base64-encoded graph string.
    pub async fn receive_graph(&self, path: &str) -> Result<String, ClientError> {
        let query = r#"
            query ReceiveGraph($path: String!) {
                receiveGraph(path: $path)
            }"#
        .to_owned();
        let variables = json!({
            "path": json!(path),
        });

        let data = self.query(&query, variables).await?;
        match data.get("receiveGraph") {
            Some(JsonValue::String(s)) => Ok(s.clone()),
            _ => Err(ClientError::InvalidResponse(format!(
                "Error while reading server response for query:\n\t{query}\nGot data:\n\t'{data:?}'"
            ))),
        }
    }

    /// Receive graph from the server and decode to MaterializedGraph.
    pub async fn receive_graph_decoded(
        &self,
        path: &str,
    ) -> Result<MaterializedGraph, ClientError> {
        let encoded = self.receive_graph(path).await?;
        url_decode_graph(encoded, Args::default()).map_err(ClientError::from)
    }

    /// Create a new empty graph on the server. Returns once its version is committed.
    pub async fn new_graph(&self, path: &str, graph_type: GqlGraphType) -> Result<(), ClientError> {
        // `graphType` is a GraphQL enum, so the value is spliced in as a bare
        // token. Taking the enum rather than a string means there is no
        // unvalidated value to splice.
        let query = r#"
            mutation NewGraph($path: String!) {
              newGraph(path: $path, graphType: EVENT)
            }"#
        .to_owned()
        .replace("EVENT", graph_type.as_gql());

        let variables = json!({
            "path": json!(path),
        });

        let data = self.query(&query, variables).await?;
        match data.get("newGraph") {
            Some(JsonValue::Bool(true)) => Ok(()),
            _ => Err(ClientError::InvalidResponse(format!(
                "Error while reading server response for query:\n\t{query}\nGot data:\n\t'{data:?}'"
            ))),
        }
    }

    pub fn remote_graph(&self, path: String) -> RemoteGraph {
        RemoteGraph::new(path, self.clone())
    }

    /// Starts a stage of the graph at `path`: loads added to it build a new version on the
    /// server, which [`RemoteStage::finish`] returns once it is committed. With `set_active`
    /// the version becomes the active one.
    pub fn stage(&self, path: impl Into<String>, set_active: bool) -> RemoteStage {
        RemoteStage::new(self.clone(), path.into(), set_active)
    }
}

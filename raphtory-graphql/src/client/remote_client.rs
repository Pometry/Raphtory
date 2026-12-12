use crate::{
    client::{
        error::{classify_graphql_errors, has_code, is_coded},
        ClientError, RemoteGraph, RemoteStage,
    },
    data::graph_name,
    model::graph::GqlGraphType,
    permissions::{CODE_VERSION_BEHIND, CODE_WRITE_ELSEWHERE},
    url_encode::url_decode_graph,
};
use async_graphql::{
    parser::{
        parse_query,
        types::{Field, OperationType, Selection, SelectionSet},
    },
    Pos, Value,
};
use parking_lot::Mutex;
use raphtory::{db::api::view::MaterializedGraph, prelude::Args};
use raphtory_api::core::storage::graph_folder::GraphFolder;
use reqwest::{multipart, multipart::Part, Client, StatusCode};
use serde_json::{json, Value as JsonValue};
use std::{
    cmp::Reverse,
    collections::{HashMap, HashSet},
    io::Cursor,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::sync::{Mutex as AsyncMutex, OnceCell};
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
/// How long a numbered write or a version-status poll waits for its answer before it counts
/// as lost, so one silent connection cannot hold the client's writes forever.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(60);
/// How long a connection may take to open; one that does not was never sent anything.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

fn http_client() -> Client {
    let client = Client::builder().connect_timeout(CONNECT_TIMEOUT).build();
    client.unwrap_or_default()
}

/// How long a client waits on a server before it gives up.
#[derive(Debug, Clone, Copy)]
struct Limits {
    /// See [`RESEND_FOR`].
    resend_for: Duration,
    /// See [`REQUEST_TIMEOUT`].
    request: Duration,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            resend_for: RESEND_FOR,
            request: REQUEST_TIMEOUT,
        }
    }
}

/// The producer a client numbers its writes under, on a server that issues one: the server
/// then applies a write once however often it is sent, so a write whose answer was lost can be
/// sent again.
#[derive(Debug, Default)]
struct Producer {
    /// Asked of the server before the first write; `None` inside when it issues none.
    id: OnceCell<Option<String>>,
    /// The number of the last write. Held while a write is sent: the server keeps the highest
    /// number applied, so a producer's writes go one at a time, in order.
    last: AsyncMutex<u64>,
}

/// What a failed request tells its sender.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Failure {
    /// It may not have run, or no server took it just then: sending it again may succeed.
    Again,
    /// The connection broke after it was sent: it may have run.
    Lost,
    /// GraphQL errors with no code, as a server gives for a field it does not have.
    Uncoded,
    /// A graph is older on the server than a `minVersion` it was asked for.
    Behind,
    /// Anything else the server refused.
    Refused,
}

/// A request that failed, and what that says about sending it again.
type Failed = (ClientError, Failure);

/// The `data` of an answer, and its `extensions`.
type Answer = (HashMap<String, JsonValue>, JsonValue);

/// Asks the server for the id this client's writes are numbered under.
const NEW_PRODUCER: &str = "mutation { newProducer }";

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
    versions: Arc<Mutex<Versions>>,
    /// Shorter in tests, so a test of giving up is quick.
    limits: Limits,
}

/// The versions of each graph a client was served, by path.
#[derive(Debug, Default)]
struct Versions {
    /// The highest version served.
    seen: HashMap<String, u64>,
    /// A version dropped after a rollback, which a server still on it may name: it and lower
    /// ones are not remembered until a higher one is (a roll forward to at most it is then not
    /// asked for: a weaker `minVersion`, never a wrong read).
    ceilings: HashMap<String, u64>,
}

impl RemoteClient {
    /// Create a new client. Does not perform a connectivity check; use [`client::is_online`] first if needed.
    pub fn new(url: Url, token: Option<String>) -> Self {
        Self {
            url,
            token: token.unwrap_or_default(),
            client: http_client(),
            producer: Arc::default(),
            versions: Arc::default(),
            limits: Limits::default(),
        }
    }

    /// Create a new client and verify the server is reachable (GET url, expect 200).
    /// Returns an error if the server is not reachable.
    pub async fn connect(url: Url, token: Option<String>) -> Result<Self, ClientError> {
        let token = token.unwrap_or_default();
        let client = http_client();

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
            versions: Arc::default(),
            limits: Limits::default(),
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
            versions: self.versions.clone(),
            limits: self.limits,
        }
    }

    /// Return a copy of this client that numbers its writes under producer `id`, the next one
    /// as `next_sequence` (counted from 1): a client started again can carry on where it left off.
    pub fn with_producer(&self, id: impl Into<String>, next_sequence: u64) -> Self {
        let producer = Producer {
            id: OnceCell::new_with(Some(Some(id.into()))),
            last: AsyncMutex::new(next_sequence.saturating_sub(1)),
        };
        Self {
            producer: Arc::new(producer),
            ..self.clone()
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
    /// Reads of a graph ask for at least the highest version of it this client was served
    /// (`minVersion`), and are sent again without that when the server holds an older one.
    /// An answer the server marks as possibly out of date has `extensions.stale` set to true.
    pub async fn query(
        &self,
        query: &str,
        variables: JsonValue,
    ) -> Result<HashMap<String, JsonValue>, ClientError> {
        let sent = self.send(query, &variables, None, true).await;
        let (mut data, extensions) = sent.map_err(|(error, _)| error)?;
        self.settle(&extensions).await?;
        if extensions.get("stale") == Some(&JsonValue::Bool(true)) {
            data.insert("extensions".into(), json!({ "stale": true }));
        }
        Ok(data)
    }

    /// Execute a GraphQL query that writes to a graph. On a server that issues producers the
    /// write is numbered and, when it may not have arrived (the connection was lost, or no
    /// server took writes just then), sent again for up to 30 seconds: the server applies it
    /// once and answers a repeat with [`ClientError::Duplicate`]. Writes of one client, and of
    /// its copies, are then sent one at a time. A write that is not all `updateGraph` is not sent
    /// again once it may have run: its lost answer is [`ClientError::AnswerLost`]. On any other
    /// server this is [`Self::query`].
    /// A client's first write asks the server for its producer, and that ask is sent again the
    /// same way: against any server that cannot be reached it fails only after those 30 seconds.
    pub async fn write(
        &self,
        query: &str,
        variables: JsonValue,
    ) -> Result<HashMap<String, JsonValue>, ClientError> {
        let Some(producer) = self.producer().await? else {
            let sent = self.send(query, &variables, None, false).await;
            let (data, extensions) = sent.map_err(|(error, _)| error)?;
            self.settle(&extensions).await?;
            return Ok(data);
        };
        let mut last = self.producer.last.lock().await;
        *last += 1;
        let sequenced = Some((producer, *last));
        let sent = self.send_again(query, &variables, sequenced, only_updates(query));
        let (data, extensions) = sent.await.map_err(|(error, _)| error)?;
        drop(last);
        self.settle(&extensions).await?;
        Ok(data)
    }

    /// Sends one request, and sends it again for up to 30 seconds while it may not have
    /// arrived. One that may have run is sent again only if `repeatable`; otherwise its lost
    /// answer is [`ClientError::AnswerLost`].
    async fn send_again(
        &self,
        query: &str,
        variables: &JsonValue,
        sequenced: Option<(&str, u64)>,
        repeatable: bool,
    ) -> Result<Answer, Failed> {
        let (started, mut pause) = (Instant::now(), RESEND_PAUSE);
        loop {
            let sent = self.send(query, variables, sequenced, false).await;
            let within = started.elapsed() < self.limits.resend_for;
            match sent {
                Err((_, Failure::Again)) if within => {}
                Err((_, Failure::Lost)) if within && repeatable => {}
                Err((error, Failure::Lost)) if !repeatable => {
                    let lost = ClientError::AnswerLost(error.to_string());
                    return Err((lost, Failure::Refused));
                }
                answer => return answer,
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
            // Sent again like a write: one issued and never used costs nothing.
            match self.send_again(NEW_PRODUCER, &none, None, true).await {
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
    /// With `annotate`, its graph reads ask for the versions this client was served, and it is
    /// sent once more without them if the server holds an older one.
    async fn send(
        &self,
        query: &str,
        variables: &JsonValue,
        sequenced: Option<(&str, u64)>,
        annotate: bool,
    ) -> Result<Answer, Failed> {
        let annotated = match annotate {
            true => with_min_versions(query, variables, &self.versions.lock().seen),
            false => Annotated::default(),
        };
        let pinned = &annotated.pinned;
        if let Some(annotated_query) = &annotated.query {
            match self
                .post(annotated_query, variables, sequenced, pinned)
                .await
            {
                Err((_, Failure::Behind)) => {
                    let dropped: Vec<_> = {
                        let seen = &mut self.versions.lock().seen;
                        let hinted = annotated.hinted.iter();
                        hinted
                            .filter_map(|path| Some((path.clone(), seen.remove(path)?)))
                            .collect()
                    };
                    let answer = self.post(query, variables, sequenced, pinned).await;
                    // After the answer, which names the version now served.
                    self.versions.lock().ceilings.extend(dropped);
                    return answer;
                }
                answer => return answer,
            }
        }
        self.post(query, variables, sequenced, pinned).await
    }

    /// Keeps the highest version of each graph an answer's `extensions.versions` names, all but
    /// those of `pinned` paths, where an older version may be active, and those at or below the
    /// path's ceiling.
    fn remember(&self, extensions: Option<&JsonValue>, pinned: &HashSet<String>) {
        let served = extensions.and_then(|extensions| extensions.get("versions"));
        let Some(served) = served.and_then(JsonValue::as_object) else {
            return;
        };
        let Versions { seen, ceilings } = &mut *self.versions.lock();
        for (path, version) in served {
            let path = graph_name(path);
            let Some(version) = version.as_u64().filter(|_| !pinned.contains(&path)) else {
                continue;
            };
            if ceilings
                .get(&path)
                .is_some_and(|&ceiling| version <= ceiling)
            {
                continue;
            }
            ceilings.remove(&path);
            let entry = seen.entry(path).or_default();
            *entry = (*entry).max(version);
        }
    }

    /// Posts one GraphQL request, as [`Self::send`] describes.
    async fn post(
        &self,
        query: &str,
        variables: &JsonValue,
        sequenced: Option<(&str, u64)>,
        pinned: &HashSet<String>,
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
        // All are safe to send again, so a request that hangs is given up on.
        if sequenced.is_some() || query == VERSION_STATUS || query == NEW_PRODUCER {
            request = request.timeout(self.limits.request);
        }
        // Lost on the way there or back: the request may or may not have run.
        let lost = |error: reqwest::Error| match error.is_connect() {
            true => (ClientError::from(error), Failure::Again),
            false => (ClientError::from(error), Failure::Lost),
        };
        let response = request.send().await.map_err(lost)?;

        let status = response.status();
        if !status.is_success() {
            let text = response.text().await.unwrap_or_default();
            let error = ClientError::HttpError(format!(
                "HTTP error: status {}, body: {text}",
                status.as_u16()
            ));
            // A gateway that gave up after passing the request on: it may have run.
            let failure = match status {
                StatusCode::SERVICE_UNAVAILABLE => Failure::Again,
                StatusCode::BAD_GATEWAY | StatusCode::GATEWAY_TIMEOUT => Failure::Lost,
                _ => Failure::Refused,
            };
            return Err((error, failure));
        }

        let mut graphql_result: HashMap<String, JsonValue> = response.json().await.map_err(lost)?;
        self.remember(graphql_result.get("extensions"), pinned);

        if let Some(errors) = graphql_result.remove("errors") {
            let failure = match has_code(&errors, CODE_WRITE_ELSEWHERE) {
                true => Failure::Again,
                false if has_code(&errors, CODE_VERSION_BEHIND) => Failure::Behind,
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
    /// asking the server where each stands. A version the server will not commit, or does not
    /// know, is
    /// [`ClientError::VersionLost`]. An answer without pending versions returns at once. Gives
    /// up with [`ClientError::VersionPending`] once the server has not answered for 30 seconds;
    /// a pending version is polled for as long as it takes.
    async fn settle(&self, extensions: &JsonValue) -> Result<(), ClientError> {
        let Some(pending) = extensions.get("pending").and_then(JsonValue::as_object) else {
            return Ok(());
        };
        let mut answered = Instant::now();
        for (path, version) in pending {
            let variables = json!({ "path": path, "version": version });
            let mut pause = RESEND_PAUSE;
            loop {
                match self.send(VERSION_STATUS, &variables, None, false).await {
                    Ok((mut data, _)) => {
                        answered = Instant::now();
                        let status = data.remove("versionStatus").unwrap_or_default();
                        match status["status"].as_str() {
                            Some("COMMITTED") => break,
                            Some("LOST" | "NOT_FOUND") => {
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
                    Err((_, Failure::Again | Failure::Lost))
                        if answered.elapsed() < self.limits.resend_for => {}
                    Err((error, Failure::Again | Failure::Lost)) => {
                        return Err(ClientError::VersionPending {
                            path: path.clone(),
                            version: version.as_u64().unwrap_or_default(),
                            message: error.to_string(),
                        })
                    }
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
        self.remember(data.get("extensions"), &HashSet::new());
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

/// What [`with_min_versions`] makes of a query document.
#[derive(Debug, Default, PartialEq)]
struct Annotated {
    /// The document with `minVersion` added, if any was.
    query: Option<String>,
    /// The paths given a `minVersion`.
    hinted: Vec<String>,
    /// The paths read at a pinned `version`.
    pinned: HashSet<String>,
}

/// `query` with `minVersion: N` added to each query-root `graph` field of its query operations
/// that pins no version and reads a path `seen` holds at N. Nothing is added to a document
/// whose query operations select anything else at their root, which may write: an answer
/// `VERSION_BEHIND` would run it again.
fn with_min_versions(query: &str, variables: &JsonValue, seen: &HashMap<String, u64>) -> Annotated {
    let mut annotated = Annotated::default();
    let Ok(document) = parse_query(query) else {
        return annotated;
    };
    // The parser starts no line at a lone carriage return, so its positions cannot be mapped.
    let lone_cr = query
        .split('\r')
        .skip(1)
        .any(|rest| !rest.starts_with('\n'));
    let mut only_graphs = !lone_cr;
    let mut inserts = Vec::new();
    for (_, operation) in document.operations.iter() {
        let operation = &operation.node;
        if operation.ty != OperationType::Query {
            continue;
        }
        let variable = |name: &str| match variables.get(name) {
            Some(value) => Value::from_json(value.clone()).ok(),
            None => {
                let mut definitions = operation.variable_definitions.iter();
                let definition =
                    definitions.find(|definition| definition.node.name.node == name)?;
                Some(definition.node.default_value.as_ref()?.node.clone())
            }
        };
        let mut fields = Vec::new();
        only_graphs &= root_fields(&operation.selection_set.node, &mut fields);
        for field in fields {
            if field.name.node != "graph" {
                only_graphs = false;
                continue;
            }
            let path = field.get_argument("path").map(|path| path.node.clone());
            let path = path.map(|path| path.into_const_with(|name| variable(&name).ok_or(())));
            let Some(Ok(Value::String(path))) = path else {
                continue;
            };
            let path = graph_name(&path);
            if field.get_argument("version").is_some() {
                annotated.pinned.insert(path);
                continue;
            }
            let (None, Some(version), Some((first, _))) = (
                field.get_argument("minVersion"),
                seen.get(&path),
                field.arguments.first(),
            ) else {
                continue;
            };
            let Some(offset) = offset(query, first.pos) else {
                only_graphs = false;
                continue;
            };
            inserts.push((offset, format!("minVersion: {version}, ")));
            annotated.hinted.push(path);
        }
    }
    if !only_graphs || inserts.is_empty() {
        annotated.hinted.clear();
        return annotated;
    }
    inserts.sort_by_key(|insert| Reverse(insert.0));
    let mut annotating = query.to_owned();
    for (offset, text) in inserts {
        annotating.insert_str(offset, &text);
    }
    annotated.query = Some(annotating);
    annotated
}

/// True if every root field of `query` is `updateGraph`, which is safe to send again.
fn only_updates(query: &str) -> bool {
    let Ok(document) = parse_query(query) else {
        return false;
    };
    document.operations.iter().all(|(_, operation)| {
        let mut fields = Vec::new();
        root_fields(&operation.node.selection_set.node, &mut fields)
            && fields.iter().all(|field| field.name.node == "updateGraph")
    })
}

/// The fields of a selection set and of the inline fragments in it; false if it spreads a
/// named fragment, whose fields are not looked up.
fn root_fields<'a>(set: &'a SelectionSet, fields: &mut Vec<&'a Field>) -> bool {
    let mut complete = true;
    for item in &set.items {
        match &item.node {
            Selection::Field(field) => fields.push(&field.node),
            Selection::InlineFragment(fragment) => {
                complete &= root_fields(&fragment.node.selection_set.node, fields)
            }
            Selection::FragmentSpread(_) => complete = false,
        }
    }
    complete
}

/// The byte offset of a parser position, counting lines and chars as the parser does.
fn offset(query: &str, pos: Pos) -> Option<usize> {
    let (mut line, mut column) = (1, 1);
    for (offset, char) in query.char_indices() {
        if (line, column) == (pos.line, pos.column) {
            return Some(offset);
        }
        match char {
            '\r' => column = 1,
            '\n' => (line, column) = (line + 1, 1),
            _ => column += 1,
        }
    }
    None
}

#[cfg(test)]
mod answer_tests;
#[cfg(test)]
mod elsewhere_tests;
#[cfg(test)]
mod lost_tests;

#[cfg(test)]
mod tests {
    use super::{with_min_versions, Annotated, ClientError, Limits, RemoteClient};
    use crate::{
        config::app_config::AppConfigBuilder, server::GraphServer, test_support::write_versions,
    };
    use raphtory::prelude::Args;
    use serde_json::{json, Value as JsonValue};
    use std::{
        collections::{HashMap, HashSet},
        net::TcpListener,
        time::Duration,
    };
    use tempfile::tempdir;
    use tokio::time::timeout;
    use url::Url;

    fn annotate(query: &str, variables: JsonValue) -> Annotated {
        let seen = HashMap::from([("g".to_owned(), 3), ("ns/h".to_owned(), 7)]);
        with_min_versions(query, &variables, &seen)
    }

    fn annotated(query: &str, variables: JsonValue) -> String {
        annotate(query, variables).query.unwrap()
    }

    #[test]
    fn literal_and_variable_paths_get_min_version() {
        assert_eq!(
            annotated(r#"{ graph(path: "g") { countNodes } }"#, json!({})),
            r#"{ graph(minVersion: 3, path: "g") { countNodes } }"#
        );
        assert_eq!(
            annotated(
                "query Q($p: String!) { graph(path: $p) { countNodes } }",
                json!({"p": "ns/h"})
            ),
            "query Q($p: String!) { graph(minVersion: 7, path: $p) { countNodes } }"
        );
        assert_eq!(
            annotated(
                r#"query Q($p: String = "g") { graph(path: $p) { countNodes } }"#,
                json!({})
            ),
            r#"query Q($p: String = "g") { graph(minVersion: 3, path: $p) { countNodes } }"#
        );
        assert_eq!(
            annotated(
                r#"{ a: graph(path: "g", graphType: EVENT) { countNodes } }"#,
                json!({})
            ),
            r#"{ a: graph(minVersion: 3, path: "g", graphType: EVENT) { countNodes } }"#
        );
        let Annotated { query, hinted, .. } = annotate(
            "{\n  a: graph(path: \"g/\") { countNodes }\n  ... on QueryRoot { b: graph(path: \"ns//h\") { countNodes } }\n}",
            json!({}),
        );
        assert_eq!(
            query.unwrap(),
            "{\n  a: graph(minVersion: 3, path: \"g/\") { countNodes }\n  ... on QueryRoot { b: graph(minVersion: 7, path: \"ns//h\") { countNodes } }\n}"
        );
        assert_eq!(hinted, ["g", "ns/h"]);
    }

    #[test]
    fn columns_count_chars_and_crlf_lines() {
        assert_eq!(
            annotated("{ # é\r\n  graph(path: \"g\") { name } }", json!({})),
            "{ # é\r\n  graph(minVersion: 3, path: \"g\") { name } }"
        );
        assert_eq!(
            annotated(
                r#"{ graph(path: "ünï") { name } b: graph(path: "g") { name } }"#,
                json!({})
            ),
            r#"{ graph(path: "ünï") { name } b: graph(minVersion: 3, path: "g") { name } }"#
        );
    }

    #[test]
    fn pinned_unseen_and_non_query_operations_are_left_alone() {
        for query in [
            r#"{ graph(path: "g", minVersion: 1) { countNodes } }"#,
            r#"{ graph(path: "other") { countNodes } }"#,
            r#"{ namespace(path: "g") { path } }"#,
            r#"mutation { graph(path: "g") { name } }"#,
            r#"query { ...F } fragment F on QueryRoot { graph(path: "g") { name } }"#,
            r#"{ graph(path: "g") { "#,
        ] {
            assert_eq!(annotate(query, json!({})), Annotated::default(), "{query}");
        }
        let seen = HashMap::new();
        let query = r#"{ graph(path: "g") { name } }"#;
        let annotated = with_min_versions(query, &json!({}), &seen);
        assert_eq!(annotated, Annotated::default());
    }

    #[test]
    fn a_pinned_read_is_not_remembered() {
        let annotated = annotate(
            r#"{ a: graph(path: "g/", version: 1) { name } b: graph(path: "ns/h") { name } }"#,
            json!({}),
        );
        assert_eq!(annotated.pinned, HashSet::from(["g".to_owned()]));
        assert_eq!(annotated.hinted, ["ns/h"]);
    }

    #[test]
    fn a_document_selecting_more_than_graphs_is_left_alone() {
        for query in [
            r#"{ graph(path: "g") { countNodes } updateGraph(path: "g") { addNode(time: 1, name: "a") { success } } }"#,
            r#"{ graph(path: "g") { name } namespaces { list { path } } }"#,
            r#"{ graph(path: "g") { name } ...F } fragment F on QueryRoot { updateGraph(path: "g") { name } }"#,
            r#"{ graph(path: "g") { name } ... on QueryRoot { updateGraph(path: "g") { name } } }"#,
        ] {
            let annotated = annotate(query, json!({}));
            assert_eq!(annotated.query, None, "{query}");
            assert!(annotated.hinted.is_empty(), "{query}");
        }
    }

    #[tokio::test]
    async fn reads_ask_for_the_version_seen_and_drop_it_after_a_rollback() {
        let tmp = tempdir().unwrap();
        write_versions(&tmp.path().join("g"), 3, 2);
        let server = GraphServer::new(tmp.path().to_path_buf(), None, Args::default()).unwrap();
        let running = server.start_with_port(0).await.unwrap();
        let url = Url::parse(&format!("http://localhost:{}", running.port())).unwrap();
        let (reader, writer) = (
            RemoteClient::new(url.clone(), None),
            RemoteClient::new(url, None),
        );
        let read = r#"{ graph(path: "g") { countNodes } }"#;
        let seen = |client: &RemoteClient| client.versions.lock().seen.get("g").copied();

        let data = reader.query(read, json!({})).await.unwrap();
        assert_eq!(data["graph"]["countNodes"], 12);
        assert_eq!(seen(&reader), Some(2));

        let activate = |version| {
            format!(r#"mutation {{ setActiveVersion(graphPath: "g", version: {version}) }}"#)
        };
        writer.query(&activate(3), json!({})).await.unwrap();
        let data = reader.query(read, json!({})).await.unwrap();
        assert_eq!(data["graph"]["countNodes"], 13);
        assert_eq!(seen(&reader), Some(3));

        writer.query(&activate(1), json!({})).await.unwrap();
        let data = reader.query(read, json!({})).await.unwrap();
        assert_eq!(data["graph"]["countNodes"], 11);
        assert_eq!(seen(&reader), Some(1));
        // A server still on the old version does not put it back; a newer one is kept.
        reader.remember(Some(&json!({"versions": {"g": 3}})), &HashSet::new());
        assert_eq!(seen(&reader), Some(1));
        reader.remember(Some(&json!({"versions": {"g": 4}})), &HashSet::new());
        assert_eq!(seen(&reader), Some(4));
        running.stop().await;
    }

    /// A client that gives up on a server after a few seconds rather than a minute.
    fn quick_to_give_up(url: Url) -> RemoteClient {
        let mut client = RemoteClient::new(url, None);
        client.limits = Limits {
            resend_for: Duration::from_secs(3),
            request: Duration::from_secs(2),
        };
        client
    }

    #[tokio::test]
    async fn settle_gives_up_on_a_server_that_stays_down() {
        let port = TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port();
        let url = Url::parse(&format!("http://127.0.0.1:{port}")).unwrap();
        let client = quick_to_give_up(url);
        let pending = json!({"pending": {"g": 1}});
        let settled = timeout(Duration::from_secs(20), client.settle(&pending)).await;
        assert!(
            matches!(&settled, Ok(Err(ClientError::VersionPending { path, version: 1, .. })) if path == "g"),
            "{settled:?}"
        );
    }

    #[tokio::test]
    async fn settle_gives_up_on_a_server_that_never_answers() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let silent = tokio::spawn(async move {
            let mut held = Vec::new();
            while let Ok((socket, _)) = listener.accept().await {
                held.push(socket);
            }
        });
        let url = Url::parse(&format!("http://127.0.0.1:{port}")).unwrap();
        let client = quick_to_give_up(url);
        let pending = json!({"pending": {"g": 1}});
        let settled = timeout(Duration::from_secs(20), client.settle(&pending)).await;
        assert!(
            matches!(settled, Ok(Err(ClientError::VersionPending { .. }))),
            "{settled:?}"
        );
        silent.abort();
    }

    #[tokio::test]
    async fn a_pinned_read_of_a_newer_inactive_version_is_not_remembered() {
        let tmp = tempdir().unwrap();
        write_versions(&tmp.path().join("g"), 3, 2);
        let config = AppConfigBuilder::new().with_cache_read_only(true).build();
        let server = GraphServer::new(tmp.path().to_path_buf(), Some(config), Args::default());
        let running = server.unwrap().start_with_port(0).await.unwrap();
        let url = Url::parse(&format!("http://localhost:{}", running.port())).unwrap();
        let client = RemoteClient::new(url, None);
        let seen = || client.versions.lock().seen.get("g").copied();

        let pinned = r#"{ graph(path: "g", version: 3) { countNodes } }"#;
        let data = client.query(pinned, json!({})).await.unwrap();
        assert_eq!(data["graph"]["countNodes"], 13);
        assert_eq!(seen(), None);
        let read = r#"{ graph(path: "g") { countNodes } }"#;
        client.query(read, json!({})).await.unwrap();
        client.query(pinned, json!({})).await.unwrap();
        assert_eq!(seen(), Some(2));
        running.stop().await;
    }
}

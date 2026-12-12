//! What the client keeps from answers that name no versions, or that a server marks as
//! possibly out of date.

use super::RemoteClient;
use parking_lot::Mutex;
use poem::{
    handler,
    listener::{Acceptor, Listener, TcpListener},
    web::{Data, Json},
    EndpointExt, Request, Route, Server,
};
use serde_json::{json, Value as JsonValue};
use std::sync::Arc;
use url::Url;

/// A request the fake server took: its body and whether it named a producer.
#[derive(Clone, Debug)]
struct Taken {
    body: JsonValue,
    producer: bool,
}

#[derive(Clone)]
struct Fake {
    taken: Arc<Mutex<Vec<Taken>>>,
    /// The `extensions` of every answer to a read or a write.
    extensions: Option<JsonValue>,
}

#[handler]
fn answer(request: &Request, body: Json<JsonValue>, fake: Data<&Fake>) -> Json<JsonValue> {
    let producer = request.headers().contains_key("X-Producer-Id");
    let query = body["query"].as_str().unwrap_or_default().to_owned();
    fake.taken.lock().push(Taken {
        body: body.0.clone(),
        producer,
    });
    // a server from before producers has no such field, and says so without a code
    if query.contains("newProducer") {
        let message = r#"Unknown field "newProducer" on type "MutationRoot"."#;
        return Json(json!({ "data": null, "errors": [{ "message": message }] }));
    }
    let data = match query.contains("updateGraph") {
        true => json!({ "updateGraph": { "addNode": { "success": true } } }),
        false => json!({ "graph": { "countNodes": 1 } }),
    };
    let mut answer = json!({ "data": data });
    if let Some(extensions) = &fake.extensions {
        answer["extensions"] = extensions.clone();
    }
    Json(answer)
}

/// A fake server answering every read and write with `extensions`, and the requests it took.
async fn fake_server(extensions: Option<JsonValue>) -> (Url, Arc<Mutex<Vec<Taken>>>) {
    let taken = Arc::new(Mutex::new(Vec::new()));
    let fake = Fake {
        taken: taken.clone(),
        extensions,
    };
    let acceptor = TcpListener::bind("127.0.0.1:0")
        .into_acceptor()
        .await
        .unwrap();
    let port = acceptor.local_addr()[0].as_socket_addr().unwrap().port();
    let app = Route::new().at("/", poem::post(answer)).data(fake);
    tokio::spawn(Server::new_with_acceptor(acceptor).run(app));
    let url = Url::parse(&format!("http://127.0.0.1:{port}")).unwrap();
    (url, taken)
}

const READ: &str = r#"{ graph(path: "g") { countNodes } }"#;
const WRITE: &str = r#"{ updateGraph(path: "g") { addNode(time: 1, name: "a") { success } } }"#;

/// A server that reports no versions and issues no producers: the client remembers no version,
/// so no read asks for one, and its writes name no producer.
#[tokio::test]
async fn a_server_that_reports_no_versions_gets_plain_requests() {
    let (url, taken) = fake_server(None).await;
    let client = RemoteClient::new(url, None);
    for _ in 0..2 {
        let data = client.query(READ, json!({})).await.unwrap();
        assert_eq!(data["graph"]["countNodes"], 1);
        client.write(WRITE, json!({})).await.unwrap();
    }
    assert!(client.versions.lock().seen.is_empty());
    let taken = taken.lock().clone();
    // two reads, the producer asked for once, two writes
    assert_eq!(taken.len(), 5, "{taken:?}");
    for request in &taken {
        let query = request.body["query"].as_str().unwrap();
        assert!(!query.contains("minVersion"), "{query}");
        assert!(!request.producer, "{query}");
    }
    let sent: Vec<_> = taken.iter().map(|r| r.body["query"].clone()).collect();
    assert_eq!(sent.iter().filter(|q| *q == READ).count(), 2, "{sent:?}");
    assert_eq!(sent.iter().filter(|q| *q == WRITE).count(), 2, "{sent:?}");

    // the control: a server that names a version gets it asked for by the next read
    let (url, taken) = fake_server(Some(json!({ "versions": { "g": 4 } }))).await;
    let client = RemoteClient::new(url, None);
    client.query(READ, json!({})).await.unwrap();
    client.query(READ, json!({})).await.unwrap();
    let last = taken.lock().last().unwrap().body["query"].clone();
    assert!(last.as_str().unwrap().contains("minVersion: 4"), "{last}");
}

/// A server that may be cut off from the others marks its answers as possibly out of date: the
/// caller is given the answer with the mark, as `extensions.stale`.
#[tokio::test]
async fn an_answer_marked_as_possibly_out_of_date_shows_the_mark_to_the_caller() {
    let (url, _) = fake_server(Some(json!({ "stale": true }))).await;
    let client = RemoteClient::new(url, None);
    let data = client.query(READ, json!({})).await.unwrap();
    assert_eq!(data["graph"]["countNodes"], 1);
    assert_eq!(data["extensions"]["stale"], true, "{data:?}");

    // the control: an unmarked answer has no extensions
    let (url, _) = fake_server(None).await;
    let data = RemoteClient::new(url, None).query(READ, json!({})).await.unwrap();
    assert!(!data.contains_key("extensions"), "{data:?}");
}

//! A write refused with some of its data filled in and an error saying no server took it just
//! then: a numbered write is sent again, an unnumbered one is not.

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

/// The producer and sequence headers of each write the fake server took.
type Taken = Arc<Mutex<Vec<(Option<String>, Option<String>)>>>;

#[derive(Clone)]
struct Fake {
    /// Whether it issues producers.
    issues: bool,
    /// How many writes it refuses before it takes one.
    refusals: usize,
    taken: Taken,
}

fn header(request: &Request, name: &str) -> Option<String> {
    let value = request.headers().get(name)?;
    value.to_str().ok().map(str::to_owned)
}

#[handler]
fn answer(request: &Request, body: Json<JsonValue>, fake: Data<&Fake>) -> Json<JsonValue> {
    let query = body["query"].as_str().unwrap_or_default();
    if query.contains("newProducer") {
        return Json(match fake.issues {
            true => json!({ "data": { "newProducer": "p1" } }),
            false => json!({ "data": null, "errors": [{ "message": "Unknown field" }] }),
        });
    }
    let mut taken = fake.taken.lock();
    let headers = (
        header(request, "X-Producer-Id"),
        header(request, "X-Sequence"),
    );
    taken.push(headers);
    if taken.len() <= fake.refusals {
        // some of the data filled in, and the error that sends a write elsewhere
        return Json(json!({
            "data": { "updateGraph": { "addNode": null } },
            "errors": [{
                "message": "no server takes writes just now",
                "extensions": { "code": "WRITE_ELSEWHERE" }
            }]
        }));
    }
    Json(json!({ "data": { "updateGraph": { "addNode": { "success": true } } } }))
}

async fn fake_server(issues: bool, refusals: usize) -> (Url, Taken) {
    let taken = Taken::default();
    let fake = Fake {
        issues,
        refusals,
        taken: taken.clone(),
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

const WRITE: &str = r#"{ updateGraph(path: "g") { addNode(time: 1, name: "a") { success } } }"#;

/// A numbered write refused twice with part of its data and the 'write elsewhere' error is sent
/// again under the same number until it is taken; its answer is the one that took it.
#[tokio::test]
async fn a_numbered_write_refused_with_partial_data_is_sent_again_under_its_number() {
    let (url, taken) = fake_server(true, 2).await;
    let client = RemoteClient::new(url, None);
    let data = client.write(WRITE, json!({})).await.unwrap();
    assert_eq!(data["updateGraph"]["addNode"]["success"], true, "{data:?}");
    let first = Some("1".to_owned());
    let producer = Some("p1".to_owned());
    assert_eq!(*taken.lock(), vec![(producer.clone(), first); 3]);

    // the next write takes the next number: the resends used none
    client.write(WRITE, json!({})).await.unwrap();
    let last = taken.lock().last().cloned().unwrap();
    assert_eq!(last, (producer, Some("2".to_owned())));
}

/// The same answer to an unnumbered write, on a server that issues no producers, is an error:
/// the write is sent once, never again, and the partial data is not given as a success.
#[tokio::test]
async fn an_unnumbered_write_refused_with_partial_data_is_not_sent_again() {
    let (url, taken) = fake_server(false, 1).await;
    let client = RemoteClient::new(url, None);
    let refused = client.write(WRITE, json!({})).await;
    let error = refused.expect_err("the partial data was given as a success");
    assert!(
        error.to_string().contains("no server takes writes just now"),
        "{error}"
    );
    assert_eq!(*taken.lock(), vec![(None, None)]);

    // the control: the same server takes it when it is sent again by the caller
    client.write(WRITE, json!({})).await.unwrap();
    assert_eq!(taken.lock().len(), 2);
}

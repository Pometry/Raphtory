//! A write whose answer is lost after it was sent, and a client that carries on a producer.

use super::RemoteClient;
use crate::client::ClientError;
use parking_lot::Mutex;
use serde_json::{json, Value as JsonValue};
use std::{sync::Arc, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
};
use url::Url;

/// The query, producer and sequence of each write the fake server took.
type Taken = Arc<Mutex<Vec<(String, Option<String>, Option<String>)>>>;

/// Reads one request: its headers, lower-cased, and its body.
async fn read(stream: &mut TcpStream) -> (String, JsonValue) {
    let mut bytes = Vec::new();
    let mut buffer = [0; 4096];
    loop {
        let read = stream.read(&mut buffer).await.unwrap();
        bytes.extend_from_slice(&buffer[..read]);
        let text = String::from_utf8_lossy(&bytes).to_string();
        let Some((head, body)) = text.split_once("\r\n\r\n") else {
            continue;
        };
        let head = head.to_lowercase();
        let length = head.lines().find_map(|line| line.strip_prefix("content-length: "));
        if body.len() >= length.unwrap().trim().parse().unwrap() {
            return (head, serde_json::from_str(body).unwrap());
        }
    }
}

fn header(head: &str, name: &str) -> Option<String> {
    let prefix = format!("{name}: ");
    head.lines()
        .find_map(|line| Some(line.strip_prefix(&prefix)?.trim().to_owned()))
}

/// How the fake server answers a write.
#[derive(Clone, Copy)]
enum Reply {
    Success,
    /// It closes the connection without an answer.
    Nothing,
    Status(u16),
}

/// A server that issues producer `p1` and takes every write, answering it as `reply` says.
async fn fake_server(reply: Reply) -> (Url, Taken) {
    let taken = Taken::default();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let kept = taken.clone();
    tokio::spawn(async move {
        loop {
            let (mut stream, _) = listener.accept().await.unwrap();
            let (head, body) = read(&mut stream).await;
            let query = body["query"].as_str().unwrap().to_owned();
            let data = match query.contains("newProducer") {
                true => json!({ "newProducer": "p1" }),
                false => {
                    let sequenced = (header(&head, "x-producer-id"), header(&head, "x-sequence"));
                    kept.lock().push((query, sequenced.0, sequenced.1));
                    match reply {
                        Reply::Nothing => continue,
                        Reply::Status(status) => {
                            let response = format!(
                                "HTTP/1.1 {status} Gateway\r\ncontent-length: 0\r\nconnection: close\r\n\r\n"
                            );
                            stream.write_all(response.as_bytes()).await.unwrap();
                            continue;
                        }
                        Reply::Success => {
                            json!({ "updateGraph": { "addNode": { "success": true } } })
                        }
                    }
                }
            };
            let body = json!({ "data": data }).to_string();
            let response = format!(
                "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                body.len()
            );
            stream.write_all(response.as_bytes()).await.unwrap();
        }
    });
    (Url::parse(&format!("http://127.0.0.1:{port}")).unwrap(), taken)
}

const UPDATE: &str = r#"{ updateGraph(path: "g") { addNode(time: 1, name: "a") { success } } }"#;
const NEW_GRAPH: &str = r#"mutation { newGraph(path: "g", graphType: EVENT) }"#;

/// A write that is not all `updateGraph` is sent once when its answer is lost, and the caller
/// is told it may have run; an update is sent again under the same number.
#[tokio::test]
async fn a_lost_answer_to_a_write_other_than_an_update_is_told_and_not_sent_again() {
    let (url, taken) = fake_server(Reply::Nothing).await;
    let mut client = RemoteClient::new(url, None);
    client.limits.resend_for = Duration::from_millis(300);
    let lost = client.write(NEW_GRAPH, json!({})).await;
    assert!(matches!(lost, Err(ClientError::AnswerLost(_))), "{lost:?}");
    assert_eq!(taken.lock().len(), 1);

    // the control: an update is sent again, under its own number each time
    client.write(UPDATE, json!({})).await.unwrap_err();
    let taken = taken.lock().clone();
    let updates: Vec<_> = taken.iter().filter(|t| t.0 == UPDATE).collect();
    assert!(updates.len() > 1, "{taken:?}");
    let numbered = (Some("p1".to_owned()), Some("2".to_owned()));
    assert!(updates.iter().all(|t| (t.1.clone(), t.2.clone()) == numbered));
}

/// A client given a producer and its next number sends its writes under them and asks the
/// server for no producer of its own.
#[tokio::test]
async fn a_client_given_a_producer_numbers_its_writes_from_where_it_was_told() {
    let (url, taken) = fake_server(Reply::Success).await;
    let client = RemoteClient::new(url, None).with_producer("p9", 7);
    client.write(UPDATE, json!({})).await.unwrap();
    client.write(UPDATE, json!({})).await.unwrap();
    let sequences: Vec<_> = taken.lock().iter().map(|t| (t.1.clone(), t.2.clone())).collect();
    let p9 = Some("p9".to_owned());
    assert_eq!(
        sequences,
        vec![(p9.clone(), Some("7".into())), (p9, Some("8".into()))]
    );
}

/// A gateway that gave up after passing a write on (502) may have run it: a write that is not an
/// update is told as lost and sent once. One that took nothing (503) is sent again.
#[tokio::test]
async fn a_write_other_than_an_update_answered_502_is_told_as_lost_and_503_is_sent_again() {
    for (status, lost) in [(502, true), (504, true), (503, false)] {
        let (url, taken) = fake_server(Reply::Status(status)).await;
        let mut client = RemoteClient::new(url, None);
        client.limits.resend_for = Duration::from_millis(300);
        let answer = client.write(NEW_GRAPH, json!({})).await;
        let told = matches!(answer, Err(ClientError::AnswerLost(_)));
        assert_eq!(told, lost, "{status}: {answer:?}");
        assert_eq!(taken.lock().len() == 1, lost, "{status}: {:?}", taken.lock());
    }
}

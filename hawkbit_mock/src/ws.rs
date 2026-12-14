// Copyright 2025, Liebherr Digital Development Center GmbH.
// SPDX-License-Identifier: MIT OR Apache-2.0

// Mock of the `ddi-ws.v1+json` stream, see doc/ddi-ws.md in the hawkbit-rs repository

use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::thread::JoinHandle;

use futures::{SinkExt, StreamExt};
use serde_json::{json, Value};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, oneshot};
use tokio_tungstenite::tungstenite::handshake::server::{ErrorResponse, Request, Response};
use tokio_tungstenite::tungstenite::http::{HeaderValue, StatusCode};
use tokio_tungstenite::tungstenite::protocol::CloseFrame;
use tokio_tungstenite::tungstenite::Message;

const SUBPROTOCOL: &str = "ddi-ws.v1+json";
// order in which the open items are pushed after a connect
const SNAPSHOT_ORDER: [&str; 4] = [
    "cancelAction",
    "confirmationBase",
    "deploymentBase",
    "configData",
];

enum Out {
    Message(String, Value),
    Close(u16),
}

#[derive(Default)]
struct Inner {
    state: Vec<(String, Value)>,
    live: Option<mpsc::UnboundedSender<Out>>,
    received: Vec<Value>,
    last_seq: u64,
    epoch: Option<String>,
    connections: usize,
    duplicates: usize,
}

fn lock(inner: &Mutex<Inner>) -> MutexGuard<'_, Inner> {
    inner.lock().unwrap_or_else(PoisonError::into_inner)
}

pub(crate) struct WsServer {
    url: String,
    inner: Arc<Mutex<Inner>>,
    shutdown: Option<oneshot::Sender<()>>,
    thread: Option<JoinHandle<()>>,
}

impl WsServer {
    /// Start listening, `path` is the only accepted request path.
    pub(crate) fn start(path: String, authorization: Option<String>) -> Self {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind failed");
        listener
            .set_nonblocking(true)
            .expect("set_nonblocking failed");
        let addr = listener.local_addr().expect("no local address");
        let url = format!("ws://{addr}{path}");

        let inner = Arc::new(Mutex::new(Inner::default()));
        let (shutdown, mut shutdown_rx) = oneshot::channel();

        let thread_inner = inner.clone();
        let thread = std::thread::spawn(move || {
            let Ok(runtime) = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
            else {
                return;
            };

            runtime.block_on(async move {
                let Ok(listener) = TcpListener::from_std(listener) else {
                    return;
                };

                loop {
                    tokio::select! {
                        _ = &mut shutdown_rx => break,
                        accepted = listener.accept() => {
                            if let Ok((stream, _)) = accepted {
                                tokio::spawn(handle_connection(
                                    stream,
                                    thread_inner.clone(),
                                    path.clone(),
                                    authorization.clone(),
                                ));
                            }
                        }
                    }
                }
            });
        });

        Self {
            url,
            inner,
            shutdown: Some(shutdown),
            thread: Some(thread),
        }
    }

    pub(crate) fn url(&self) -> &str {
        &self.url
    }

    /// Push a message now and again after each reconnect, replacing the open item of the same kind.
    pub(crate) fn push(&self, kind: &str, body: Value) {
        let mut inner = lock(&self.inner);

        // a confirmation replaces a deployment and the other way round
        let replaced: &[&str] = match kind {
            "confirmationBase" | "deploymentBase" => &["confirmationBase", "deploymentBase"],
            _ => std::slice::from_ref(&kind),
        };
        inner.state.retain(|(k, _)| !replaced.contains(&k.as_str()));
        inner.state.push((kind.to_string(), body.clone()));

        if let Some(live) = &inner.live {
            let _ = live.send(Out::Message(kind.to_string(), body));
        }
    }

    pub(crate) fn close(&self, code: u16) {
        if let Some(live) = &lock(&self.inner).live {
            let _ = live.send(Out::Close(code));
        }
    }

    pub(crate) fn received(&self) -> Vec<Value> {
        lock(&self.inner).received.clone()
    }

    pub(crate) fn connections(&self) -> usize {
        lock(&self.inner).connections
    }

    pub(crate) fn duplicates(&self) -> usize {
        lock(&self.inner).duplicates
    }
}

impl Drop for WsServer {
    fn drop(&mut self) {
        if let Some(shutdown) = self.shutdown.take() {
            let _ = shutdown.send(());
        }
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

async fn send_message<S>(sink: &mut S, message: Value) -> bool
where
    S: futures::Sink<Message> + Unpin,
{
    sink.send(Message::Text(message.to_string().into()))
        .await
        .is_ok()
}

#[allow(clippy::result_large_err)] // dictated by the tungstenite callback signature
async fn handle_connection(
    stream: TcpStream,
    inner: Arc<Mutex<Inner>>,
    path: String,
    authorization: Option<String>,
) {
    let mut epoch = None;
    let callback = |request: &Request, mut response: Response| -> Result<Response, ErrorResponse> {
        let reject = |status: StatusCode| {
            let mut error = ErrorResponse::new(None);
            *error.status_mut() = status;
            error
        };

        if request.uri().path() != path {
            return Err(reject(StatusCode::NOT_FOUND));
        }

        let header = |name: &str| request.headers().get(name).and_then(|v| v.to_str().ok());
        if let Some(expected) = &authorization {
            if header("Authorization") != Some(expected.as_str()) {
                return Err(reject(StatusCode::UNAUTHORIZED));
            }
        }
        if !header("Sec-WebSocket-Protocol").is_some_and(|p| p.contains(SUBPROTOCOL)) {
            return Err(reject(StatusCode::BAD_REQUEST));
        }

        epoch = header("DDI-Epoch").map(str::to_string);
        response.headers_mut().insert(
            "Sec-WebSocket-Protocol",
            HeaderValue::from_static(SUBPROTOCOL),
        );
        Ok(response)
    };

    let Ok(socket) = tokio_tungstenite::accept_hdr_async(stream, callback).await else {
        return;
    };
    let (mut sink, mut source) = socket.split();

    let (tx, mut rx) = mpsc::unbounded_channel();
    let snapshot = {
        let mut inner = lock(&inner);
        inner.connections += 1;
        if inner.epoch != epoch {
            inner.epoch = epoch;
            inner.last_seq = 0;
        }
        // registering and snapshotting under one lock so that no push is lost or duplicated
        inner.live = Some(tx);
        let mut snapshot = Vec::new();
        for kind in SNAPSHOT_ORDER {
            snapshot.extend(inner.state.iter().filter(|(k, _)| k == kind).cloned());
        }
        snapshot
    };

    let mut seq = 1;
    let config = json!({
        "type": "config",
        "seq": seq,
        "body": { "polling": { "sleep": "00:01:00" }, "stream": { "heartbeat": 30 } },
    });
    if !send_message(&mut sink, config).await {
        return;
    }
    for (kind, body) in snapshot {
        seq += 1;
        let message = json!({ "type": kind, "seq": seq, "body": body });
        if !send_message(&mut sink, message).await {
            return;
        }
    }

    loop {
        tokio::select! {
            out = rx.recv() => match out {
                Some(Out::Message(kind, body)) => {
                    seq += 1;
                    let message = json!({ "type": kind, "seq": seq, "body": body });
                    if !send_message(&mut sink, message).await {
                        return;
                    }
                }
                Some(Out::Close(code)) => {
                    let frame = CloseFrame { code: code.into(), reason: "".into() };
                    let _ = sink.send(Message::Close(Some(frame))).await;
                    return;
                }
                None => return,
            },
            frame = source.next() => {
                let text = match frame {
                    Some(Ok(Message::Text(text))) => text,
                    Some(Ok(Message::Close(_))) | Some(Err(_)) | None => return,
                    Some(Ok(_)) => continue,
                };
                let Ok(message) = serde_json::from_str::<Value>(text.as_str()) else {
                    return;
                };

                let ack = {
                    let mut inner = lock(&inner);
                    match message["seq"].as_u64() {
                        Some(device_seq) if device_seq <= inner.last_seq => inner.duplicates += 1,
                        Some(device_seq) => {
                            inner.last_seq = device_seq;
                            if message["type"] == "configData" {
                                inner.state.retain(|(k, _)| k != "configData");
                            }
                            inner.received.push(message.clone());
                        }
                        None => {}
                    }
                    inner.last_seq
                };

                if message["type"] == "ping" {
                    let pong = json!({ "type": "pong", "ack": ack });
                    if !send_message(&mut sink, pong).await {
                        return;
                    }
                }
            }
        }
    }
}

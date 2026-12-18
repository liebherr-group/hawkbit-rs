// Copyright 2025, Liebherr Digital Development Center GmbH.
// SPDX-License-Identifier: MIT OR Apache-2.0

// Mock of the `ddi-ws.v1` stream (JSON and CBOR), see doc/ddi-ws.md in the hawkbit-rs repository

use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::thread::JoinHandle;

#[cfg(feature = "ddi-ext")]
use base64::{engine::general_purpose::STANDARD, Engine};
use futures::{SinkExt, StreamExt};
use serde_json::{json, Value};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, oneshot};
use tokio_tungstenite::tungstenite::handshake::server::{ErrorResponse, Request, Response};
use tokio_tungstenite::tungstenite::http::{HeaderValue, StatusCode};
use tokio_tungstenite::tungstenite::protocol::CloseFrame;
use tokio_tungstenite::tungstenite::Message;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Encoding {
    Json,
    Cbor,
}

impl Encoding {
    fn subprotocol(self) -> &'static str {
        match self {
            Encoding::Json => "ddi-ws.v1+json",
            Encoding::Cbor => "ddi-ws.v1+cbor",
        }
    }
}

#[cfg(feature = "ddi-ext")]
fn field_mut<'a>(value: &'a mut ciborium::Value, name: &str) -> Option<&'a mut ciborium::Value> {
    let entries = value.as_map_mut()?;
    entries
        .iter_mut()
        .find(|(k, _)| k.as_text() == Some(name))
        .map(|(_, v)| v)
}

/// Decode a CBOR frame, the data of an upload is shown as the base64 text it has in JSON.
fn decode_cbor(data: &[u8]) -> Option<Value> {
    #[allow(unused_mut)]
    let mut value: ciborium::Value = ciborium::from_reader(data).ok()?;

    #[cfg(feature = "ddi-ext")]
    if field_mut(&mut value, "type").is_some_and(|t| t.as_text() == Some("feedbackUpload")) {
        if let Some(slot) = field_mut(&mut value, "body").and_then(|b| field_mut(b, "data")) {
            // anything but a byte string is invalid in CBOR
            let replacement = match &*slot {
                ciborium::Value::Bytes(bytes) => ciborium::Value::Text(STANDARD.encode(bytes)),
                _ => ciborium::Value::Null,
            };
            *slot = replacement;
        }
    }

    value.deserialized().ok()
}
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
    // whether the latest connection uses CBOR
    cbor: bool,
    // `stream.maxUploadSize` of the config, no uploads are accepted without
    #[cfg(feature = "ddi-ext")]
    max_upload_size: Option<u64>,
    // the uploaded files by action and file name
    #[cfg(feature = "ddi-ext")]
    files: std::collections::HashMap<(String, String), Vec<u8>>,
}

/// Apply an upload message of the device, `Some` with the code and message of the rejection.
#[cfg(feature = "ddi-ext")]
fn apply_upload(inner: &mut Inner, message: &Value) -> Option<(u16, &'static str)> {
    if message["type"] != "feedbackUpload" {
        return None;
    }
    let Some(max) = inner.max_upload_size else {
        return Some((400, "uploads not supported"));
    };
    let body = &message["body"];
    let (Some(action), Some(name), Some(data)) = (
        message["action"].as_str(),
        body["fileName"].as_str(),
        body["data"].as_str(),
    ) else {
        return Some((400, "malformed upload"));
    };
    let Ok(data) = STANDARD.decode(data) else {
        return Some((400, "invalid data"));
    };
    if data.len() as u64 > max {
        return Some((413, "message too large"));
    }

    let key = (action.to_string(), name.to_string());
    let offset = body["offset"].as_u64().unwrap_or(0);
    if offset == 0 {
        inner.files.insert(key, data);
        return None;
    }
    match inner.files.get_mut(&key) {
        Some(file) if file.len() as u64 == offset => {
            file.extend(data);
            None
        }
        _ => Some((409, "offset does not match")),
    }
}

#[cfg(not(feature = "ddi-ext"))]
fn apply_upload(_: &mut Inner, _: &Value) -> Option<(u16, &'static str)> {
    None
}

#[cfg(feature = "ddi-ext")]
fn max_upload_size(inner: &Inner) -> Option<u64> {
    inner.max_upload_size
}

#[cfg(not(feature = "ddi-ext"))]
fn max_upload_size(_: &Inner) -> Option<u64> {
    None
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

    pub(crate) fn is_cbor(&self) -> bool {
        lock(&self.inner).cbor
    }

    /// Announce support for uploads of at most `max_size` bytes per message to new connections.
    #[cfg(feature = "ddi-ext")]
    pub(crate) fn enable_upload(&self, max_size: u64) {
        lock(&self.inner).max_upload_size = Some(max_size);
    }

    /// The content of an uploaded file.
    #[cfg(feature = "ddi-ext")]
    pub(crate) fn file(&self, action: &str, name: &str) -> Option<Vec<u8>> {
        let key = (action.to_string(), name.to_string());
        lock(&self.inner).files.get(&key).cloned()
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

async fn send_message<S>(sink: &mut S, message: Value, encoding: Encoding) -> bool
where
    S: futures::Sink<Message> + Unpin,
{
    let frame = match encoding {
        Encoding::Json => Message::Text(message.to_string().into()),
        Encoding::Cbor => {
            let mut buf = Vec::new();
            if ciborium::into_writer(&message, &mut buf).is_err() {
                return false;
            }
            Message::Binary(buf.into())
        }
    };
    sink.send(frame).await.is_ok()
}

#[allow(clippy::result_large_err)] // dictated by the tungstenite callback signature
async fn handle_connection(
    stream: TcpStream,
    inner: Arc<Mutex<Inner>>,
    path: String,
    authorization: Option<String>,
) {
    let mut epoch = None;
    let mut encoding = Encoding::Json;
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
        let offered = header("Sec-WebSocket-Protocol").unwrap_or_default();
        encoding = [Encoding::Cbor, Encoding::Json]
            .iter()
            .copied()
            .find(|e| offered.contains(e.subprotocol()))
            .ok_or_else(|| reject(StatusCode::BAD_REQUEST))?;

        epoch = header("DDI-Epoch").map(str::to_string);
        response.headers_mut().insert(
            "Sec-WebSocket-Protocol",
            HeaderValue::from_static(encoding.subprotocol()),
        );
        Ok(response)
    };

    let Ok(socket) = tokio_tungstenite::accept_hdr_async(stream, callback).await else {
        return;
    };
    let (mut sink, mut source) = socket.split();

    let (tx, mut rx) = mpsc::unbounded_channel();
    let (snapshot, max_upload) = {
        let mut inner = lock(&inner);
        inner.connections += 1;
        inner.cbor = encoding == Encoding::Cbor;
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
        (snapshot, max_upload_size(&inner))
    };

    let mut seq = 1;
    let mut stream = json!({ "heartbeat": 30 });
    if let Some(max) = max_upload {
        stream["maxUploadSize"] = json!(max);
    }
    let config = json!({
        "type": "config",
        "seq": seq,
        "body": { "polling": { "sleep": "00:01:00" }, "stream": stream },
    });
    if !send_message(&mut sink, config, encoding).await {
        return;
    }
    for (kind, body) in snapshot {
        seq += 1;
        let message = json!({ "type": kind, "seq": seq, "body": body });
        if !send_message(&mut sink, message, encoding).await {
            return;
        }
    }

    loop {
        tokio::select! {
            out = rx.recv() => match out {
                Some(Out::Message(kind, body)) => {
                    seq += 1;
                    let message = json!({ "type": kind, "seq": seq, "body": body });
                    if !send_message(&mut sink, message, encoding).await {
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
                let message = match frame {
                    Some(Ok(Message::Text(text))) if encoding == Encoding::Json => {
                        serde_json::from_str::<Value>(text.as_str()).ok()
                    }
                    Some(Ok(Message::Binary(data))) if encoding == Encoding::Cbor => {
                        decode_cbor(&data)
                    }
                    Some(Ok(Message::Close(_))) | Some(Err(_)) | None => return,
                    Some(Ok(_)) => continue,
                };
                let Some(message) = message else {
                    return;
                };

                let (ack, rejection) = {
                    let mut inner = lock(&inner);
                    let mut rejection = None;
                    match message["seq"].as_u64() {
                        Some(device_seq) if device_seq <= inner.last_seq => inner.duplicates += 1,
                        Some(device_seq) => {
                            inner.last_seq = device_seq;
                            if message["type"] == "configData" {
                                inner.state.retain(|(k, _)| k != "configData");
                            }
                            rejection = apply_upload(&mut inner, &message);
                            inner.received.push(message.clone());
                        }
                        None => {}
                    }
                    (inner.last_seq, rejection)
                };

                if let Some((code, text)) = rejection {
                    seq += 1;
                    let error = json!({
                        "type": "error",
                        "seq": seq,
                        "ref": message["seq"],
                        "body": { "code": code, "message": text },
                    });
                    if !send_message(&mut sink, error, encoding).await {
                        return;
                    }
                }

                if message["type"] == "ping" {
                    let pong = json!({ "type": "pong", "ack": ack });
                    if !send_message(&mut sink, pong, encoding).await {
                        return;
                    }
                }
            }
        }
    }
}

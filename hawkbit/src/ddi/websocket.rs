// Copyright 2026, Liebherr Digital Development Center GmbH.
// SPDX-License-Identifier: MIT OR Apache-2.0

// Transport for the `ddi-ws.v1` protocol, see doc/ddi-ws.md

use std::collections::VecDeque;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

#[cfg(feature = "ddi-ext")]
use bytes::Bytes;
use futures::{Sink, SinkExt, Stream, StreamExt};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use thiserror::Error;
use tokio::sync::mpsc;
use tokio::time::{interval_at, Instant, Interval, MissedTickBehavior};
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::http::{HeaderMap, HeaderValue};
use tokio_tungstenite::tungstenite::{Error as WsError, Message};
use url::Url;

use crate::ddi::cancel_action::CancelAction;
use crate::ddi::config_data::ConfigRequest;
use crate::ddi::confirmation_base::ConfirmationRequest;
use crate::ddi::deployment_base::UpdatePreFetch;
use crate::ddi::transport::{ContentType, Transport};

const DEFAULT_HEARTBEAT: Duration = Duration::from_secs(30);

/// Encoding of the envelopes, selected with the subprotocol.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Encoding {
    Json,
    #[cfg(feature = "cbor")]
    Cbor,
}

impl Encoding {
    fn subprotocol(self) -> &'static str {
        match self {
            Encoding::Json => "ddi-ws.v1+json",
            #[cfg(feature = "cbor")]
            Encoding::Cbor => "ddi-ws.v1+cbor",
        }
    }

    /// The encodings to offer to the server, the preferred one first.
    fn offer(content_type: ContentType) -> &'static [Encoding] {
        match content_type {
            ContentType::Json => &[Encoding::Json],
            #[cfg(feature = "cbor")]
            ContentType::Cbor => &[Encoding::Cbor, Encoding::Json],
        }
    }

    fn encode(self, envelope: &Envelope<Outgoing>) -> Result<Message, WebsocketError> {
        match self {
            Encoding::Json => Ok(Message::Text(serde_json::to_string(envelope)?.into())),
            #[cfg(feature = "cbor")]
            Encoding::Cbor => {
                let mut buf = Vec::new();
                ciborium::into_writer(envelope, &mut buf)
                    .map_err(|e| WebsocketError::Cbor(e.to_string()))?;
                Ok(Message::Binary(buf.into()))
            }
        }
    }

    /// `None` for a frame without envelope, such as a WebSocket ping.
    fn decode(self, frame: &Message) -> Result<Option<Envelope<Value>>, WebsocketError> {
        match (self, frame) {
            (Encoding::Json, Message::Text(text)) => Ok(Some(serde_json::from_str(text.as_str())?)),
            #[cfg(feature = "cbor")]
            (Encoding::Cbor, Message::Binary(data)) => ciborium::from_reader(&data[..])
                .map(Some)
                .map_err(|e| WebsocketError::Cbor(e.to_string())),
            _ => Ok(None),
        }
    }
}

/// Errors of the WebSocket stream
#[non_exhaustive]
#[derive(Error, Debug)]
pub enum WebsocketError {
    /// WebSocket error
    #[error(transparent)]
    Socket(Box<WsError>),
    /// Invalid JSON in a WebSocket message
    #[error("Invalid JSON: {0}")]
    Json(#[from] serde_json::Error),
    /// Invalid CBOR in a WebSocket message
    #[cfg(feature = "cbor")]
    #[error("Invalid CBOR: {0}")]
    Cbor(String),
    /// The server violated the WebSocket protocol
    #[error("WebSocket protocol error: {0}")]
    Protocol(String),
    /// The server does not advertise a WebSocket stream
    #[error("The server does not provide a stream link")]
    NoStream,
    /// The WebSocket stream was closed, with the close code if the server sent one
    #[error("The stream was closed (code {0:?})")]
    StreamClosed(Option<u16>),
    /// The server did not announce support for file uploads over the stream
    #[cfg(feature = "ddi-ext")]
    #[error("The server does not accept file uploads over the stream")]
    UploadNotSupported,
}

impl From<WsError> for WebsocketError {
    fn from(e: WsError) -> Self {
        Self::Socket(Box::new(e))
    }
}

/// An event pushed by the server over the WebSocket stream.
///
/// Returned by [`Client::wait_for_update`](crate::ddi::Client::wait_for_update).
/// The contained requests behave like the ones returned by [`Reply`](crate::ddi::Reply),
/// but send their feedback over the stream.
#[derive(Debug)]
#[non_exhaustive]
pub enum ServerEvent {
    /// An update is waiting to be deployed.
    Update(UpdatePreFetch),
    /// An update is waiting to be confirmed.
    Confirmation(ConfirmationRequest),
    /// The server asks to cancel an action.
    Cancel(CancelAction),
    /// The server asks to upload the device attributes.
    ConfigRequest(ConfigRequest),
}

impl ServerEvent {
    /// Turn a message of the server into an event, `None` if there is nothing to report.
    pub(crate) fn from_message(message: ServerMessage, client: Transport) -> Option<Self> {
        let event = match message.kind {
            MessageType::DeploymentBase => {
                Self::Update(UpdatePreFetch::from_message(client, message))
            }
            MessageType::ConfirmationBase => {
                Self::Confirmation(ConfirmationRequest::from_message(client, message))
            }
            MessageType::CancelAction => Self::Cancel(CancelAction::from_message(client, message)),
            MessageType::ConfigData => {
                Self::ConfigRequest(ConfigRequest::from_message(client, message))
            }
            // everything else is not for the application: handled by the connection itself,
            // unknown to us (to be ignored per protocol) or not expected from a server
            MessageType::Config
            | MessageType::Pong
            | MessageType::Error
            | MessageType::Ping
            | MessageType::Feedback
            | MessageType::FeedbackUpload
            | MessageType::CancelFeedback
            | MessageType::ConfirmationFeedback
            | MessageType::Poll
            | MessageType::Unknown => return None,
        };
        Some(event)
    }
}

/// A message pushed by the server.
#[derive(Debug, Clone)]
pub(crate) struct ServerMessage {
    kind: MessageType,
    // sequence number of the message in its connection, used to answer it
    seq: u64,
    body: Value,
}

impl ServerMessage {
    // Deserializing from a reference allows borrowed strings, as needed by the artifact links.
    pub(crate) fn parse<'a, T: Deserialize<'a>>(&'a self) -> Result<T, WebsocketError> {
        Ok(T::deserialize(&self.body)?)
    }

    /// The kind of the feedback answering this message and the id of its action.
    pub(crate) fn feedback_address(&self) -> Result<(MessageType, &str), WebsocketError> {
        let kind = match self.kind {
            MessageType::DeploymentBase => MessageType::Feedback,
            MessageType::ConfirmationBase => MessageType::ConfirmationFeedback,
            MessageType::CancelAction => MessageType::CancelFeedback,
            other => {
                return Err(WebsocketError::Protocol(format!(
                    "no feedback for {other:?}"
                )))
            }
        };
        let id = self
            .body
            .get("id")
            .and_then(Value::as_str)
            .ok_or_else(|| WebsocketError::Protocol(format!("{:?} without id", self.kind)))?;
        Ok((kind, id))
    }
}

/// The `type` of an envelope, in both directions.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) enum MessageType {
    // server to device
    Config,
    Pong,
    DeploymentBase,
    ConfirmationBase,
    CancelAction,
    // both directions: the request for the attributes and their upload
    ConfigData,
    // rejection of a message of the device
    Error,
    // device to server
    Ping,
    Feedback,
    FeedbackUpload,
    CancelFeedback,
    ConfirmationFeedback,
    Poll,
    #[serde(other)]
    Unknown,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Envelope<Body> {
    #[serde(rename = "type")]
    kind: MessageType,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    seq: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    ack: Option<u64>,
    #[serde(default, rename = "ref", skip_serializing_if = "Option::is_none")]
    reference: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    action: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    body: Option<Body>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(untagged)]
enum Outgoing {
    Json(Value),
    // The serialization of the upload body depends on the wire encoding (Cbor
    // or Json), so it has to be deferred until it is actually sent. All other
    // messages can be serialized immediately as a JSON value.
    #[cfg(feature = "ddi-ext")]
    Upload(UploadBody),
}

/// Cloneable handle to the device-to-server message queue of a client.
///
/// Messages are buffered until the server acknowledges them and are sent over whichever
/// connection is current, so a handle stays usable across reconnects.
#[derive(Debug, Clone)]
pub(crate) struct SharedStore(Arc<Mutex<Store>>);

#[derive(Debug)]
struct Store {
    next_seq: u64,
    buffer: VecDeque<Envelope<Outgoing>>,
    // the current connection, if any
    tx: Option<mpsc::UnboundedSender<Envelope<Outgoing>>>,
    // announced by the server in its `config` message
    #[cfg(feature = "ddi-ext")]
    max_upload_size: Option<u64>,
}

impl SharedStore {
    pub(crate) fn new() -> Self {
        Self(Arc::new(Mutex::new(Store {
            next_seq: 1,
            buffer: VecDeque::new(),
            tx: None,
            #[cfg(feature = "ddi-ext")]
            max_upload_size: None,
        })))
    }

    fn lock(&self) -> MutexGuard<'_, Store> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Queue a message for the server, whichever connection is current.
    ///
    /// With `answering` the message is marked as the answer to that message of the server.
    /// The message is kept until the server acknowledged it. If there is no connection, it
    /// is sent after the next successful reconnect.
    pub(crate) fn send<T: Serialize>(
        &self,
        kind: MessageType,
        action: Option<&str>,
        answering: Option<&ServerMessage>,
        body: &T,
    ) -> Result<(), WebsocketError> {
        let body = Outgoing::Json(serde_json::to_value(body)?);

        let mut store = self.lock();
        let seq = store.next_seq;
        store.next_seq += 1;
        let envelope = Envelope {
            kind,
            seq: Some(seq),
            ack: None,
            reference: answering.map(|m| m.seq),
            action: action.map(str::to_string),
            body: Some(body),
        };
        store.buffer.push_back(envelope.clone());

        if let Some(tx) = &store.tx {
            // A failure means the connection is gone, the buffered message will be replayed.
            let _ = tx.send(envelope);
        }
        Ok(())
    }

    /// Ping the server now, so that it acknowledges the messages sent so far.
    ///
    /// Does nothing without a connection: the replay after the reconnect is acknowledged anyway.
    pub(crate) fn ping(&self) {
        if let Some(tx) = &self.lock().tx {
            let _ = tx.send(Envelope {
                kind: MessageType::Ping,
                seq: None,
                // filled in by the connection
                ack: None,
                reference: None,
                action: None,
                body: None,
            });
        }
    }

    /// Poll the server now, so it (re)sends all pending requests.
    pub(crate) fn poll(&self) {
        if let Some(tx) = &self.lock().tx {
            let _ = tx.send(Envelope {
                kind: MessageType::Poll,
                seq: None,
                // filled in by the connection
                ack: None,
                reference: None,
                action: None,
                body: None,
            });
        }
    }
}

#[cfg(feature = "ddi-ext")]
#[derive(Serialize, Debug, Clone)]
#[serde(rename_all = "camelCase")]
struct UploadBody {
    file_name: String,
    content_type: String,
    #[serde(with = "serialize_upload_data")]
    data: Bytes,
    #[serde(skip_serializing_if = "Option::is_none")]
    offset: Option<usize>,
}

#[cfg(feature = "ddi-ext")]
mod serialize_upload_data {
    use base64::{engine::general_purpose::STANDARD, Engine};
    use bytes::Bytes;
    use serde::{self, Serializer};

    pub fn serialize<S>(data: &Bytes, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        if serializer.is_human_readable() {
            let encoded = STANDARD.encode(data);
            serializer.serialize_str(&encoded)
        } else {
            serializer.serialize_bytes(data)
        }
    }
}

#[cfg(feature = "ddi-ext")]
impl SharedStore {
    /// Queue a file for the server, split into messages of at most the size announced by the server.
    pub(crate) fn upload(
        &self,
        action: &str,
        file_name: &str,
        content_type: &str,
        mut data: Bytes,
    ) -> Result<(), WebsocketError> {
        let chunk_size = self
            .lock()
            .max_upload_size
            .ok_or(WebsocketError::UploadNotSupported)?;
        let chunk_size = chunk_size.clamp(1, usize::MAX as u64) as usize;

        let mut chunks = Vec::new();
        while !data.is_empty() {
            let len = data.len().min(chunk_size);
            chunks.push(data.split_to(len));
        }
        // If the file is empty, we still need to send one empty chunk.
        if chunks.is_empty() {
            chunks.push(Bytes::new());
        }
        let mut offset = 0;
        for part in chunks {
            let len = part.len();
            let body = Outgoing::Upload(UploadBody {
                file_name: file_name.to_string(),
                content_type: content_type.to_string(),
                data: part,
                offset: (offset > 0).then_some(offset),
            });

            // Queue a feedback upload for the server, whichever connection is
            // current. We cannot use the normal send() method, because the
            // serialization of the upload body needs to be deferred until the
            // Encoding is known (base64 for JSON or byte array for CBOR).
            let mut store = self.lock();
            let seq = store.next_seq;
            store.next_seq += 1;
            let envelope = Envelope {
                kind: MessageType::FeedbackUpload,
                seq: Some(seq),
                ack: None,
                reference: None,
                action: Some(action.to_string()),
                body: Some(body),
            };
            store.buffer.push_back(envelope.clone());

            if let Some(tx) = &store.tx {
                // A failure means the connection is gone, the buffered message will be replayed.
                let _ = tx.send(envelope);
            }

            offset += len;
        }
        Ok(())
    }
}

#[cfg(feature = "ddi-ext")]
impl Store {
    /// The server rejected the upload message with this `seq`: the later messages of the same file
    /// would only be rejected as well, so they are not resent.
    fn drop_rejected_upload(&mut self, rejected: u64) {
        let file = |e: &Envelope<Outgoing>| {
            (
                e.action.clone(),
                e.body.as_ref().and_then(|b| match b {
                    Outgoing::Upload(upload) => Some(upload.file_name.clone()),
                    _ => None,
                }),
            )
        };
        let Some(key) = self
            .buffer
            .iter()
            .find(|e| e.seq == Some(rejected) && e.kind == MessageType::FeedbackUpload)
            .map(file)
        else {
            return;
        };
        self.buffer.retain(|e| {
            !(e.kind == MessageType::FeedbackUpload
                && e.seq.is_some_and(|s| s > rejected)
                && file(e) == key)
        });
    }
}

/// The WebSocket state of a client, shared by its clones.
#[derive(Debug)]
pub(crate) struct WsState {
    // the default headers of the HTTP client, including the authorization
    pub(crate) headers: HeaderMap,
    pub(crate) epoch: String,
    pub(crate) store: SharedStore,
    pub(crate) session: tokio::sync::Mutex<Option<Session>>,
}

impl WsState {
    pub(crate) fn new(headers: HeaderMap) -> Self {
        Self {
            headers,
            epoch: format!("{:016x}", rand::random::<u64>()),
            store: SharedStore::new(),
            session: tokio::sync::Mutex::new(None),
        }
    }
}

/// An established stream.
#[derive(Debug)]
pub(crate) struct Session {
    events: mpsc::UnboundedReceiver<Result<ServerMessage, WebsocketError>>,
}

impl Session {
    pub(crate) async fn connect(
        url: &str,
        headers: &HeaderMap,
        epoch: &str,
        store: SharedStore,
        content_type: ContentType,
    ) -> Result<Self, WebsocketError> {
        let mut url: Url = url
            .parse()
            .map_err(|e| WebsocketError::Protocol(format!("invalid stream url: {e}")))?;
        let scheme = match url.scheme() {
            "http" => "ws".to_string(),
            "https" => "wss".to_string(),
            other => other.to_string(),
        };
        url.set_scheme(&scheme)
            .map_err(|_| WebsocketError::Protocol(format!("invalid stream scheme {scheme}")))?;

        let offer = Encoding::offer(content_type);
        let subprotocols = offer
            .iter()
            .map(|e| e.subprotocol())
            .collect::<Vec<_>>()
            .join(", ");

        let mut request = url.as_str().into_client_request()?;
        let request_headers = request.headers_mut();
        request_headers.extend(headers.clone());
        request_headers.insert(
            "Sec-WebSocket-Protocol",
            HeaderValue::from_str(&subprotocols)
                .map_err(|e| WebsocketError::Protocol(e.to_string()))?,
        );
        request_headers.insert(
            "DDI-Epoch",
            HeaderValue::from_str(epoch).map_err(|e| WebsocketError::Protocol(e.to_string()))?,
        );

        let (socket, response) = tokio_tungstenite::connect_async(request).await?;

        let negotiated = response
            .headers()
            .get("Sec-WebSocket-Protocol")
            .and_then(|v| v.to_str().ok());
        let Some(encoding) = offer
            .iter()
            .copied()
            .find(|e| Some(e.subprotocol()) == negotiated)
        else {
            return Err(WebsocketError::Protocol(format!(
                "server did not select one of the subprotocols {subprotocols}"
            )));
        };

        let (tx, commands) = mpsc::unbounded_channel();
        let (events_tx, events) = mpsc::unbounded_channel();
        // We take the current buffer as a replay snapshot that is sent once the
        // connection is established and set the new tx channel. This needs to
        // be atomic, otherwise messages could be lost or sent twice.
        let replay: Vec<Envelope<Outgoing>> = {
            let mut guard = store.lock();
            guard.tx = Some(tx);
            guard.buffer.iter().cloned().collect()
        };
        tokio::spawn(run(socket, store, commands, events_tx, replay, encoding));

        Ok(Self { events })
    }

    /// Wait for the next message pushed by the server.
    pub(crate) async fn next(&mut self) -> Result<ServerMessage, WebsocketError> {
        self.events
            .recv()
            .await
            .unwrap_or(Err(WebsocketError::StreamClosed(None)))
    }

    pub(crate) fn has_next(&self) -> bool {
        !self.events.is_empty()
    }
}

async fn run<S>(
    mut socket: S,
    store: SharedStore,
    mut commands: mpsc::UnboundedReceiver<Envelope<Outgoing>>,
    events: mpsc::UnboundedSender<Result<ServerMessage, WebsocketError>>,
    replay: Vec<Envelope<Outgoing>>,
    encoding: Encoding,
) where
    S: Stream<Item = Result<Message, WsError>> + Sink<Message, Error = WsError> + Unpin,
{
    if let Err(e) = drive(
        &mut socket,
        &store,
        &mut commands,
        &events,
        &replay,
        encoding,
    )
    .await
    {
        let _ = events.send(Err(e));
    }
    let _ = socket.close().await;
}

fn new_ticker(heartbeat: Duration) -> Interval {
    let mut ticker = interval_at(Instant::now() + heartbeat, heartbeat);
    ticker.set_missed_tick_behavior(MissedTickBehavior::Delay);
    ticker
}

async fn send_envelope<S>(
    socket: &mut S,
    envelope: &Envelope<Outgoing>,
    encoding: Encoding,
) -> Result<(), WebsocketError>
where
    S: Sink<Message, Error = WsError> + Unpin,
{
    socket.send(encoding.encode(envelope)?).await?;
    Ok(())
}

/// Returns `Ok` only when the consumer is gone.
async fn drive<S>(
    socket: &mut S,
    store: &SharedStore,
    commands: &mut mpsc::UnboundedReceiver<Envelope<Outgoing>>,
    events: &mpsc::UnboundedSender<Result<ServerMessage, WebsocketError>>,
    replay: &[Envelope<Outgoing>],
    encoding: Encoding,
) -> Result<(), WebsocketError>
where
    S: Stream<Item = Result<Message, WsError>> + Sink<Message, Error = WsError> + Unpin,
{
    for envelope in replay {
        send_envelope(socket, envelope, encoding).await?;
    }

    let mut heartbeat = DEFAULT_HEARTBEAT;
    let mut ticker = new_ticker(heartbeat);
    let mut last_pong = Instant::now();
    // highest server seq handed to the consumer
    let mut processed = 0;

    loop {
        tokio::select! {
            _ = events.closed() => return Ok(()),
            frame = socket.next() => {
                let Some(frame) = frame else {
                    return Err(WebsocketError::StreamClosed(None));
                };
                match frame? {
                    Message::Close(frame) => {
                        return Err(WebsocketError::StreamClosed(frame.map(|f| u16::from(f.code))));
                    }
                    frame => {
                        let Some(envelope) = encoding.decode(&frame)? else {
                            continue;
                        };

                        // Remove all buffered messages with a sequence
                        // number up to the acknowledged one.
                        if let Some(ack) = envelope.ack {
                            store.lock().buffer.retain(|e| e.seq.is_none_or(|s| s > ack));
                        }

                        match envelope.kind {
                            MessageType::Config => {
                                #[cfg(feature = "ddi-ext")]
                                {
                                    store.lock().max_upload_size = envelope
                                        .body
                                        .as_ref()
                                        .and_then(|b| b.pointer("/stream/maxUploadSize"))
                                        .and_then(Value::as_u64);
                                }
                                let new = envelope
                                    .body
                                    .as_ref()
                                    .and_then(|b| b.pointer("/stream/heartbeat"))
                                    .and_then(Value::as_u64)
                                    .filter(|h| *h > 0);
                                if let Some(secs) = new {
                                    heartbeat = Duration::from_secs(secs);
                                    ticker = new_ticker(heartbeat);
                                    last_pong = Instant::now();
                                }
                            }
                            MessageType::Pong => {
                                last_pong = Instant::now();
                            }
                            MessageType::Error => {
                                #[cfg(feature = "ddi-ext")]
                                if let Some(rejected) = envelope.reference {
                                    store.lock().drop_rejected_upload(rejected);
                                }
                            }
                            kind => {
                                let message = ServerMessage {
                                    kind,
                                    seq: envelope.seq.unwrap_or(0),
                                    body: envelope.body.unwrap_or(Value::Null),
                                };
                                if events.send(Ok(message)).is_err() {
                                    return Ok(());
                                }
                            }
                        }
                        if let Some(seq) = envelope.seq {
                            processed = processed.max(seq);
                        }
                    }
                }
            }
            command = commands.recv() => {
                if let Some(envelope) = command {
                    send_envelope(socket, &envelope, encoding).await?;
                } else {
                    return Ok(());
                };
            }
            _ = ticker.tick() => {
                if last_pong.elapsed() > heartbeat * 2 {
                    return Err(WebsocketError::Protocol("heartbeat timeout".to_string()));
                }
                let ping = Envelope {
                    kind: MessageType::Ping,
                    seq: None,
                    // This is just informational to let the server know, that
                    // all messages up to this sequence number have been
                    // processed.
                    ack: Some(processed),
                    reference: None,
                    action: None,
                    body: None,
                };
                send_envelope(socket, &ping, encoding).await?;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn envelope_roundtrip() {
        let text = r#"{"type":"configData","seq":4,"body":null,"unknown":1}"#;
        let envelope: Envelope<Value> = serde_json::from_str(text).unwrap();
        assert_eq!(envelope.kind, MessageType::ConfigData);
        assert_eq!(envelope.seq, Some(4));
        assert!(envelope.body.is_none());

        let envelope = Envelope {
            kind: MessageType::Feedback,
            seq: Some(2),
            ack: None,
            reference: Some(3),
            action: Some("42".to_string()),
            body: Some(json!({"a": 1})),
        };
        assert_eq!(
            serde_json::to_value(&envelope).unwrap(),
            json!({"type":"feedback","seq":2,"ref":3,"action":"42","body":{"a":1}})
        );
    }

    #[test]
    fn unknown_type_is_parsed() {
        let envelope: Envelope<Value> =
            serde_json::from_str(r#"{"type":"somethingNew","seq":1}"#).unwrap();
        assert_eq!(envelope.kind, MessageType::Unknown);
    }

    #[cfg(feature = "cbor")]
    #[test]
    fn cbor_envelope_roundtrip() {
        let envelope = Envelope {
            kind: MessageType::Feedback,
            seq: Some(2),
            ack: None,
            reference: Some(3),
            action: Some("42".to_string()),
            body: Some(Outgoing::Json(
                json!({"a": [1, "x", null], "b": {"c": true}}),
            )),
        };

        let frame = Encoding::Cbor.encode(&envelope).unwrap();
        assert!(matches!(frame, Message::Binary(_)));
        let decoded = Encoding::Cbor.decode(&frame).unwrap().unwrap();

        assert_eq!(decoded.kind, MessageType::Feedback);
        assert_eq!(decoded.seq, Some(2));
        assert_eq!(decoded.reference, Some(3));
        assert_eq!(decoded.action.as_deref(), Some("42"));
        assert_eq!(
            decoded.body,
            Some(json!({"a": [1, "x", null], "b": {"c": true}}))
        );

        // a text frame is no CBOR envelope
        assert!(Encoding::Cbor
            .decode(&Message::Text("{}".into()))
            .unwrap()
            .is_none());
    }

    #[cfg(all(feature = "cbor", feature = "ddi-ext"))]
    #[test]
    fn cbor_upload_data_is_a_byte_string() {
        let store = SharedStore::new();
        store.lock().max_upload_size = Some(4);
        store
            .upload(
                "1",
                "a.bin",
                "application/octet-stream",
                Bytes::from(&[0xff, 0, 1][..]),
            )
            .unwrap();
        let envelope = store.lock().buffer[0].clone();

        let Message::Binary(data) = Encoding::Cbor.encode(&envelope).unwrap() else {
            panic!("expected a binary frame");
        };
        let value: ciborium::Value = ciborium::from_reader(&data[..]).unwrap();
        let body = value
            .as_map()
            .unwrap()
            .iter()
            .find(|(k, _)| k.as_text() == Some("body"))
            .unwrap()
            .1
            .as_map()
            .unwrap();
        let data = &body
            .iter()
            .find(|(k, _)| k.as_text() == Some("data"))
            .unwrap()
            .1;
        assert_eq!(data.as_bytes(), Some(&vec![0xff, 0, 1]));
    }

    #[test]
    fn send_assigns_increasing_seq_and_buffers() {
        let store = SharedStore::new();
        let (tx, mut rx) = mpsc::unbounded_channel();
        store.lock().tx = Some(tx);

        store
            .send(MessageType::Feedback, Some("1"), None, &json!({}))
            .unwrap();
        store
            .send(MessageType::Feedback, Some("1"), None, &json!({}))
            .unwrap();

        assert_eq!(rx.try_recv().unwrap().seq, Some(1));
        assert_eq!(rx.try_recv().unwrap().seq, Some(2));
        assert_eq!(store.lock().buffer.len(), 2);
    }

    #[test]
    fn ping_is_sent_but_not_buffered() {
        let store = SharedStore::new();
        let (tx, mut rx) = mpsc::unbounded_channel();
        store.lock().tx = Some(tx);

        store.ping();

        let ping = rx.try_recv().unwrap();
        assert_eq!(ping.kind, MessageType::Ping);
        assert_eq!(ping.seq, None);
        assert!(store.lock().buffer.is_empty());
    }

    #[test]
    fn answer_references_the_server_message() {
        let store = SharedStore::new();
        let (tx, mut rx) = mpsc::unbounded_channel();
        store.lock().tx = Some(tx);
        let message = ServerMessage {
            kind: MessageType::ConfigData,
            seq: 7,
            body: Value::Null,
        };

        store
            .send(MessageType::ConfigData, None, Some(&message), &json!({}))
            .unwrap();

        assert_eq!(rx.try_recv().unwrap().reference, Some(7));
    }

    #[test]
    fn send_without_connection_keeps_message() {
        let store = SharedStore::new();
        let (tx, rx) = mpsc::unbounded_channel();
        drop(rx);
        store.lock().tx = Some(tx);

        store
            .send(MessageType::Feedback, Some("1"), None, &json!({}))
            .unwrap();
        assert_eq!(store.lock().buffer.len(), 1);
    }

    #[cfg(feature = "ddi-ext")]
    fn offsets(store: &SharedStore) -> Vec<Option<u64>> {
        let buffer = store.lock().buffer.clone();
        buffer
            .iter()
            .map(|e| {
                e.body.as_ref().and_then(|b| match b {
                    Outgoing::Json(v) => v.get("offset").and_then(Value::as_u64),
                    Outgoing::Upload(u) => u.offset.map(|o| o as u64),
                })
            })
            .collect()
    }

    #[cfg(feature = "ddi-ext")]
    #[test]
    fn upload_is_split_by_the_announced_size() {
        let store = SharedStore::new();
        assert!(matches!(
            store.upload("1", "a.log", "text/plain", Bytes::from_static(b"x")),
            Err(WebsocketError::UploadNotSupported)
        ));

        store.lock().max_upload_size = Some(4);
        store
            .upload(
                "1",
                "a.log",
                "text/plain",
                Bytes::from_static(b"0123456789"),
            )
            .unwrap();

        assert_eq!(offsets(&store), vec![None, Some(4), Some(8)]);
        let buffer = store.lock().buffer.clone();
        assert_eq!(buffer[0].action.as_deref(), Some("1"));
        if let Outgoing::Upload(last) = buffer[2].body.as_ref().unwrap() {
            assert_eq!(last.file_name, "a.log");
            assert_eq!(last.content_type, "text/plain");
            assert_eq!(last.data, Bytes::from_static(b"89"));
        } else {
            panic!("Expected Outgoing::Upload");
        }
    }

    #[cfg(feature = "ddi-ext")]
    #[test]
    fn empty_upload_is_one_message() {
        let store = SharedStore::new();
        store.lock().max_upload_size = Some(4);
        store
            .upload("1", "a.log", "text/plain", Bytes::from_static(b""))
            .unwrap();
        assert_eq!(offsets(&store), vec![None]);
    }

    #[cfg(feature = "ddi-ext")]
    #[test]
    fn rejected_upload_drops_its_later_messages() {
        let store = SharedStore::new();
        store.lock().max_upload_size = Some(1);
        // seq 1 and 2
        store
            .upload("1", "a.log", "text/plain", Bytes::from_static(b"ab"))
            .unwrap();
        // seq 3 and 4
        store
            .upload("1", "b.log", "text/plain", Bytes::from_static(b"cd"))
            .unwrap();
        // seq 5
        store
            .send(MessageType::Feedback, Some("1"), None, &json!({}))
            .unwrap();

        store.lock().drop_rejected_upload(1);

        let seqs: Vec<_> = store.lock().buffer.iter().filter_map(|e| e.seq).collect();
        assert_eq!(seqs, vec![1, 3, 4, 5]);
    }
}

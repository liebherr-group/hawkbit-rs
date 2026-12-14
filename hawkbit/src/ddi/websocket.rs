// Copyright 2026, Liebherr Digital Development Center GmbH.
// SPDX-License-Identifier: MIT OR Apache-2.0

// Transport for the `ddi-ws.v1+json` protocol, see doc/ddi-ws.md

use std::collections::VecDeque;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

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
use crate::ddi::transport::Transport;

const SUBPROTOCOL: &str = "ddi-ws.v1+json";
const DEFAULT_HEARTBEAT: Duration = Duration::from_secs(30);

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
    /// The server violated the WebSocket protocol
    #[error("WebSocket protocol error: {0}")]
    Protocol(String),
    /// The server does not advertise a WebSocket stream
    #[error("The server does not provide a stream link")]
    NoStream,
    /// The WebSocket stream was closed, with the close code if the server sent one
    #[error("The stream was closed (code {0:?})")]
    StreamClosed(Option<u16>),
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
            | MessageType::Ping
            | MessageType::Feedback
            | MessageType::CancelFeedback
            | MessageType::ConfirmationFeedback
            | MessageType::Unknown => return None,
        };
        Some(event)
    }
}

/// A message pushed by the server.
#[derive(Debug)]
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
    // device to server
    Ping,
    Feedback,
    CancelFeedback,
    ConfirmationFeedback,
    #[serde(other)]
    Unknown,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Envelope {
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
    body: Option<Value>,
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
    buffer: VecDeque<Envelope>,
    // the current connection, if any
    tx: Option<mpsc::UnboundedSender<Envelope>>,
}

impl SharedStore {
    pub(crate) fn new() -> Self {
        Self(Arc::new(Mutex::new(Store {
            next_seq: 1,
            buffer: VecDeque::new(),
            tx: None,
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
        let body = serde_json::to_value(body)?;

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

        let mut request = url.as_str().into_client_request()?;
        let request_headers = request.headers_mut();
        request_headers.extend(headers.clone());
        request_headers.insert(
            "Sec-WebSocket-Protocol",
            HeaderValue::from_static(SUBPROTOCOL),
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
        if negotiated != Some(SUBPROTOCOL) {
            return Err(WebsocketError::Protocol(format!(
                "server did not select the {SUBPROTOCOL} subprotocol"
            )));
        }

        let (tx, commands) = mpsc::unbounded_channel();
        let (events_tx, events) = mpsc::unbounded_channel();
        // We take the current buffer as a replay snapshot that is sent once the
        // connection is established and set the new tx channel. This needs to
        // be atomic, otherwise messages could be lost or sent twice.
        let replay: Vec<Envelope> = {
            let mut guard = store.lock();
            guard.tx = Some(tx);
            guard.buffer.iter().cloned().collect()
        };
        tokio::spawn(run(socket, store, commands, events_tx, replay));

        Ok(Self { events })
    }

    /// Wait for the next message pushed by the server.
    pub(crate) async fn next(&mut self) -> Result<ServerMessage, WebsocketError> {
        self.events
            .recv()
            .await
            .unwrap_or(Err(WebsocketError::StreamClosed(None)))
    }
}

async fn run<S>(
    mut socket: S,
    store: SharedStore,
    mut commands: mpsc::UnboundedReceiver<Envelope>,
    events: mpsc::UnboundedSender<Result<ServerMessage, WebsocketError>>,
    replay: Vec<Envelope>,
) where
    S: Stream<Item = Result<Message, WsError>> + Sink<Message, Error = WsError> + Unpin,
{
    if let Err(e) = drive(&mut socket, &store, &mut commands, &events, &replay).await {
        let _ = events.send(Err(e));
    }
    let _ = socket.close().await;
}

fn new_ticker(heartbeat: Duration) -> Interval {
    let mut ticker = interval_at(Instant::now() + heartbeat, heartbeat);
    ticker.set_missed_tick_behavior(MissedTickBehavior::Delay);
    ticker
}

async fn send_envelope<S>(socket: &mut S, envelope: &Envelope) -> Result<(), WebsocketError>
where
    S: Sink<Message, Error = WsError> + Unpin,
{
    let text = serde_json::to_string(envelope)?;
    socket.send(Message::Text(text.into())).await?;
    Ok(())
}

/// Returns `Ok` only when the consumer is gone.
async fn drive<S>(
    socket: &mut S,
    store: &SharedStore,
    commands: &mut mpsc::UnboundedReceiver<Envelope>,
    events: &mpsc::UnboundedSender<Result<ServerMessage, WebsocketError>>,
    replay: &[Envelope],
) -> Result<(), WebsocketError>
where
    S: Stream<Item = Result<Message, WsError>> + Sink<Message, Error = WsError> + Unpin,
{
    for envelope in replay {
        send_envelope(socket, envelope).await?;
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
                    Message::Text(text) => {
                        let envelope: Envelope = serde_json::from_str(text.as_str())?;

                        // Remove all buffered messages with a sequence
                        // number up to the acknowledged one.
                        if let Some(ack) = envelope.ack {
                            store.lock().buffer.retain(|e| e.seq.is_none_or(|s| s > ack));
                        }

                        match envelope.kind {
                            MessageType::Config => {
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
                    Message::Close(frame) => {
                        return Err(WebsocketError::StreamClosed(frame.map(|f| u16::from(f.code))));
                    }
                    _ => {}
                }
            }
            command = commands.recv() => {
                if let Some(envelope) = command {
                    send_envelope(socket, &envelope).await?;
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
                send_envelope(socket, &ping).await?;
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
        let envelope: Envelope = serde_json::from_str(text).unwrap();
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
        let envelope: Envelope =
            serde_json::from_str(r#"{"type":"somethingNew","seq":1}"#).unwrap();
        assert_eq!(envelope.kind, MessageType::Unknown);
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
}

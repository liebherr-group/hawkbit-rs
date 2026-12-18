# hawkbit

Client side API to interact with [Eclipse hawkBit](https://www.eclipse.org/hawkbit/).

So far only the [Direct Device Integration API](https://www.eclipse.org/hawkbit/apis/ddi_api/)
is implemented. See [this example](https://github.com/LHThomasWitte/hawkbit-rs/blob/main/hawkbit/examples/polling.rs)
demonstrating how to use it.

## DDI extensions

The `ddi-ext` feature enables all extensions of the DDI protocol: the WebSocket
stream and the feedback upload. Each extension needs a server supporting it.

## WebSocket stream

The `websocket` feature (also enabled by `ddi-ext`) adds support for the
`ddi-ws.v1` protocol (see `doc/ddi-ws.md`). The server then pushes updates,
confirmations, cancel actions and attribute requests, and
`Client::wait_for_update` returns them as `ServerEvent`s. Feedback sent through
them goes over the stream. See the `websocket` example.

The stream URL is taken from the `stream` link of the poll reply. The stream
uses JSON (`ddi-ws.v1+json`), or CBOR (`ddi-ws.v1+cbor`) if the `cbor` feature
is enabled and the client is built with `ContentType::Cbor`; the server picks
the encoding. The device message buffer is kept in memory and replayed after a
reconnect, but not across restarts. The client does not reconnect by itself:
after an error from `wait_for_update`, back off and call it again, or fall back
to `Client::poll`.

## Feedback upload

With the `ddi-ext` feature, `Update::upload_file` attaches a small file, such as
an installer log, to an action (see `doc/ddi-feedbackUpload.md`). For updates
from polling it is an HTTP request. For updates from the stream, the file is
sent over the stream in messages of at most the size announced by the server,
buffered and resent like feedback.

## Documentation

See the [crate documentation](https://docs.rs/hawkbit/).

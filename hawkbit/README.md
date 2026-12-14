# hawkbit

Client side API to interact with [Eclipse hawkBit](https://www.eclipse.org/hawkbit/).

So far only the [Direct Device Integration API](https://www.eclipse.org/hawkbit/apis/ddi_api/)
is implemented. See [this example](https://github.com/LHThomasWitte/hawkbit-rs/blob/main/hawkbit/examples/polling.rs)
demonstrating how to use it.

## WebSocket stream

The `websocket` feature adds support for the `ddi-ws.v1` protocol (see `doc/ddi-ws.md`).
The server then pushes updates, confirmations, cancel actions and attribute requests, and
`Client::wait_for_update` returns them as `ServerEvent`s. Feedback sent through them goes over
the stream. See the `websocket` example.

The stream URL is taken from the `stream` link of the poll reply. Only the JSON encoding is
supported. The device message buffer is kept in memory and replayed after a reconnect, but not
across restarts. The client does not reconnect by itself: after an error from
`wait_for_update`, back off and call it again, or fall back to `Client::poll`.

## Documentation

See the [crate documentation](https://docs.rs/hawkbit/).

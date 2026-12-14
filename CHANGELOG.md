# Changelog

## 0.8.0

### Added
- `Client::builder()` / `ClientBuilder` (authorization, certs, timeout, content type, custom `reqwest::ClientBuilder`).
- `cbor` feature and `ContentType` to exchange CBOR instead of JSON.
- `Error::Server(ServerError)` for 4xx/5xx replies, with `ExceptionInfo` and `Retry-After` support.
- `Progress` type for feedback; `code` field in feedback and confirmation responses.
- `CancelAction::fetch()` (returns `CancelInfo`) and `send_cancel_success/failure/rejected()`.
- `Confirmation::{chunks, action_history, download_type, update_type, maintenance_window}`, so an update can be downloaded before confirmation.
- `Update::action_history()`, `Chunk::encrypted()`.
- `Error::{Cbor, EmptyConfigData, MissingChecksum, MissingDownloadLink}`.
- Protocol spec (`doc/ddi.json`) and list of unimplemented features (`doc/unimplemented.md`).

### Changed
- Optional fields in deployments, chunks and artifacts, as well as links without `href` and config requests without polling interval, are now accepted as specified.
- Checksums are normalized to lowercase.
- Feedback no longer sends an `id` and includes a timestamp, per spec.
- `strum` is only pulled in by the `hash-digest` features.

### Migration guide
- `Client::new(...)` was removed: use `Client::builder(url, tenant, id).authorization(..).server_cert(..).client_cert(..).timeout(..).build()?`.
- `Client::new_from_client_builder(..)` takes an extra `ContentType` argument (or use `ClientBuilder::reqwest_builder`).
- `ConfigData::upload(execution, finished, mode, data, details)` is now `upload(mode, data: HashMap<String, String>)`; empty data is rejected.
- `Update::send_feedback`, `send_feedback_with_progress` and `CancelAction::send_feedback` take an additional `code: Option<i32>`; progress is now `Progress { cnt, of }` instead of a generic `Serialize`.
- `CancelAction::id()` was replaced by `fetch()`, which returns `CancelInfo` (`stop_id()`, `action_id()`).
- `Confirmation::confirm/decline` now take `(code: Option<i32>, details: Vec<&str>)`; `Confirmation::new(response, code: Option<i32>, details: Vec<String>)`.
- Return types now optional: `Update::download_type/update_type` -> `Option<Type>`; `Chunk/Artifact::size` -> `Option<i64>`; `md5/sha1/sha256` -> `Option<String>`; `Reply::polling_sleep` -> `Result<Option<Duration>, Error>`.
- HTTP error statuses now yield `Error::Server` instead of `Error::ReqwestError`.
- `Error` has new variants; handle them if matching exhaustively.
- `hawkbit_mock` is bumped to 0.8.0 alongside `hawkbit`.

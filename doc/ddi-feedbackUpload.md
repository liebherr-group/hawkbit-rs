# DDI feedback upload

Draft extension of the hawkBit Direct Device Integration (DDI) protocol ([ddi.json](ddi.json)). It lets a device attach small files (for example installer logs or JSON results) to an action. The extension adds one method to the existing feedback resource and changes no existing schema.

The key words MUST, SHOULD and MAY are used as in RFC 2119.

## 1. Endpoint

```text
PUT /{tenant}/controller/v1/{controllerId}/deploymentBase/{actionId}/feedback/{fileName}
Authorization: TargetToken <token>          (or GatewayToken, or a client certificate)
Content-Type: text/plain                    (or application/json, application/gzip, ...)

<raw file bytes>
```

| Parameter | Type | Meaning |
| --- | --- | --- |
| `tenant` | string | Tenant, as for all DDI endpoints. |
| `controllerId` | string | Controller, as for all DDI endpoints. |
| `actionId` | int64 | The action the file belongs to. |
| `fileName` | string | Plain file name without path separators. |

- The request body is the raw file. The response is `200` with no body.
- Authentication is the same as for the other DDI endpoints.
- The existing `POST .../feedback` sends status feedback as JSON. The new `PUT .../feedback/{fileName}` sends a file. The only differences are the method and the additional `fileName` path segment.
- The upload belongs to the action through the URL. `DdiActionFeedback` and `DdiStatus` are unchanged.

## 2. Semantics

- **Idempotent.** A repeated `PUT` with the same `fileName` replaces the earlier upload. A retry, or a replay after a reconnect, is therefore safe and needs no ids or deduplication.
- **Whole file.** There is no partial upload and no resume. The device sends the complete file again.
- **Order.** The device SHOULD upload before it sends the terminal feedback (`closed`, `canceled`, `rejected`), so the files exist when the server closes the action. It MAY mention the file name in `status.details`, for example `"see update.log"`.
- **Best effort.** Uploads are diagnostic data. A device MUST NOT block or fail an update because an upload was rejected.
- **File name.** The server MUST validate `fileName` (no path separators, no control characters, bounded length). It MAY rename the file when storing it.
- **Limits.** The server limits the file size, the number of files per action and the total size per action. The limits are server configuration and are not part of the protocol.

## 3. Responses

| Code | Meaning | Device action |
| --- | --- | --- |
| 200 | Stored, or replaced. | None. |
| 400 | Invalid `fileName`. | Log, do not retry. |
| 401 | Authentication failed. | As for other DDI requests. |
| 403 | Uploads not allowed for this target or action. | Log, do not retry. |
| 404 | Unknown action. | Drop the upload. |
| 405 | The server does not support this extension. | Log, do not retry. Stop uploading to this server. |
| 410 | Action no longer active. The server MAY accept uploads for a short grace period after the action closed. | Drop the upload. |
| 413 | File too large, or the per-action file count or total size is exceeded. | Log, do not retry unchanged. |
| 415 | Content type not allowed. | Log, do not retry unchanged. |
| 429 | Rate limited. | Retry later. |

## 4. Security considerations

- Uploaded data is untrusted. The server stores it as an opaque blob and never executes or interprets it.
- When the data is served again (for example to an operator), the server SHOULD send `Content-Disposition: attachment` and `X-Content-Type-Options: nosniff`.
- The server SHOULD enforce size limits while streaming the body, not only from `Content-Length`.
- The server SHOULD apply a retention period to uploaded files.
- Tokens MUST be sent in the `Authorization` header. TLS is REQUIRED outside test setups.

## 5. Use with DDI over WebSocket

On a [ddi-ws.md](ddi-ws.md) (`ddi-ws.v1`) stream the file is sent as a `feedbackUpload` message instead of the HTTP request. Clients using the stream MUST NOT depend on the HTTP endpoint (see section 1 of ddi-ws.md).

```json
{ "type": "feedbackUpload", "seq": 9, "action": "42",
  "body": { "fileName": "update.log", "contentType": "text/plain", "offset": 262144, "data": "..." } }
```

- `action` is the action id, `fileName` and `contentType` are as in section 1. `data` is the file content: a base64 string (RFC 4648, standard alphabet, padded) with `ddi-ws.v1+json` and a byte string with `ddi-ws.v1+cbor`.
- **Support and limit.** The server advertises the extension with `stream.maxUploadSize` in the `config` message: the maximum number of raw file bytes in one message. Without it, the device MUST NOT send `feedbackUpload`. The device MUST NOT exceed it: an oversize frame closes the connection with `4400`, and the replay after the reconnect would repeat it. The server SHOULD choose `maxUploadSize` so that the encoded message fits its message limit (about 3/4 of it for JSON).
- **Offset.** `offset` is optional and gives the position of `data` in the file in bytes. It is 0 if absent.
  - With offset 0 the content of the file is replaced by `data`. The file is created if needed.
  - With an offset above 0, `data` is appended. The server accepts it only if the offset equals the current size of the file. Otherwise it rejects the message with `409` and leaves the file as it was. A message therefore can neither leave a gap nor be applied twice.
  - A file larger than `maxUploadSize` is sent in several messages, each with at most `maxUploadSize` bytes of data and the offset of its first byte. The sizes may differ.
  - Each message is applied as a whole, directly to the stored file, and persisted together with `lastSeq`. The server needs no staging, and a file that is still being uploaded is visible with its current content. The messages of one file are applied in `seq` order, other messages may be sent in between.
  - If a message is rejected, for example with `413`, the later messages of that file are rejected with `409`. The device SHOULD remove them from its buffer. It can start over with offset 0.
- **Semantics.** Sections 2 and 3 apply unchanged: idempotent replace by `fileName`, whole file, best effort, file name validation. A rejected message is answered with an `error` message (`ref` is the `seq`) with the code of the matching HTTP status of section 3, except `405` (the advertisement replaces it) and `401` (the connection is authenticated), and with `409` for an offset that does not match. A rejected message is not replayed.
- **Reliability.** Each message is numbered, buffered until acknowledged and replayed after a reconnect like any device message (section 4 of ddi-ws.md). A device MUST NOT drop buffered messages. A device that cannot buffer an upload reports that to its application when the upload is queued.
- **Order.** The server applies device messages in `seq` order. An upload queued before the terminal feedback is therefore stored before the action is closed, also across reconnects, and the device needs no separate retry logic for it.
- **Head-of-line blocking.** A large message delays every message behind it, including `ping` and feedback. Splitting the file into several messages bounds the delay, see section 6.1 of ddi-ws.md for the liveness rules.
- The HTTP endpoint of section 1 stays valid for clients not using the stream. It only knows offset 0: a retry of an HTTP request after a lost reply would append twice, unless the client states the offset, as it does on the stream.

## 6. Example

```text
(HTTP) D -> S  PUT /DEFAULT/controller/v1/dev-01/deploymentBase/42/feedback/update.log
               Content-Type: text/plain

               2026-12-11T10:15:02Z installer: writing rootfs
               2026-12-11T10:15:40Z installer: verify failed (sha256 mismatch)
(HTTP) S -> D  200 OK

(HTTP) D -> S  PUT /DEFAULT/controller/v1/dev-01/deploymentBase/42/feedback/result.json
               Content-Type: application/json

               {"exit":17,"step":"verify"}
(HTTP) S -> D  200 OK

(HTTP) D -> S  POST /DEFAULT/controller/v1/dev-01/deploymentBase/42/feedback
               Content-Type: application/json

               {"status":{"execution":"closed","result":{"finished":"failure"},"code":17,
                          "details":["see update.log, result.json"]},
                "timestamp":1789000300000}
(HTTP) S -> D  200 OK
```

The same flow over the stream is shown in section 9.4 of [ddi-ws.md](ddi-ws.md).

## 7. Not in scope

Resume, hashes, a server-initiated upload request, appending over HTTP and management-side access to the uploaded files. These can be added later without changing this endpoint. Appending over HTTP would need the client to state the offset, for example with `PATCH` and the `Upload-Offset` field of the IETF draft "Resumable Uploads for HTTP".

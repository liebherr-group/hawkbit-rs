# Unimplemented DDI endpoints

DDI operations from [ddi.json](ddi.json) that the `hawkbit` client does not implement yet.
All paths are relative to `/{tenant}/controller/v1/{controllerId}`.

| Operation ID | Method | Path | Notes |
| --- | --- | --- | --- |
| `setAssignedOfflineVersion` | PUT | `/installedBase` | Body `DdiAssignedVersion {name, version}`. Marked experimental in the spec. |
| `getControllerInstalledAction` | GET | `/installedBase/{actionId}` | Same reply format as deploymentBase. The `installedBase` poll link is not read either. |
| `getConfirmationBase` | GET | `/confirmationBase` | Reply `DdiConfirmationBase {autoConfirm, _links}`. |
| `activateAutoConfirmation` | POST | `/confirmationBase/activateAutoConfirm` | Optional body `DdiActivateAutoConfirmation {initiator, remark}`. |
| `deactivateAutoConfirmation` | POST | `/confirmationBase/deactivateAutoConfirm` | No body. |
| `getSoftwareModulesArtifacts` | GET | `/softwaremodules/{softwareModuleId}/artifacts` | Reply is a list of `DdiArtifact`. |
| `downloadArtifactMd5` | GET | `/softwaremodules/{softwareModuleId}/artifacts/{fileName}.MD5SUM` | The `md5sum` links are parsed but never requested. |

## Unsupported parameters and behaviour

- `actionHistory` query parameter on deploymentBase, confirmationBase and installedBase. The history in the reply is exposed (`Update::action_history()`, `ConfirmationInfo::action_history()`), but the parameter to request it cannot be set, so servers do not send it.
- ETag-based conditional polling on `GET /{controllerId}`.

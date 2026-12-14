// Copyright 2020, Collabora Ltd.
// SPDX-License-Identifier: MIT OR Apache-2.0

// Structures used to send feedback on upgrades

use serde::Serialize;

use crate::ddi::common::{Execution, Finished, Progress};

#[derive(Debug, Serialize)]
pub(crate) struct Feedback {
    status: Status,
    timestamp: u64,
}

/// The time of the event, in milliseconds since the epoch.
fn timestamp_millis() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

#[derive(Debug, Serialize)]
struct Status {
    execution: Execution,
    result: ResultT,
    #[serde(skip_serializing_if = "Option::is_none")]
    code: Option<i32>,
    details: Vec<String>,
}

#[derive(Debug, Serialize)]
pub struct ResultT {
    finished: Finished,
    #[serde(skip_serializing_if = "Option::is_none")]
    progress: Option<Progress>,
}

impl Feedback {
    pub(crate) fn new(
        execution: Execution,
        finished: Finished,
        progress: Option<Progress>,
        code: Option<i32>,
        details: Vec<String>,
    ) -> Self {
        Self {
            status: Status {
                execution,
                code,
                details,
                result: ResultT { finished, progress },
            },
            timestamp: timestamp_millis(),
        }
    }

    /// Whether the feedback ends an action.
    #[cfg(feature = "websocket")]
    pub(crate) fn is_terminal(&self) -> bool {
        matches!(
            self.status.execution,
            Execution::Closed | Execution::Canceled | Execution::Rejected
        )
    }
}

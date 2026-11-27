//! Progress reports of a running attempt.
//!
//! A progress report belongs to the attempt that wrote it. A new attempt
//! starts without progress, a sealed attempt keeps its last report.
//!
//! The report of an attempt is written by the collection API of the queue.
//! The write of a collection locks the tasks of its attempts before it locks
//! the attempts, so the payload of a report is always the payload of the
//! attempt that was captured for it.

use serde_json::Value;

use crate::model::ProgressUpdate;

/// The stored representation of a progress report.
///
/// The payload carries the report of its own attempt, the statements of the
/// collection pair it with the write of its attempt by its position.
pub(crate) fn progress_payload(progress: &ProgressUpdate) -> Value {
    serde_json::json!({
        "value": serde_json::to_value(progress).unwrap_or(Value::Null),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_payload_of_a_report_holds_its_parts() {
        let report = ProgressUpdate::new("import")
            .with_completed(3)
            .with_total(10)
            .with_unit("pages");
        let payload = progress_payload(&report);

        assert_eq!(payload["value"]["stage"], "import");
        assert_eq!(payload["value"]["completed"], 3);
        assert_eq!(payload["value"]["total"], 10);
        assert_eq!(payload["value"]["unit"], "pages");
    }
}

//! Tests for the workflow handler.

use std::time::Duration;

use tokio::time::timeout;

use crate::{
    engine::workflow::{Job, JobOutcome, WorkflowHandler},
    metrics::Metrics,
    model::{
        errors::SymmetricalResult,
        key::Key,
        publish::{Publish, PublishOutcome},
        snooze::{SnoozeInput, SnoozeOutcome},
    },
    port::{Port, new_channel_pair},
    proto::{
        common::alarm::{
            Status,
            status::{Source, State},
        },
        google::protobuf::Timestamp,
    },
    test_utils::{DEFAULT_TEST_QUEUE_CONFIG, make_status},
};

const CHAN_CAP: usize = 16;
const TIMEOUT_SECS: u64 = 2;

struct ChannelHandles {
    job: Port<JobOutcome, Job>,
    snooze: Port<SnoozeInput, SnoozeOutcome>,
    publish: Port<Publish, PublishOutcome>,
}

fn make_key(s: &str) -> Key {
    Key::try_from(s).unwrap()
}

fn make_job(key: Key, status: Status, user_initiated: bool) -> Job {
    Job {
        id: 1,
        key,
        status,
        user_initiated,
    }
}

/// Builds a `WorkflowHandler` and returns all the channel ends needed to drive it from tests.
///
/// Returns:
/// - `job_tx`: send `Job` values into the handler
/// - `job_outcome_rx`: receive `JobOutcome` values from the handler
/// - `snooze_rx`: receive `Snooze` commands dispatched by the handler
/// - `snooze_outcome_tx`: send `SnoozeOutcome` replies back to the handler
/// - `publish_rx`: receive `Publish` commands dispatched by the handler
/// - `publish_outcome_tx`: send `PublishOutcome` replies back to the handler
fn make_handles() -> ChannelHandles {
    let (job_port, workflow_job_port) = new_channel_pair(CHAN_CAP);
    let (snooze_port, workflow_snooze_port) = new_channel_pair(CHAN_CAP);
    let (publish_port, workflow_publish_port) = new_channel_pair(CHAN_CAP);

    let handler = WorkflowHandler::new(
        workflow_job_port,
        workflow_publish_port,
        workflow_snooze_port,
        Metrics::new(&DEFAULT_TEST_QUEUE_CONFIG),
    );
    tokio::spawn(handler.start());

    ChannelHandles {
        job: job_port,
        snooze: snooze_port,
        publish: publish_port,
    }
}

#[tokio::test]
async fn new_job_dispatches_snooze_first() {
    let mut handles = make_handles();

    let key = make_key("M:BEAM#Analog");
    let mut status = make_status("M:BEAM", State::Bypassed, Source::Analog);
    status.wake = Some(Timestamp {
        seconds: 9_999_999_999,
        nanos: 0,
    });

    handles
        .job
        .send(make_job(key, status, false))
        .await
        .unwrap();

    // Snooze must arrive before publish
    let _ = timeout(Duration::from_secs(TIMEOUT_SECS), handles.snooze.recv())
        .await
        .expect("timed out waiting for snooze command")
        .expect("snooze channel closed");

    // Publish channel must still be empty at this point
    assert!(
        handles.publish.try_recv().is_err(),
        "publish must not be dispatched before snooze is acknowledged"
    );
}

#[tokio::test]
async fn snooze_accepted_then_dispatches_publish() {
    let mut handles = make_handles();

    let key = make_key("M:BEAM#Analog");
    let mut status = make_status(
        "M:BEAM",
        State::Bypassed,
        crate::proto::common::alarm::status::Source::Analog,
    );
    status.wake = Some(Timestamp {
        seconds: 9_999_999_999,
        nanos: 0,
    });

    handles
        .job
        .send(make_job(key.clone(), status, false))
        .await
        .unwrap();

    // Consume the snooze command
    let _ = timeout(Duration::from_secs(TIMEOUT_SECS), handles.snooze.recv())
        .await
        .expect("timed out waiting for snooze command")
        .expect("snooze channel closed");

    // Reply with Accepted
    handles
        .snooze
        .send(SnoozeOutcome::Accepted { key })
        .await
        .unwrap();

    // Now publish must arrive
    let publish = timeout(Duration::from_secs(TIMEOUT_SECS), handles.publish.recv())
        .await
        .expect("timed out waiting for publish command")
        .expect("publish channel closed");

    assert!(
        matches!(publish, Publish::Automated(_)),
        "expected an automated publish after snooze accepted"
    );
}

#[tokio::test]
async fn publish_success_sends_committed_outcome() {
    let mut handles = make_handles();

    let key = make_key("M:BEAM#Analog");
    let status = make_status(
        "M:BEAM",
        State::Alarmed,
        crate::proto::common::alarm::status::Source::Analog,
    );

    handles
        .job
        .send(make_job(key.clone(), status, false))
        .await
        .unwrap();

    // Consume snooze (Cancel for non-Bypassed)
    let _ = timeout(Duration::from_secs(TIMEOUT_SECS), handles.snooze.recv())
        .await
        .expect("timed out waiting for snooze command")
        .expect("snooze channel closed");
    handles
        .snooze
        .send(SnoozeOutcome::Accepted { key: key.clone() })
        .await
        .unwrap();

    // Consume publish
    let _ = timeout(Duration::from_secs(TIMEOUT_SECS), handles.publish.recv())
        .await
        .expect("timed out waiting for publish command")
        .expect("publish channel closed");

    // Reply with success
    handles
        .publish
        .send(PublishOutcome::Single(SymmetricalResult::Ok(key)))
        .await
        .unwrap();

    let outcome = timeout(Duration::from_secs(TIMEOUT_SECS), handles.job.recv())
        .await
        .expect("timed out waiting for job outcome")
        .expect("job outcome channel closed");

    assert!(
        matches!(outcome, JobOutcome::Committed(_)),
        "expected JobOutcome::Committed after publish success"
    );
}

#[tokio::test]
async fn publish_failure_sends_failed_outcome() {
    let mut handles = make_handles();

    let key = make_key("M:BEAM#Analog");
    let status = make_status(
        "M:BEAM",
        State::Alarmed,
        crate::proto::common::alarm::status::Source::Analog,
    );

    handles
        .job
        .send(make_job(key.clone(), status, false))
        .await
        .unwrap();

    let _ = timeout(Duration::from_secs(TIMEOUT_SECS), handles.snooze.recv())
        .await
        .expect("timed out")
        .expect("closed");
    handles
        .snooze
        .send(SnoozeOutcome::Accepted { key: key.clone() })
        .await
        .unwrap();

    let _ = timeout(Duration::from_secs(TIMEOUT_SECS), handles.publish.recv())
        .await
        .expect("timed out")
        .expect("closed");

    handles
        .publish
        .send(PublishOutcome::Single(SymmetricalResult::Err(key)))
        .await
        .unwrap();

    let outcome = timeout(Duration::from_secs(TIMEOUT_SECS), handles.job.recv())
        .await
        .expect("timed out waiting for job outcome")
        .expect("job outcome channel closed");

    assert!(
        matches!(outcome, JobOutcome::Failed(_)),
        "expected JobOutcome::Failed after publish failure"
    );
}

#[tokio::test]
async fn snooze_invalid_wake_sends_failed_outcome() {
    let mut handles = make_handles();

    let key = make_key("M:BEAM#Analog");
    let mut status = make_status(
        "M:BEAM",
        State::Bypassed,
        crate::proto::common::alarm::status::Source::Analog,
    );
    status.wake = Some(Timestamp {
        seconds: 9_999_999_999,
        nanos: 0,
    });

    handles
        .job
        .send(make_job(key.clone(), status, true))
        .await
        .unwrap();

    let _ = timeout(Duration::from_secs(TIMEOUT_SECS), handles.snooze.recv())
        .await
        .expect("timed out")
        .expect("closed");

    handles
        .snooze
        .send(SnoozeOutcome::InvalidWake { key })
        .await
        .unwrap();

    let outcome = timeout(Duration::from_secs(TIMEOUT_SECS), handles.job.recv())
        .await
        .expect("timed out waiting for job outcome")
        .expect("job outcome channel closed");

    assert!(
        matches!(outcome, JobOutcome::Failed(_)),
        "expected JobOutcome::Failed after InvalidWake"
    );
}

#[tokio::test]
async fn snooze_expiry_sends_wake_outcome() {
    let mut handles = make_handles();

    let key = make_key("M:BEAM#Analog");
    let mut status = make_status(
        "M:BEAM",
        State::Bypassed,
        crate::proto::common::alarm::status::Source::Analog,
    );
    status.wake = Some(Timestamp {
        seconds: 9_999_999_999,
        nanos: 0,
    });

    handles
        .job
        .send(make_job(key.clone(), status, false))
        .await
        .unwrap();

    let _ = timeout(Duration::from_secs(TIMEOUT_SECS), handles.snooze.recv())
        .await
        .expect("timed out")
        .expect("closed");

    handles
        .snooze
        .send(SnoozeOutcome::Expired { key: key.clone() })
        .await
        .unwrap();

    let outcome = timeout(Duration::from_secs(TIMEOUT_SECS), handles.job.recv())
        .await
        .expect("timed out waiting for job outcome")
        .expect("job outcome channel closed");

    assert!(
        matches!(outcome, JobOutcome::Wake(k) if k == key),
        "expected JobOutcome::Wake with the correct key"
    );
}

#[tokio::test]
async fn automated_batch_outcome_dispatches_all_results() {
    let mut handles = make_handles();

    let key1 = make_key("M:BEAM#Analog");
    let key2 = make_key("Z:ACLTST#Digital");

    // Send two jobs
    for key in [key1.clone(), key2.clone()] {
        let status = make_status(
            key.device.as_str(),
            State::Alarmed,
            crate::proto::common::alarm::status::Source::Analog,
        );
        handles
            .job
            .send(make_job(key.clone(), status, false))
            .await
            .unwrap();

        // Drain snooze for each job
        let snooze = timeout(Duration::from_secs(TIMEOUT_SECS), handles.snooze.recv())
            .await
            .expect("timed out waiting for snooze")
            .expect("snooze channel closed");
        handles
            .snooze
            .send(SnoozeOutcome::Accepted { key: snooze.key })
            .await
            .unwrap();

        // Drain publish for each job
        let _ = timeout(Duration::from_secs(TIMEOUT_SECS), handles.publish.recv())
            .await
            .expect("timed out waiting for publish")
            .expect("publish channel closed");
    }

    // Send a batch outcome for both keys
    handles
        .publish
        .send(PublishOutcome::Batch(vec![
            SymmetricalResult::Ok(key1),
            SymmetricalResult::Ok(key2),
        ]))
        .await
        .unwrap();

    // Both JobOutcome messages must arrive
    for _ in 0..2 {
        let outcome = timeout(Duration::from_secs(TIMEOUT_SECS), handles.job.recv())
            .await
            .expect("timed out waiting for job outcome")
            .expect("job outcome channel closed");
        assert!(
            matches!(outcome, JobOutcome::Committed(_)),
            "expected JobOutcome::Committed for each batch entry"
        );
    }
}

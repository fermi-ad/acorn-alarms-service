//! Tests for the gRPC alarm commands service adapter.

use std::time::Duration;

use rust_grpc_lib::{
    auth::{Access, PolicyTable},
    server::GrpcServer,
    testing::{
        ServingStatus, assert_policy_table_conforms, health_status, public_request, test_validator,
    },
    tonic::{Code, transport::Channel},
};
use tokio::{
    net::TcpListener,
    sync::{mpsc, oneshot},
    time::sleep,
};

use super::*;
use crate::{
    engine::messages::DomainInput,
    proto::{
        common::alarm::{
            Status,
            status::{Severity, Source, State},
        },
        google::protobuf::{Empty, Timestamp},
        services::alarm_commands::{
            AcknowledgeRequest, ActivateRequest, BypassRequest, SnoozeRequest,
        },
    },
    test_utils::{DEFAULT_TEST_QUEUE_CONFIG, get_runtime},
};

async fn make_service() -> AlarmCommandsService {
    let ingress = get_runtime().await;
    AlarmCommandsService {
        user_channel: ingress.user_tx,
        metrics: ingress.metrics,
    }
}

fn alarmed_status(device: &str, source: Source) -> Status {
    Status {
        device: device.to_string(),
        severity: Severity::Low as i32,
        state: State::Alarmed as i32,
        source: source as i32,
        acknowledgeable: true,
        time: Some(Timestamp {
            seconds: 0,
            nanos: 0,
        }),
        epics_type: String::new(),
        user: String::new(),
        wake: None,
    }
}

#[tokio::test]
async fn acknowledge_alarmed_device_returns_ok() {
    let ingress = get_runtime().await;
    let svc = AlarmCommandsService {
        user_channel: ingress.user_tx.clone(),
        metrics: ingress.metrics.clone(),
    };

    ingress
        .automated_tx
        .send_automated_update(alarmed_status("M:BEAM", Source::Analog))
        .await
        .unwrap();

    sleep(Duration::from_millis(100)).await;

    let req = public_request(AcknowledgeRequest {
        devices: vec!["M:BEAM#Analog".to_string()],
        user: "operator".to_string(),
    });

    let resp = svc.acknowledge(req).await;
    assert!(resp.is_ok(), "acknowledge of Alarmed device must succeed");
}

#[tokio::test]
async fn acknowledge_unknown_device_returns_invalid_argument() {
    let svc = make_service().await;

    let req = public_request(AcknowledgeRequest {
        devices: vec!["M:BEAM#Analog".to_string()],
        user: "operator".to_string(),
    });

    let result = svc.acknowledge(req).await;
    assert!(result.is_err());
    assert_eq!(
        result.unwrap_err().code(),
        Code::InvalidArgument,
        "acknowledging an unknown device must return InvalidArgument"
    );
}

#[tokio::test]
async fn acknowledge_multiple_alarmed_devices_returns_ok() {
    let ingress = get_runtime().await;
    let svc = AlarmCommandsService {
        user_channel: ingress.user_tx.clone(),
        metrics: ingress.metrics.clone(),
    };

    for device in ["M:BEAM", "M:OUTTUNE"] {
        ingress
            .automated_tx
            .send_automated_update(alarmed_status(device, Source::Analog))
            .await
            .unwrap();
    }

    sleep(Duration::from_millis(100)).await;

    let req = public_request(AcknowledgeRequest {
        devices: vec!["M:BEAM#Analog".to_string(), "M:OUTTUNE#Analog".to_string()],
        user: "operator".to_string(),
    });

    let resp = svc.acknowledge(req).await;
    assert!(resp.is_ok());
}

#[tokio::test]
async fn bypass_non_bypassed_device_returns_ok() {
    let svc = make_service().await;

    let req = public_request(BypassRequest {
        devices: vec!["M:BEAM#Analog".to_string()],
        user: "operator".to_string(),
    });

    let resp = svc.bypass(req).await;
    assert!(resp.is_ok(), "bypass of a non-bypassed device must succeed");
}

#[tokio::test]
async fn bypass_already_bypassed_device_returns_invalid_argument() {
    let svc = make_service().await;

    svc.bypass(public_request(BypassRequest {
        devices: vec!["M:BEAM#Analog".to_string()],
        user: "operator".to_string(),
    }))
    .await
    .unwrap();

    sleep(Duration::from_millis(100)).await;

    let result = svc
        .bypass(public_request(BypassRequest {
            devices: vec!["M:BEAM#Analog".to_string()],
            user: "operator".to_string(),
        }))
        .await;

    assert!(result.is_err());
    assert_eq!(
        result.unwrap_err().code(),
        Code::InvalidArgument,
        "bypassing an already-bypassed device must return InvalidArgument"
    );
}

#[tokio::test]
async fn bypass_multiple_devices_returns_ok() {
    let svc = make_service().await;

    let req = public_request(BypassRequest {
        devices: vec!["M:BEAM#Analog".to_string(), "Z:ACLTST#Digital".to_string()],
        user: "operator".to_string(),
    });

    let resp = svc.bypass(req).await;
    assert!(resp.is_ok());
}

#[tokio::test]
async fn activate_bypassed_device_returns_ok() {
    let svc = make_service().await;

    svc.bypass(public_request(BypassRequest {
        devices: vec!["M:BEAM#Analog".to_string()],
        user: "operator".to_string(),
    }))
    .await
    .unwrap();

    sleep(Duration::from_millis(100)).await;

    let resp = svc
        .activate(public_request(ActivateRequest {
            devices: vec!["M:BEAM#Analog".to_string()],
            user: "operator".to_string(),
        }))
        .await;

    assert!(resp.is_ok(), "activate of a Bypassed device must succeed");
}

#[tokio::test]
async fn activate_non_bypassed_device_returns_invalid_argument() {
    let svc = make_service().await;

    let result = svc
        .activate(public_request(ActivateRequest {
            devices: vec!["M:BEAM#Analog".to_string()],
            user: "operator".to_string(),
        }))
        .await;

    assert!(result.is_err());
    assert_eq!(
        result.unwrap_err().code(),
        Code::InvalidArgument,
        "activating a non-bypassed device must return InvalidArgument"
    );
}

#[tokio::test]
async fn snooze_with_wake_returns_ok() {
    let svc = make_service().await;

    let resp = svc
        .snooze(public_request(SnoozeRequest {
            devices: vec!["M:BEAM#Analog".to_string()],
            user: "operator".to_string(),
            wake: Some(Timestamp {
                seconds: 9_999_999_999,
                nanos: 0,
            }),
        }))
        .await;

    assert!(resp.is_ok(), "snooze with a wake timestamp must succeed");
}

#[tokio::test]
async fn snooze_without_wake_returns_invalid_argument() {
    let svc = make_service().await;

    let result = svc
        .snooze(public_request(SnoozeRequest {
            devices: vec!["M:BEAM#Analog".to_string()],
            user: "operator".to_string(),
            wake: None,
        }))
        .await;

    assert!(result.is_err());
    assert_eq!(
        result.unwrap_err().code(),
        Code::InvalidArgument,
        "snooze without a wake timestamp must return InvalidArgument"
    );
}

#[tokio::test]
async fn snooze_duplicate_wake_returns_invalid_argument() {
    let svc = make_service().await;

    let wake = Some(Timestamp {
        seconds: 9_999_999_999,
        nanos: 0,
    });

    svc.snooze(public_request(SnoozeRequest {
        devices: vec!["M:BEAM#Analog".to_string()],
        user: "operator".to_string(),
        wake,
    }))
    .await
    .unwrap();

    sleep(Duration::from_millis(100)).await;

    let result = svc
        .snooze(public_request(SnoozeRequest {
            devices: vec!["M:BEAM#Analog".to_string()],
            user: "operator".to_string(),
            wake,
        }))
        .await;

    assert!(result.is_err());
    assert_eq!(
        result.unwrap_err().code(),
        Code::InvalidArgument,
        "snoozing with the same wake time must return InvalidArgument"
    );
}

#[tokio::test]
async fn get_snapshot_empty_returns_empty_list() {
    let svc = make_service().await;

    let resp = svc.get_snapshot(public_request(Empty {})).await.unwrap();
    assert!(
        resp.into_inner().snapshot.is_empty(),
        "snapshot of empty state machine must be empty"
    );
}

#[tokio::test]
async fn get_snapshot_after_bypass_contains_bypassed_entry() {
    let svc = make_service().await;

    svc.bypass(public_request(BypassRequest {
        devices: vec!["M:BEAM#Analog".to_string()],
        user: "operator".to_string(),
    }))
    .await
    .unwrap();

    sleep(Duration::from_millis(100)).await;

    let resp = svc.get_snapshot(public_request(Empty {})).await.unwrap();
    let snapshot = resp.into_inner().snapshot;

    assert_eq!(
        snapshot.len(),
        1,
        "snapshot must contain the bypassed entry"
    );
    assert_eq!(snapshot[0].device, "M:BEAM");
    assert_eq!(snapshot[0].state(), State::Bypassed);
}

#[tokio::test]
async fn get_snapshot_after_automated_alarm_contains_alarm() {
    let ingress = get_runtime().await;
    let svc = AlarmCommandsService {
        user_channel: ingress.user_tx.clone(),
        metrics: ingress.metrics.clone(),
    };

    ingress
        .automated_tx
        .send_automated_update(alarmed_status("Z:ACLTST", Source::Digital))
        .await
        .unwrap();

    sleep(Duration::from_millis(100)).await;

    let resp = svc.get_snapshot(public_request(Empty {})).await.unwrap();
    let snapshot = resp.into_inner().snapshot;

    assert_eq!(snapshot.len(), 1);
    assert_eq!(snapshot[0].device, "Z:ACLTST");
    assert_eq!(snapshot[0].state(), State::Alarmed);
}

#[tokio::test]
async fn dropped_state_channel_returns_internal_error() {
    let (tx, rx) = mpsc::channel::<DomainInput>(1);
    drop(rx);

    let metrics = Metrics::new(&DEFAULT_TEST_QUEUE_CONFIG);
    let svc = AlarmCommandsService {
        user_channel: UserIngressHandle::new(tx, metrics.clone()),
        metrics,
    };

    let result = svc
        .acknowledge(public_request(AcknowledgeRequest {
            devices: vec!["M:BEAM#Analog".to_string()],
            user: "op".to_string(),
        }))
        .await;

    assert!(result.is_err());
    assert_eq!(result.unwrap_err().code(), Code::Internal);
}

#[tokio::test]
async fn full_user_queue_returns_resource_exhausted() {
    let queue_capacity = 1;
    let (tx, _rx) = mpsc::channel::<DomainInput>(queue_capacity);
    for index in 0..queue_capacity {
        tx.try_send(DomainInput::AutomatedUpdate(alarmed_status(
            &format!("DEV{index}"),
            Source::Analog,
        )))
        .expect("queue should accept messages until capacity is reached");
    }
    let metrics = Metrics::new(&DEFAULT_TEST_QUEUE_CONFIG);
    let svc = AlarmCommandsService {
        user_channel: UserIngressHandle::new(tx, metrics.clone()),
        metrics,
    };

    let result = svc
        .acknowledge(public_request(AcknowledgeRequest {
            devices: vec!["M:BEAM#Analog".to_string()],
            user: "op".to_string(),
        }))
        .await;

    assert!(result.is_err());
    assert_eq!(result.unwrap_err().code(), Code::ResourceExhausted);
}

// ---------------------------------------------------------------------------
// Access policy declarations
// ---------------------------------------------------------------------------

#[test]
fn every_command_is_declared_public() {
    // Alarm commands and snapshots are intentionally callable without a token. If this
    // requirement changes, update the attributes in `grpc.rs` and this expectation together.
    let table = PolicyTable::for_service(AlarmCommandsServer::<AlarmCommandsService>::new);

    for method in ["acknowledge", "activate", "bypass", "snooze", "getSnapshot"] {
        assert_eq!(
            table.lookup(method),
            Some(Access::Public),
            "{method} must be declared #[public]"
        );
    }
    assert_eq!(
        table.policies().count(),
        5,
        "a new RPC needs an explicit access decision and a row in this test"
    );
}

// ---------------------------------------------------------------------------
// Server wiring
// ---------------------------------------------------------------------------

#[tokio::test]
async fn real_server_setup_conforms_to_policy_table() {
    const KID: &str = "alarms-test-kid";

    let svc = make_service().await;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (_stop, stop_rx) = oneshot::channel::<()>(); // dropping _stop shuts the server down
    tokio::spawn(
        GrpcServer::builder(test_validator(KID))
            .add_service(AlarmCommandsServer::new, svc)
            .serve_on_listener(listener, async {
                let _ = stop_rx.await;
            }),
    );

    let channel = Channel::from_shared(format!("http://{addr}"))
        .unwrap()
        .connect()
        .await
        .unwrap();

    // The public-method check is weak against a dead server, so confirm it is up first.
    assert_eq!(
        health_status(channel.clone(), "").await.unwrap(),
        ServingStatus::Serving
    );
    assert_policy_table_conforms(channel, AlarmCommandsServer::<AlarmCommandsService>::new).await;
}

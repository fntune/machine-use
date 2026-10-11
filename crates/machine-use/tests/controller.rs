use std::{
    collections::BTreeMap,
    sync::{Arc, atomic::Ordering},
    time::Duration,
};

use machine_use::connectors::simulator::Simulator;
use mu_core::{
    api::Request,
    controller::Controller,
    error::Error,
    interface::PolicyDecision,
    interface::{
        Connector, Context, DiscoveryReport, ExecutionBackend, Hook, KernelOutput, Outcome, Report,
    },
    model::*,
};
use serde_json::{Value, json};
use tempfile::TempDir;

/// Upper bound for waits on background work. One SQLite commit took about 50 ms in the
/// Linux verification container, so every bound stays far above the expected duration.
const WAIT_BOUND_MS: u64 = 30_000;
const WAIT_BOUND: Duration = Duration::from_millis(WAIT_BOUND_MS);

struct Fixture {
    controller: Controller,
    machine: Id,
    connection: Connection,
    simulator: Arc<Simulator>,
    directory: TempDir,
}
fn agent() -> Principal {
    Principal {
        actor: "agent".into(),
        operator: false,
        session: None,
        execution: None,
    }
}
async fn event_recorded(controller: &Controller, operation: Id, kind: &str) -> anyhow::Result<()> {
    tokio::time::timeout(WAIT_BOUND, async {
        loop {
            if controller
                .store()
                .events(Some(operation), 0, 100)
                .await?
                .iter()
                .any(|event| event.kind == kind)
            {
                return Ok::<_, Error>(());
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await??;
    Ok(())
}
fn operator() -> Principal {
    Principal {
        operator: true,
        ..agent()
    }
}

impl Fixture {
    async fn new(capacity: usize) -> anyhow::Result<Self> {
        let directory = tempfile::tempdir()?;
        let controller = Controller::open(directory.path(), None, vec![], capacity, 3).await?;
        let machine = controller
            .machine("test PC or laboratory".into(), None)
            .await?
            .id;
        let simulator = Arc::new(Simulator::new());
        let connection = controller
            .attach(machine, Id::new_v4(), simulator.clone())
            .await?;
        Ok(Self {
            controller,
            machine,
            connection,
            simulator,
            directory,
        })
    }
    fn definition(&self, key: &str) -> Version {
        self.connection.capabilities[key].clone()
    }
    async fn invoke(&self, key: &str, input: Value) -> anyhow::Result<Operation> {
        Ok(self
            .controller
            .submit(
                &agent(),
                Task::Capability {
                    definition: self.definition(key),
                    input,
                    completion: vec![],
                },
                5000,
            )
            .await?)
    }
    async fn allow(&self, keys: &[&str]) -> anyhow::Result<()> {
        self.controller
            .call(
                &operator(),
                Request::GrantCreate {
                    grant: Grant {
                        id: Id::new_v4(),
                        actor: agent().actor,
                        routine: None,
                        machines: vec![self.machine],
                        definitions: keys.iter().map(|key| self.definition(key)).collect(),
                        input_schema: json!({}),
                        expires_at: now() + 60000,
                        revoked: false,
                    },
                },
            )
            .await?;
        Ok(())
    }
    async fn result(&self, operation: Operation) -> anyhow::Result<Operation> {
        Ok(self.controller.wait(operation.id, WAIT_BOUND_MS).await?)
    }
}

#[tokio::test]
async fn invalid_inputs_and_absolute_limits_never_dispatch() -> anyhow::Result<()> {
    let fixture = Fixture::new(16).await?;
    fixture.allow(&["move"]).await?;
    for input in [
        json!({"x":"1","y":0}),
        json!({"x":120,"y":0}),
        json!({"x":80,"y":80}),
        json!({"x":0,"y":0,"surprise":true}),
    ] {
        assert!(fixture.invoke("move", input).await.is_err());
    }
    assert!(matches!(
        fixture
            .controller
            .submit(
                &agent(),
                Task::Capability {
                    definition: fixture.definition("unclassified"),
                    input: json!({}),
                    completion: vec![]
                },
                1000
            )
            .await,
        Err(Error::Denied(_))
    ));
    assert_eq!(fixture.simulator.dispatches.load(Ordering::SeqCst), 0);
    Ok(())
}

#[tokio::test]
async fn approval_resumes_the_same_operation_once_and_rechecks_constraints() -> anyhow::Result<()> {
    let fixture = Fixture::new(16).await?;
    let operation = fixture.invoke("move", json!({"x":1,"y":2})).await?;
    assert_eq!(operation.state, State::PendingApproval);
    let request = Request::Approve {
        id: operation.id,
        allow: true,
        reason: "test workspace".into(),
    };
    let principal = operator();
    let (first, second) = tokio::join!(
        fixture.controller.call(&principal, request.clone()),
        fixture.controller.call(&principal, request)
    );
    assert_ne!(first.is_ok(), second.is_ok());
    let complete = fixture.result(operation.clone()).await?;
    assert_eq!(complete.id, operation.id);
    assert_eq!(complete.state, State::Completed);
    assert_eq!(fixture.simulator.dispatches.load(Ordering::SeqCst), 1);
    let pending = fixture.invoke("move", json!({"x":2,"y":3})).await?;
    fixture.simulator.reject.store(true, Ordering::SeqCst);
    fixture
        .controller
        .call(
            &operator(),
            Request::Approve {
                id: pending.id,
                allow: true,
                reason: "approved before hardware change".into(),
            },
        )
        .await?;
    assert_eq!(fixture.result(pending).await?.state, State::Failed);
    assert_eq!(fixture.simulator.dispatches.load(Ordering::SeqCst), 1);
    Ok(())
}

#[tokio::test]
async fn uncertain_actions_survive_restart_and_are_never_replayed() -> anyhow::Result<()> {
    let fixture = Fixture::new(16).await?;
    fixture.allow(&["move"]).await?;
    fixture
        .simulator
        .disconnect_after
        .store(true, Ordering::SeqCst);
    let unknown = fixture
        .result(fixture.invoke("move", json!({"x":3,"y":4})).await?)
        .await?;
    assert_eq!(unknown.state, State::Unknown);
    assert_eq!(fixture.simulator.state.lock().await.x, 3.);
    fixture.controller.shutdown().await?;
    let recovered = Controller::open(fixture.directory.path(), None, vec![], 16, 3).await?;
    let record = recovered
        .store()
        .get::<Operation>(&unknown.id.to_string())
        .await?;
    assert_eq!(record.state, State::Unknown);
    assert_eq!(fixture.simulator.dispatches.load(Ordering::SeqCst), 1);
    let connector = recovered
        .attach(
            fixture.machine,
            fixture.connection.id,
            fixture.simulator.clone(),
        )
        .await?;
    assert_eq!(connector.machine, fixture.machine);
    let blocked = recovered
        .submit(
            &agent(),
            Task::Capability {
                definition: fixture.definition("move"),
                input: json!({"x":5,"y":0}),
                completion: vec![],
            },
            80,
        )
        .await?;
    assert_eq!(
        recovered.wait(blocked.id, WAIT_BOUND_MS).await?.state,
        State::Failed
    );
    assert_eq!(fixture.simulator.dispatches.load(Ordering::SeqCst), 1);
    recovered
        .call(
            &operator(),
            Request::Resolve {
                id: unknown.id,
                state: State::Completed,
                evidence: vec![Evidence {
                    source: "independent measurement".into(),
                    artifact: None,
                    note: "position observed at x=3 y=4".into(),
                }],
            },
        )
        .await?;
    let next = recovered
        .submit(
            &agent(),
            Task::Capability {
                definition: fixture.definition("move"),
                input: json!({"x":5,"y":0}),
                completion: vec![],
            },
            1000,
        )
        .await?;
    assert_eq!(
        recovered.wait(next.id, WAIT_BOUND_MS).await?.state,
        State::Completed
    );
    Ok(())
}

#[tokio::test]
async fn two_connectors_share_identity_and_exclude_conflicting_writes() -> anyhow::Result<()> {
    let fixture = Fixture::new(16).await?;
    fixture.allow(&["move", "stop"]).await?;
    let other = fixture
        .controller
        .attach(fixture.machine, Id::new_v4(), fixture.simulator.clone())
        .await?;
    fixture
        .controller
        .call(
            &operator(),
            Request::GrantCreate {
                grant: Grant {
                    id: Id::new_v4(),
                    actor: "agent".into(),
                    routine: None,
                    machines: vec![fixture.machine],
                    definitions: vec![other.capabilities["move"].clone()],
                    input_schema: json!({}),
                    expires_at: now() + 60000,
                    revoked: false,
                },
            },
        )
        .await?;
    let moving = fixture
        .invoke("move", json!({"x":10,"y":0,"duration_ms":400}))
        .await?;
    while fixture.simulator.dispatches.load(Ordering::SeqCst) == 0 {
        tokio::task::yield_now().await;
    }
    let second = fixture
        .controller
        .submit(
            &agent(),
            Task::Capability {
                definition: other.capabilities["move"].clone(),
                input: json!({"x":20,"y":0}),
                completion: vec![],
            },
            2000,
        )
        .await?;
    let observed = fixture
        .result(fixture.invoke("state", json!({})).await?)
        .await?;
    assert_eq!(observed.state, State::Completed);
    let second_before = fixture.controller.wait(second.id, 10).await?;
    assert!(!second_before.dispatched);
    let stopped = fixture
        .result(fixture.invoke("stop", json!({})).await?)
        .await?;
    assert_eq!(stopped.state, State::Completed);
    assert_eq!(fixture.result(moving).await?.state, State::Cancelled);
    assert_eq!(fixture.result(second).await?.state, State::Completed);
    assert_eq!(fixture.simulator.state.lock().await.x, 20.);
    let machine = fixture
        .controller
        .store()
        .get::<Machine>(&fixture.machine.to_string())
        .await?;
    assert_eq!(machine.connectors.len(), 2);
    Ok(())
}

#[tokio::test]
async fn stop_has_priority_when_the_regular_queue_is_full() -> anyhow::Result<()> {
    let fixture = Fixture::new(1).await?;
    fixture.allow(&["move", "stop"]).await?;
    let moving = fixture
        .invoke("move", json!({"x":40,"y":0,"duration_ms":500}))
        .await?;
    while fixture.simulator.dispatches.load(Ordering::SeqCst) == 0 {
        tokio::task::yield_now().await;
    }
    let overflow = fixture.invoke("move", json!({"x":0,"y":0})).await?;
    assert_eq!(overflow.state, State::Failed);
    assert!(!overflow.dispatched);
    let stop = fixture
        .result(fixture.invoke("stop", json!({})).await?)
        .await?;
    assert_eq!(stop.state, State::Completed);
    assert_eq!(fixture.result(moving).await?.state, State::Cancelled);
    Ok(())
}

#[tokio::test]
async fn observations_report_real_gaps_and_retain_critical_transitions() -> anyhow::Result<()> {
    let fixture = Fixture::new(16).await?;
    let observation = |topic: &str, value: u64, critical| Observation {
        sequence: 0,
        machine: fixture.machine,
        topic: topic.into(),
        captured_at: now(),
        received_at: 0,
        frame: None,
        calibration: None,
        value: json!({"value":value}),
        critical,
    };
    let first = fixture
        .controller
        .observations()
        .publish(observation("pose", 1, true))
        .await?;
    for n in 0..10 {
        fixture
            .controller
            .observations()
            .publish(observation("other", n, false))
            .await?;
    }
    fixture
        .controller
        .observations()
        .publish(observation("pose", 2, false))
        .await?;
    let page = fixture
        .controller
        .observations()
        .read(fixture.machine, "pose", Some(first.sequence), 10)
        .await;
    assert!(!page.gap);
    for n in 3..8 {
        fixture
            .controller
            .observations()
            .publish(observation("pose", n, false))
            .await?;
    }
    let page = fixture
        .controller
        .observations()
        .read(fixture.machine, "pose", Some(first.sequence), 10)
        .await;
    assert!(page.gap);
    assert_eq!(page.observations.len(), 3);
    assert!(
        fixture
            .controller
            .store()
            .events(None, 0, 100)
            .await?
            .iter()
            .any(|event| event.kind == "observation" && event.data["value"]["value"] == 1)
    );
    let mut stale = observation("stale", 1, false);
    stale.captured_at = now() - 5000;
    fixture.controller.observations().publish(stale).await?;
    assert!(
        !fixture
            .controller
            .observations()
            .check(&Condition {
                machine: fixture.machine,
                topic: "stale".into(),
                pointer: "/value".into(),
                comparison: Comparison::Eq,
                value: json!(1),
                max_age_ms: 100,
                after: None,
            })
            .await?
    );
    Ok(())
}

struct Revision {
    simulator: Simulator,
    version: std::sync::atomic::AtomicU32,
}
#[async_trait::async_trait]
impl Connector for Revision {
    fn kind(&self) -> &str {
        "user-defined-protocol"
    }
    async fn discover(&self) -> mu_core::error::Result<Report> {
        let mut report = self.simulator.discover().await?;
        report.capabilities[0].description =
            format!("schema revision {}", self.version.load(Ordering::SeqCst));
        Ok(report)
    }
    async fn validate(&self, key: &str, input: &Value) -> mu_core::error::Result<()> {
        self.simulator.validate(key, input).await
    }
    async fn execute(
        &self,
        key: &str,
        input: Value,
        context: Context,
    ) -> mu_core::error::Result<Outcome> {
        self.simulator.execute(key, input, context).await
    }
}

#[tokio::test]
async fn native_extensions_and_definitions_keep_pinned_versions_and_sources() -> anyhow::Result<()>
{
    let fixture = Fixture::new(16).await?;
    let extension = Arc::new(Revision {
        simulator: Simulator::new(),
        version: 1.into(),
    });
    let id = Id::new_v4();
    let first = fixture
        .controller
        .attach(fixture.machine, id, extension.clone())
        .await?;
    let old = first.capabilities["state"].clone();
    let unchanged = fixture.controller.refresh(id).await?;
    assert_eq!(old, unchanged.capabilities["state"]);
    extension.version.store(2, Ordering::SeqCst);
    let revised = fixture.controller.refresh(id).await?;
    assert_eq!(revised.capabilities["state"].version, old.version + 1);
    let pinned = fixture
        .controller
        .submit(
            &agent(),
            Task::Capability {
                definition: old.clone(),
                input: json!({}),
                completion: vec![],
            },
            1000,
        )
        .await?;
    assert_eq!(fixture.result(pinned).await?.state, State::Completed);
    assert!(
        fixture
            .controller
            .definition(&old)
            .await?
            .capability
            .description
            .contains('1')
    );
    let definition: Definition = serde_json::from_value(
        fixture
            .controller
            .call(
                &agent(),
                Request::DefinitionCreate {
                    base: old,
                    name: "learned_state".into(),
                    input_schema: json!({"type":"object","additionalProperties":false}),
                    arguments: BTreeMap::new(),
                    evidence: vec![Evidence {
                        source: "example manual".into(),
                        artifact: None,
                        note: "read-only protocol binding".into(),
                    }],
                },
            )
            .await?,
    )?;
    let tested = fixture
        .controller
        .submit(
            &agent(),
            Task::Capability {
                definition: definition.reference.clone(),
                input: json!({}),
                completion: vec![],
            },
            1000,
        )
        .await?;
    let tested = fixture.result(tested).await?;
    let published = fixture
        .controller
        .call(
            &agent(),
            Request::DefinitionPublish {
                reference: definition.reference,
                test_operation: tested.id,
            },
        )
        .await?;
    assert_eq!(published["capability"]["origin"], "inferred");
    assert_eq!(
        published["capability"]["evidence"][0]["source"],
        "example manual"
    );
    assert_eq!(published["publication"], "published");
    Ok(())
}

#[test]
fn methods_have_complete_schemas_and_reject_unknown_parameters() -> anyhow::Result<()> {
    let methods = mu_core::api::schema(None)?;
    assert!(
        methods["methods"]
            .as_array()
            .is_some_and(|methods| methods.len() > 30)
    );
    let schema = mu_core::api::schema(Some("routine_save"))?;
    assert!(schema["$defs"]["Routine"].is_object());
    assert!(
        serde_json::from_value::<Request>(json!({"method":"machines","params":{"unknown":true}}))
            .is_err()
    );
    Ok(())
}

fn evidence(note: &str) -> Evidence {
    Evidence {
        source: "independent test observation".into(),
        artifact: None,
        note: note.into(),
    }
}

fn condition(machine: Id, topic: &str, value: Value) -> Condition {
    Condition {
        machine,
        topic: topic.into(),
        pointer: "/value".into(),
        comparison: Comparison::Eq,
        value,
        max_age_ms: 60000,
        after: None,
    }
}

async fn sample(
    controller: &Controller,
    machine: Id,
    topic: &str,
    captured_at: u64,
    value: Value,
) -> anyhow::Result<()> {
    controller
        .observations()
        .publish(Observation {
            sequence: 0,
            machine,
            topic: topic.into(),
            captured_at,
            received_at: 0,
            frame: None,
            calibration: None,
            value: json!({"value":value}),
            critical: false,
        })
        .await?;
    Ok(())
}

#[tokio::test]
async fn completion_requires_new_observations_and_retains_the_condition_and_evidence()
-> anyhow::Result<()> {
    let fixture = Fixture::new(8).await?;
    sample(
        &fixture.controller,
        fixture.machine,
        "ready",
        now() - 1000,
        json!(true),
    )
    .await?;
    let condition = condition(fixture.machine, "ready", json!(true));
    // Verification waits out this deadline, which first has to cover the durable writes that
    // precede dispatch. Those took more than 100 ms on a Windows runner.
    let operation = fixture
        .controller
        .submit(
            &agent(),
            Task::Capability {
                definition: fixture.definition("state"),
                input: json!({}),
                completion: vec![condition.clone()],
            },
            2000,
        )
        .await?;
    let acknowledged = fixture.controller.wait(operation.id, WAIT_BOUND_MS).await?;
    assert_eq!(acknowledged.state, State::Acknowledged);
    assert!(
        acknowledged
            .error
            .as_ref()
            .is_some_and(|error| error.contains("verification"))
    );
    assert_eq!(fixture.simulator.dispatches.load(Ordering::SeqCst), 1);
    sample(
        &fixture.controller,
        fixture.machine,
        "ready",
        now(),
        json!(true),
    )
    .await?;
    let complete: Operation = serde_json::from_value(
        fixture
            .controller
            .call(
                &agent(),
                Request::OperationVerify {
                    id: operation.id,
                    conditions: vec![condition],
                    timeout_ms: 1000,
                },
            )
            .await?,
    )?;
    assert_eq!(complete.state, State::Completed);
    let artifact = complete
        .evidence
        .last()
        .and_then(|item| item.artifact)
        .ok_or_else(|| anyhow::anyhow!("missing completion evidence"))?;
    let (_, bytes) = fixture.controller.store().artifact_bytes(artifact).await?;
    let recorded: Value = serde_json::from_slice(&bytes)?;
    assert_eq!(recorded[0]["condition"]["topic"], "ready");
    assert_eq!(
        recorded[0]["observations"]["observations"][0]["value"]["value"],
        true
    );
    assert!(recorded[0]["condition"]["after"].as_u64() >= complete.dispatched_at);
    assert_eq!(fixture.simulator.dispatches.load(Ordering::SeqCst), 1);
    Ok(())
}

#[tokio::test]
async fn restarted_parent_preserves_all_claims_until_its_uncertain_child_is_reconciled()
-> anyhow::Result<()> {
    let fixture = Fixture::new(8).await?;
    fixture.allow(&["move"]).await?;
    fixture
        .simulator
        .disconnect_after
        .store(true, Ordering::SeqCst);
    let mut child = fixture
        .result(fixture.invoke("move", json!({"x":7,"y":0})).await?)
        .await?;
    let second = fixture.controller.machine("gripper".into(), None).await?;
    let mut parent = child.clone();
    parent.id = Id::from_u128(1);
    parent.root = parent.id;
    parent.parent = None;
    parent.state = State::Queued;
    parent.dispatched = false;
    parent.dispatched_at = None;
    parent.machines.push(second.id);
    parent.task = Task::Code {
        session: Id::new_v4(),
        code: "unreplayed parent".into(),
        write_machines: parent.machines.clone(),
    };
    child.root = parent.id;
    child.parent = Some(parent.id);
    fixture
        .controller
        .store()
        .operation(&parent, "interrupted_before_parent_checkpoint")
        .await?;
    fixture
        .controller
        .store()
        .operation(&child, "child_dispatched")
        .await?;
    fixture.controller.shutdown().await?;
    let recovered = Controller::open(fixture.directory.path(), None, vec![], 8, 3).await?;
    assert_eq!(
        recovered
            .store()
            .get::<Operation>(&parent.id.to_string())
            .await?
            .state,
        State::Paused
    );
    assert!(
        recovered
            .store()
            .claim(&[fixture.machine], parent.id)
            .await?
    );
    assert!(
        !recovered
            .store()
            .claim_action(&[fixture.machine], Id::new_v4())
            .await?
    );
    assert!(!recovered.store().claim(&[second.id], Id::new_v4()).await?);
    let premature: Operation = serde_json::from_value(
        recovered
            .call(
                &operator(),
                Request::Resolve {
                    id: parent.id,
                    state: State::Completed,
                    evidence: vec![evidence("parent process exited")],
                },
            )
            .await?,
    )?;
    assert_eq!(premature.state, State::Paused);
    recovered
        .call(
            &operator(),
            Request::Resolve {
                id: child.id,
                state: State::Completed,
                evidence: vec![evidence("position is 7,0")],
            },
        )
        .await?;
    assert!(!recovered.store().claim(&[second.id], Id::new_v4()).await?);
    recovered
        .call(
            &operator(),
            Request::Resolve {
                id: parent.id,
                state: State::Completed,
                evidence: vec![evidence("all child outcomes checked")],
            },
        )
        .await?;
    assert!(recovered.store().claim(&[second.id], Id::new_v4()).await?);
    assert_eq!(fixture.simulator.dispatches.load(Ordering::SeqCst), 1);
    Ok(())
}

struct DelayedHook {
    entered: Arc<tokio::sync::Notify>,
    release: Arc<tokio::sync::Notify>,
}
#[async_trait::async_trait]
impl Hook for DelayedHook {
    async fn before(&self, _: &Operation) -> mu_core::error::Result<()> {
        self.entered.notify_one();
        self.release.notified().await;
        Ok(())
    }
}

#[tokio::test]
async fn cancellation_and_expired_deadlines_after_hooks_do_not_reach_the_connector()
-> anyhow::Result<()> {
    let directory = tempfile::tempdir()?;
    let entered = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let controller = Controller::open(
        directory.path(),
        None,
        vec![Arc::new(DelayedHook {
            entered: entered.clone(),
            release: release.clone(),
        })],
        8,
        3,
    )
    .await?;
    let machine = controller.machine("hook test".into(), None).await?;
    let simulator = Arc::new(Simulator::new());
    let connection = controller
        .attach(machine.id, Id::new_v4(), simulator.clone())
        .await?;
    let task = || Task::Capability {
        definition: connection.capabilities["state"].clone(),
        input: json!({}),
        completion: vec![],
    };
    let cancelled = controller.submit(&agent(), task(), WAIT_BOUND_MS).await?.id;
    tokio::time::timeout(WAIT_BOUND, entered.notified()).await?;
    let cancel_controller = controller.clone();
    let cancellation = tokio::spawn(async move { cancel_controller.cancel(cancelled).await });
    // The hook holds the operation until the cancellation is recorded, so the release
    // cannot run before the cancel request.
    event_recorded(&controller, cancelled, "cancellation_requested").await?;
    release.notify_one();
    assert_eq!(cancellation.await??.state, State::Cancelled);
    let operation = controller.submit(&agent(), task(), 1000).await?;
    tokio::time::timeout(WAIT_BOUND, entered.notified()).await?;
    // The hook holds the operation until its deadline has passed. A 30 ms deadline expired
    // before the hook on slow storage, and the test waited for the hook without a bound.
    tokio::time::sleep(Duration::from_millis(
        operation.deadline.saturating_sub(now()) + 20,
    ))
    .await;
    release.notify_one();
    assert_eq!(
        controller.wait(operation.id, WAIT_BOUND_MS).await?.state,
        State::Failed
    );
    assert_eq!(simulator.dispatches.load(Ordering::SeqCst), 0);
    Ok(())
}

struct FailingAfter;
#[async_trait::async_trait]
impl Hook for FailingAfter {
    async fn after(&self, _: &Operation) -> mu_core::error::Result<()> {
        Err(Error::Backend("result processor failed".into()))
    }
}

#[tokio::test]
async fn result_hook_failure_does_not_change_an_observed_outcome() -> anyhow::Result<()> {
    let directory = tempfile::tempdir()?;
    let controller =
        Controller::open(directory.path(), None, vec![Arc::new(FailingAfter)], 8, 3).await?;
    let machine = controller.machine("hook test".into(), None).await?;
    let connection = controller
        .attach(machine.id, Id::new_v4(), Arc::new(Simulator::new()))
        .await?;
    let operation = controller
        .submit(
            &agent(),
            Task::Capability {
                definition: connection.capabilities["state"].clone(),
                input: json!({}),
                completion: vec![],
            },
            1000,
        )
        .await?;
    assert_eq!(
        controller.wait(operation.id, WAIT_BOUND_MS).await?.state,
        State::Completed
    );
    event_recorded(&controller, operation.id, "result_hook_failed").await?;
    assert_eq!(
        controller
            .store()
            .get::<Operation>(&operation.id.to_string())
            .await?
            .state,
        State::Completed
    );
    Ok(())
}

struct PanicBackend;

struct SlowExecutionPolicy;

#[async_trait::async_trait]
impl Hook for SlowExecutionPolicy {
    async fn policy(
        &self,
        _: &Principal,
        operation: &Operation,
    ) -> mu_core::error::Result<PolicyDecision> {
        if operation.state == State::Running {
            tokio::time::sleep(Duration::from_millis(80)).await;
        }
        Ok(PolicyDecision::Abstain)
    }
}

#[tokio::test]
async fn slow_authorization_cannot_dispatch_code_after_its_deadline() -> anyhow::Result<()> {
    let directory = tempfile::tempdir()?;
    let controller = Controller::open(
        directory.path(),
        Some(Arc::new(PanicBackend)),
        vec![Arc::new(SlowExecutionPolicy)],
        8,
        3,
    )
    .await?;
    let session: Session =
        serde_json::from_value(controller.call(&agent(), Request::SessionCreate {}).await?)?;
    let operation = controller
        .submit(
            &agent(),
            Task::Code {
                session: session.id,
                code: "must not execute".into(),
                write_machines: vec![],
            },
            60,
        )
        .await?;
    let outcome = controller.wait(operation.id, WAIT_BOUND_MS).await?;
    assert_eq!(outcome.state, State::Failed);
    assert!(!outcome.dispatched);
    assert!(
        outcome
            .error
            .is_some_and(|error| error.contains("before dispatch"))
    );
    controller.shutdown().await?;
    Ok(())
}
#[async_trait::async_trait]
impl ExecutionBackend for PanicBackend {
    fn name(&self) -> &str {
        "panic fixture"
    }
    async fn create(&self, session: Id, _: &str) -> mu_core::error::Result<String> {
        Ok(session.to_string())
    }
    async fn execute(&self, _: &str, _: &str, _: Context) -> mu_core::error::Result<KernelOutput> {
        panic!("injected worker extension panic")
    }
    async fn interrupt(&self, _: &str) -> mu_core::error::Result<()> {
        Ok(())
    }
    async fn close(&self, _: &str) -> mu_core::error::Result<()> {
        Ok(())
    }
}

#[tokio::test]
async fn worker_extension_panic_marks_the_session_lost_without_stopping_the_controller()
-> anyhow::Result<()> {
    let directory = tempfile::tempdir()?;
    let controller =
        Controller::open(directory.path(), Some(Arc::new(PanicBackend)), vec![], 8, 3).await?;
    let session: Session =
        serde_json::from_value(controller.call(&agent(), Request::SessionCreate {}).await?)?;
    let operation = controller
        .submit(
            &agent(),
            Task::Code {
                session: session.id,
                code: "panic".into(),
                write_machines: vec![],
            },
            1000,
        )
        .await?;
    assert_eq!(
        controller.wait(operation.id, WAIT_BOUND_MS).await?.state,
        State::Unknown
    );
    assert_eq!(
        controller
            .store()
            .get::<Session>(&session.id.to_string())
            .await?
            .state,
        SessionState::Lost
    );
    let worker = Principal {
        session: Some(session.id),
        ..agent()
    };
    let machine = controller
        .machine("controller survives".into(), None)
        .await?;
    let connector = controller
        .attach(machine.id, Id::new_v4(), Arc::new(Simulator::new()))
        .await?;
    assert!(matches!(
        controller
            .submit(
                &worker,
                Task::Capability {
                    definition: connector.capabilities["state"].clone(),
                    input: json!({}),
                    completion: vec![]
                },
                1000
            )
            .await,
        Err(Error::Denied(_))
    ));
    let next = controller
        .submit(
            &agent(),
            Task::Capability {
                definition: connector.capabilities["state"].clone(),
                input: json!({}),
                completion: vec![],
            },
            1000,
        )
        .await?;
    assert_eq!(next.parent, None);
    assert_eq!(
        controller.wait(next.id, WAIT_BOUND_MS).await?.state,
        State::Completed
    );
    Ok(())
}

#[tokio::test]
async fn declarative_publication_notifies_once_and_revisions_do_not_mutate_running_definitions()
-> anyhow::Result<()> {
    let fixture = Fixture::new(8).await?;
    let mut changes = fixture.controller.catalog_changes();
    fixture.controller.refresh(fixture.connection.id).await?;
    assert!(!changes.has_changed()?);
    let definition: Definition = serde_json::from_value(
        fixture
            .controller
            .call(
                &agent(),
                Request::DefinitionCreate {
                    base: fixture.definition("state"),
                    name: "learned_read".into(),
                    input_schema: json!({"type":"object","additionalProperties":false}),
                    arguments: BTreeMap::new(),
                    evidence: vec![evidence("manual documents this read")],
                },
            )
            .await?,
    )?;
    assert!(!changes.has_changed()?);
    let test = fixture
        .controller
        .submit(
            &agent(),
            Task::Capability {
                definition: definition.reference.clone(),
                input: json!({}),
                completion: vec![],
            },
            1000,
        )
        .await?;
    let test = fixture.result(test).await?;
    let publish = Request::DefinitionPublish {
        reference: definition.reference.clone(),
        test_operation: test.id,
    };
    fixture.controller.call(&agent(), publish.clone()).await?;
    assert!(changes.has_changed()?);
    changes.borrow_and_update();
    let first_events = fixture
        .controller
        .store()
        .events(None, 0, 1000)
        .await?
        .len();
    fixture.controller.call(&agent(), publish).await?;
    assert!(!changes.has_changed()?);
    assert_eq!(
        first_events,
        fixture
            .controller
            .store()
            .events(None, 0, 1000)
            .await?
            .len()
    );
    for expected in [2, 3] {
        let revision: Definition = serde_json::from_value(fixture.controller.call(&agent(), Request::DefinitionRevise { reference: definition.reference.clone(), input_schema: json!({"type":"object","properties":{"tag":{"type":"string"}}}), arguments: BTreeMap::new(), evidence: vec![evidence("extended inputs")] }).await?)?;
        assert_eq!(revision.reference.version, expected);
    }
    assert_eq!(
        fixture
            .controller
            .definition(&definition.reference)
            .await?
            .capability
            .input_schema,
        definition.capability.input_schema
    );
    assert!(!changes.has_changed()?);
    Ok(())
}

struct CompleteBackend;
#[async_trait::async_trait]
impl ExecutionBackend for CompleteBackend {
    fn name(&self) -> &str {
        "deterministic routine fixture"
    }
    async fn create(&self, session: Id, _: &str) -> mu_core::error::Result<String> {
        Ok(session.to_string())
    }
    async fn execute(&self, _: &str, _: &str, _: Context) -> mu_core::error::Result<KernelOutput> {
        Ok(KernelOutput {
            result: Some(json!({"completed":true})),
            ..KernelOutput::default()
        })
    }
    async fn interrupt(&self, _: &str) -> mu_core::error::Result<()> {
        Ok(())
    }
    async fn close(&self, _: &str) -> mu_core::error::Result<()> {
        Ok(())
    }
}

#[tokio::test]
async fn publishing_and_rolling_back_a_routine_changes_its_current_version_without_rewriting_history()
-> anyhow::Result<()> {
    let directory = tempfile::tempdir()?;
    let controller = Controller::open(
        directory.path(),
        Some(Arc::new(CompleteBackend)),
        vec![],
        8,
        3,
    )
    .await?;
    let mut changes = controller.catalog_changes();
    let id = Id::new_v4();
    let mut tests = vec![];
    for version in [1, 2] {
        let routine = Routine {
            reference: Version { id, version },
            name: "routine fixture".into(),
            source: "def run(mu, inputs): return {'completed': True}".into(),
            input_schema: json!({"type":"object"}),
            output_schema: json!({"type":"object","required":["completed"]}),
            requirements: vec![],
            write_machines: vec![],
            preconditions: vec![],
            completion: vec![],
            calibrations: vec![],
            publication: Publication::Draft,
            evidence: vec![],
        };
        controller
            .call(
                &agent(),
                Request::RoutineSave {
                    routine: routine.clone(),
                },
            )
            .await?;
        assert!(!changes.has_changed()?);
        let tested: Operation = serde_json::from_value(
            controller
                .call(
                    &agent(),
                    Request::RoutineTest {
                        reference: routine.reference.clone(),
                        input: json!({}),
                        session: None,
                        timeout_ms: 1000,
                    },
                )
                .await?,
        )?;
        assert_eq!(
            controller.wait(tested.id, WAIT_BOUND_MS).await?.state,
            State::Completed
        );
        let request = Request::RoutinePublish {
            reference: routine.reference,
            test_operation: tested.id,
        };
        controller.call(&agent(), request.clone()).await?;
        assert!(changes.has_changed()?);
        changes.borrow_and_update();
        let published = controller.call(&agent(), request).await?;
        assert!(!changes.has_changed()?);
        assert_eq!(published["evidence"].as_array().map(Vec::len), Some(1));
        let current = controller
            .call(&agent(), Request::RoutineCurrent { id })
            .await?;
        assert_eq!(current["reference"]["version"], version);
        tests.push(tested.id);
    }
    let rollback = Request::RoutineRollback {
        reference: Version { id, version: 1 },
    };
    controller.call(&agent(), rollback.clone()).await?;
    assert!(changes.has_changed()?);
    changes.borrow_and_update();
    controller.call(&agent(), rollback).await?;
    assert!(!changes.has_changed()?);
    assert_eq!(
        controller
            .call(&agent(), Request::RoutineCurrent { id })
            .await?["reference"]["version"],
        1
    );
    let previous = controller
        .store()
        .get::<Operation>(&tests[1].to_string())
        .await?;
    assert!(matches!(previous.task, Task::Routine { routine, .. } if routine.version == 2));
    Ok(())
}

struct ChangingContract {
    simulator: Simulator,
    revision: std::sync::atomic::AtomicU32,
    partial: std::sync::atomic::AtomicBool,
}
#[async_trait::async_trait]
impl Connector for ChangingContract {
    fn kind(&self) -> &str {
        "extensible native protocol"
    }
    async fn discover(&self) -> mu_core::error::Result<Report> {
        let mut report = self.simulator.discover().await?;
        let revision = self.revision.load(Ordering::SeqCst);
        if revision > 0 {
            for capability in &mut report.capabilities {
                if capability.key == "move" {
                    capability.input_schema["properties"]["x"]["maximum"] = json!(10);
                }
                if capability.key == "unclassified" {
                    capability.description = format!("unclassified firmware command {revision}");
                }
            }
        }
        Ok(report)
    }
    async fn enumerate(&self) -> mu_core::error::Result<DiscoveryReport> {
        let partial = self.partial.load(Ordering::SeqCst);
        let mut report = self.discover().await?;
        if partial {
            report
                .capabilities
                .retain(|capability| capability.key != "state");
        }
        Ok(DiscoveryReport {
            report,
            complete: !partial,
            limitations: if partial {
                vec!["identity read did not enumerate all capabilities".into()]
            } else {
                vec![]
            },
        })
    }
    async fn validate(&self, key: &str, input: &Value) -> mu_core::error::Result<()> {
        self.simulator.validate(key, input).await
    }
    async fn execute(
        &self,
        key: &str,
        input: Value,
        context: Context,
    ) -> mu_core::error::Result<Outcome> {
        self.simulator.execute(key, input, context).await
    }
}

#[tokio::test]
async fn classifications_require_the_same_report_and_current_absolute_limits_apply_to_old_definitions()
-> anyhow::Result<()> {
    let fixture = Fixture::new(8).await?;
    let extension = Arc::new(ChangingContract {
        simulator: Simulator::new(),
        revision: 0.into(),
        partial: false.into(),
    });
    let connection = fixture
        .controller
        .attach(fixture.machine, Id::new_v4(), extension.clone())
        .await?;
    let classified: Definition = serde_json::from_value(
        fixture
            .controller
            .call(
                &operator(),
                Request::DefinitionClassify {
                    reference: connection.capabilities["unclassified"].clone(),
                    effect: Effect::Observe,
                    evidence: vec![evidence("protocol documentation identifies a read")],
                },
            )
            .await?,
    )?;
    let mut changes = fixture.controller.catalog_changes();
    let unchanged = fixture.controller.refresh(connection.id).await?;
    assert_eq!(unchanged.capabilities["unclassified"], classified.reference);
    assert!(!changes.has_changed()?);
    extension.revision.store(1, Ordering::SeqCst);
    let revised = fixture.controller.refresh(connection.id).await?;
    assert!(changes.has_changed()?);
    changes.borrow_and_update();
    let current = fixture
        .controller
        .definition(&revised.capabilities["unclassified"])
        .await?;
    assert_eq!(current.capability.effect, Effect::Unknown);
    assert_eq!(classified.capability.origin, current.capability.origin);
    assert!(matches!(
        fixture
            .controller
            .submit(
                &agent(),
                Task::Capability {
                    definition: connection.capabilities["move"].clone(),
                    input: json!({"x":11,"y":0}),
                    completion: vec![]
                },
                1000
            )
            .await,
        Err(Error::Invalid(_))
    ));
    assert!(matches!(
        fixture
            .controller
            .submit(
                &agent(),
                Task::Capability {
                    definition: classified.reference,
                    input: json!({}),
                    completion: vec![]
                },
                1000
            )
            .await,
        Err(Error::Unavailable(_))
    ));
    assert_eq!(extension.simulator.dispatches.load(Ordering::SeqCst), 0);
    Ok(())
}

#[tokio::test]
async fn partial_discovery_retains_known_capabilities_and_records_its_explicit_stages()
-> anyhow::Result<()> {
    let fixture = Fixture::new(8).await?;
    let extension = Arc::new(ChangingContract {
        simulator: Simulator::new(),
        revision: 0.into(),
        partial: false.into(),
    });
    let connection = fixture
        .controller
        .attach(fixture.machine, Id::new_v4(), extension.clone())
        .await?;
    extension.partial.store(true, Ordering::SeqCst);
    let partial = fixture.controller.refresh(connection.id).await?;
    assert_eq!(
        partial.capabilities["state"],
        connection.capabilities["state"]
    );
    let events = fixture.controller.store().events(None, 0, 1000).await?;
    let stages: Vec<_> = events
        .iter()
        .filter(|event| {
            event.kind == "discovery_stage" && event.data["connector"] == connection.id.to_string()
        })
        .filter_map(|event| event.data["stage"].as_str())
        .collect();
    assert_eq!(
        stages,
        [
            "attachment",
            "identification",
            "enumeration",
            "enrichment",
            "attachment",
            "identification",
            "enumeration",
            "enrichment"
        ]
    );
    assert!(
        events.iter().any(|event| event.kind == "discovery_report"
            && event.data["discovery"]["complete"] == false)
    );
    Ok(())
}

struct RestartingWatch {
    simulator: Simulator,
    starts: std::sync::atomic::AtomicUsize,
}
#[async_trait::async_trait]
impl Connector for RestartingWatch {
    fn kind(&self) -> &str {
        "watch restart fixture"
    }
    async fn discover(&self) -> mu_core::error::Result<Report> {
        self.simulator.discover().await
    }
    async fn validate(&self, key: &str, input: &Value) -> mu_core::error::Result<()> {
        self.simulator.validate(key, input).await
    }
    async fn execute(
        &self,
        key: &str,
        input: Value,
        context: Context,
    ) -> mu_core::error::Result<Outcome> {
        self.simulator.execute(key, input, context).await
    }
    async fn watch(
        &self,
        _: Id,
        _: mu_core::observation::Observations,
        cancel: tokio_util::sync::CancellationToken,
    ) -> mu_core::error::Result<()> {
        if self.starts.fetch_add(1, Ordering::SeqCst) == 0 {
            return Err(Error::Unavailable("injected transport loss".into()));
        }
        cancel.cancelled().await;
        Ok(())
    }
}

/// Keeps a failed watcher's task alive after its connection is already reported unavailable.
struct SlowFailureReport;
#[async_trait::async_trait]
impl Hook for SlowFailureReport {
    async fn connection(&self, connection: &Connection) -> mu_core::error::Result<()> {
        if !connection.available {
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
        Ok(())
    }
}

#[tokio::test]
async fn rediscovery_restarts_failed_observation_streams_without_duplicate_watchers()
-> anyhow::Result<()> {
    let directory = tempfile::tempdir()?;
    let controller = Controller::open(
        directory.path(),
        None,
        vec![Arc::new(SlowFailureReport)],
        8,
        3,
    )
    .await?;
    let machine = controller.machine("watch restart".into(), None).await?;
    let connector = Arc::new(RestartingWatch {
        simulator: Simulator::new(),
        starts: 0.into(),
    });
    let connection = controller
        .attach(machine.id, Id::new_v4(), connector.clone())
        .await?;
    tokio::time::timeout(WAIT_BOUND, async {
        loop {
            if !controller
                .store()
                .get::<Connection>(&connection.id.to_string())
                .await?
                .available
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        Ok::<_, Error>(())
    })
    .await??;
    controller.refresh(connection.id).await?;
    tokio::time::timeout(WAIT_BOUND, async {
        while connector.starts.load(Ordering::SeqCst) != 2 {
            tokio::task::yield_now().await;
        }
    })
    .await?;
    controller.refresh(connection.id).await?;
    controller.refresh(connection.id).await?;
    assert_eq!(connector.starts.load(Ordering::SeqCst), 2);
    Ok(())
}

#[tokio::test]
async fn cancellation_settles_the_approval_record_and_never_dispatches() -> anyhow::Result<()> {
    let fixture = Fixture::new(8).await?;
    let operation = fixture.invoke("move", json!({"x":1,"y":0})).await?;
    let cancel: Operation = serde_json::from_value(
        fixture
            .controller
            .call(&agent(), Request::Cancel { id: operation.id })
            .await?,
    )?;
    assert_eq!(cancel.state, State::Cancelled);
    assert_eq!(
        fixture
            .controller
            .store()
            .get::<Approval>(&operation.id.to_string())
            .await?
            .approved,
        Some(false)
    );
    assert!(matches!(
        fixture
            .controller
            .call(
                &operator(),
                Request::Approve {
                    id: operation.id,
                    allow: true,
                    reason: "late approval".into()
                }
            )
            .await,
        Err(Error::Conflict(_))
    ));
    assert_eq!(fixture.simulator.dispatches.load(Ordering::SeqCst), 0);
    let events = fixture
        .controller
        .store()
        .events(Some(operation.id), 0, 100)
        .await?;
    assert!(events.iter().any(|event| event.kind == "approval.created"));
    assert!(events.iter().any(|event| event.kind == "approval.decided"));
    Ok(())
}

#[tokio::test]
async fn streamed_artifacts_preserve_bytes_and_detect_changed_evidence() -> anyhow::Result<()> {
    let fixture = Fixture::new(8).await?;
    let source = fixture.directory.path().join("device-log.bin");
    let bytes: Vec<_> = (0..200_000).map(|index| (index % 251) as u8).collect();
    tokio::fs::write(&source, &bytes).await?;
    let artifact = fixture
        .controller
        .store()
        .artifact_file(
            &source,
            "application/octet-stream".into(),
            None,
            vec![],
            json!({"kind":"device_log"}),
        )
        .await?;
    let (saved, path) = fixture
        .controller
        .store()
        .artifact_path(artifact.id)
        .await?;
    assert_eq!(saved.size, bytes.len());
    assert_eq!(tokio::fs::read(&path).await?, bytes);
    tokio::fs::write(&path, b"changed evidence").await?;
    assert!(matches!(
        fixture.controller.store().artifact_path(artifact.id).await,
        Err(Error::Invalid(_))
    ));
    Ok(())
}

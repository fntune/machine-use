use std::{
    collections::{BTreeMap, BTreeSet},
    path::Path,
    sync::Arc,
    time::{Duration, Instant},
};

use base64::Engine;
use futures::FutureExt;
use serde_json::{Value, json};
use tokio::sync::{Mutex, Notify, RwLock, Semaphore};
use tokio_util::sync::CancellationToken;

use crate::{
    api::Request,
    error::{Error, Result},
    interface::*,
    model::*,
    observation::Observations,
    store::Store,
};

struct Prepared {
    definition: Definition,
    input: jsonschema::Validator,
    output: jsonschema::Validator,
}

struct PreparedGrant {
    grant: Grant,
    input: jsonschema::Validator,
}

struct Inner {
    store: Store,
    observations: Observations,
    connectors: RwLock<BTreeMap<Id, SharedConnector>>,
    definitions: RwLock<BTreeMap<Version, Arc<Prepared>>>,
    grants: RwLock<BTreeMap<Id, PreparedGrant>>,
    backend: Option<Arc<dyn ExecutionBackend>>,
    hooks: Vec<Arc<dyn Hook>>,
    active: Mutex<BTreeMap<Id, CancellationToken>>,
    sessions: Mutex<BTreeMap<Id, Id>>,
    watches: Mutex<BTreeMap<Id, tokio::task::JoinHandle<()>>>,
    changed: Notify,
    queue: Arc<Semaphore>,
    shutdown: CancellationToken,
    catalog: Mutex<()>,
    decisions: Mutex<()>,
    catalog_changed: tokio::sync::watch::Sender<u64>,
}

#[derive(Clone)]
pub struct Controller {
    inner: Arc<Inner>,
}

impl Controller {
    pub async fn open(
        directory: &Path,
        backend: Option<Arc<dyn ExecutionBackend>>,
        hooks: Vec<Arc<dyn Hook>>,
        queue: usize,
        observations: usize,
    ) -> Result<Self> {
        if queue == 0 {
            return Err(Error::Invalid("queue capacity must be positive".into()));
        }
        let store = Store::open(directory).await?;
        let controller = Self {
            inner: Arc::new(Inner {
                observations: Observations::new(store.clone(), observations).await?,
                store,
                connectors: RwLock::default(),
                definitions: RwLock::default(),
                grants: RwLock::default(),
                backend,
                hooks,
                active: Mutex::default(),
                sessions: Mutex::default(),
                watches: Mutex::default(),
                changed: Notify::new(),
                queue: Arc::new(Semaphore::new(queue)),
                shutdown: CancellationToken::new(),
                catalog: Mutex::new(()),
                decisions: Mutex::new(()),
                catalog_changed: tokio::sync::watch::channel(0).0,
            }),
        };
        for definition in controller.store().all::<Definition>().await? {
            controller.cache(definition).await?;
        }
        for grant in controller.store().all::<Grant>().await? {
            controller.inner.grants.write().await.insert(
                grant.id,
                PreparedGrant {
                    input: compile(&grant.input_schema)?,
                    grant,
                },
            );
        }
        for mut connection in controller.store().all::<Connection>().await? {
            connection.available = false;
            connection.reason = Some("controller restarted; connector not attached".into());
            controller.store().save(&connection).await?;
        }
        for mut session in controller.store().all::<Session>().await? {
            if session.state != SessionState::Closed {
                session.state = SessionState::Lost;
                controller.store().save(&session).await?;
            }
        }
        let mut operations = controller.store().all::<Operation>().await?;
        for operation in &mut operations {
            if matches!(operation.state, State::Running | State::Queued) {
                operation.state = if operation.dispatched {
                    State::Unknown
                } else {
                    State::Cancelled
                };
                operation.error = Some("controller restarted; execution is not replayed".into());
                operation.updated_at = now();
                controller.store().operation(operation, "recovered").await?;
            }
        }
        // Reconcile the entire family before releasing any ownership. Record order does not
        // determine whether a dispatched child still prevents conflicting writes.
        let unresolved_roots: BTreeSet<_> = operations
            .iter()
            .filter(|operation| unresolved(&operation.state) && operation.dispatched)
            .map(|operation| operation.root)
            .collect();
        for operation in &mut operations {
            if operation.id == operation.root
                && unresolved_roots.contains(&operation.id)
                && !unresolved(&operation.state)
            {
                operation.state = State::Paused;
                operation.error =
                    Some("a dispatched child requires reconciliation after restart".into());
                operation.updated_at = now();
                controller
                    .store()
                    .operation(operation, "family_recovered")
                    .await?;
            }
        }
        controller.store().recover_ownership(&operations).await?;
        Ok(controller)
    }

    pub fn store(&self) -> &Store {
        &self.inner.store
    }
    pub fn observations(&self) -> &Observations {
        &self.inner.observations
    }

    pub fn catalog_changes(&self) -> tokio::sync::watch::Receiver<u64> {
        self.inner.catalog_changed.subscribe()
    }
    pub fn cancellation(&self) -> CancellationToken {
        self.inner.shutdown.child_token()
    }
    fn catalog_updated(&self) {
        self.inner
            .catalog_changed
            .send_modify(|revision| *revision += 1);
    }

    async fn publish_head(&self, reference: Version) -> Result<()> {
        let changed = match self.store().get::<Head>(&reference.id.to_string()).await {
            Ok(head) => head.reference != reference,
            Err(Error::NotFound(_)) => true,
            Err(error) => return Err(error),
        };
        if changed {
            self.store()
                .save(&Head {
                    id: reference.id,
                    reference,
                })
                .await?;
            self.catalog_updated();
        }
        Ok(())
    }

    pub async fn shutdown(&self) -> Result<()> {
        self.inner.shutdown.cancel();
        for token in self.inner.active.lock().await.values() {
            token.cancel();
        }
        if let Some(backend) = &self.inner.backend {
            for mut session in self.store().all::<Session>().await? {
                if matches!(session.state, SessionState::Ready | SessionState::Busy) {
                    if let Err(error) = backend.close(&session.kernel).await {
                        tracing::warn!(%error, "kernel shutdown failed");
                    }
                    session.state = SessionState::Lost;
                    self.store().save(&session).await?;
                }
            }
        }
        Ok(())
    }

    pub async fn machine(&self, name: String, id: Option<Id>) -> Result<Machine> {
        if name.trim().is_empty() {
            return Err(Error::Invalid("machine name is required".into()));
        }
        let machine = Machine {
            id: id.unwrap_or_else(Id::new_v4),
            name,
            connectors: vec![],
            created_at: now(),
        };
        self.store().insert(&machine).await?;
        Ok(machine)
    }

    pub async fn attach(
        &self,
        machine: Id,
        id: Id,
        connector: SharedConnector,
    ) -> Result<Connection> {
        let mut machine_record = self.store().get::<Machine>(&machine.to_string()).await?;
        let connection = match self.store().get::<Connection>(&id.to_string()).await {
            Ok(existing) if existing.machine != machine => {
                return Err(Error::Conflict(
                    "connector belongs to another machine".into(),
                ));
            }
            Ok(existing) => existing,
            Err(Error::NotFound(_)) => Connection {
                id,
                machine,
                kind: connector.kind().into(),
                identity: BTreeMap::new(),
                compatibility: String::new(),
                available: false,
                reason: None,
                capabilities: BTreeMap::new(),
            },
            Err(error) => return Err(error),
        };
        self.store().save(&connection).await?;
        if !machine_record.connectors.contains(&id) {
            machine_record.connectors.push(id);
            self.store().save(&machine_record).await?;
        }
        self.inner
            .connectors
            .write()
            .await
            .insert(id, connector.clone());
        if let Some(watch) = self.inner.watches.lock().await.remove(&id) {
            watch.abort();
        }
        self.refresh(id).await
    }

    async fn start_watch(&self, machine: Id, id: Id) -> Result<()> {
        let mut watches = self.inner.watches.lock().await;
        if watches.get(&id).is_some_and(|watch| !watch.is_finished()) {
            return Ok(());
        }
        let connector = self.connector(id).await?;
        let watch_controller = self.clone();
        let cancel = self.inner.shutdown.child_token();
        watches.insert(
            id,
            tokio::spawn(async move {
                let Err(error) = connector
                    .watch(machine, watch_controller.observations().clone(), cancel)
                    .await
                else {
                    return;
                };
                // Leave the registry before the failure becomes visible, so a refresh that sees
                // it restarts the stream. The catalog lock keeps a refresh from interleaving.
                let _catalog = watch_controller.inner.catalog.lock().await;
                let mut watches = watch_controller.inner.watches.lock().await;
                if watches
                    .get(&id)
                    .is_some_and(|watch| watch.id() == tokio::task::id())
                {
                    watches.remove(&id);
                }
                drop(watches);
                if let Err(storage_error) =
                    watch_controller.unavailable(id, error.to_string()).await
                {
                    tracing::error!(%storage_error, "cannot record connection failure");
                }
            }),
        );
        Ok(())
    }

    pub async fn refresh(&self, id: Id) -> Result<Connection> {
        let _catalog = self.inner.catalog.lock().await;
        let connector = self.connector(id).await?;
        let mut connection = self.store().get::<Connection>(&id.to_string()).await?;
        let discovery = match self
            .discover_stages(connection.machine, id, &connector)
            .await
        {
            Ok(report) => report,
            Err(error) => {
                self.unavailable(id, error.to_string()).await?;
                return Err(error);
            }
        };
        let report = discovery.report;
        for hook in &self.inner.hooks {
            hook.discovery(connection.machine, &report).await?;
        }
        let before = serde_json::to_value(&connection)?;
        let previous_contract = (
            connection.capabilities.clone(),
            connection.compatibility.clone(),
            connection.available,
        );
        let mut keys = BTreeSet::new();
        for mut capability in report.capabilities {
            if capability.key.is_empty() || !keys.insert(capability.key.clone()) {
                return Err(Error::Invalid(
                    "connector capability keys must be nonempty and unique".into(),
                ));
            }
            let current = match connection.capabilities.get(&capability.key) {
                Some(reference) => Some(self.definition(reference).await?),
                None => None,
            };
            if let Some(current) = &current {
                match self
                    .store()
                    .get::<Classification>(&current.reference.id.to_string())
                    .await
                {
                    Ok(classification)
                        if classification.reported == capability
                            && classification.compatibility == report.compatibility =>
                    {
                        capability.effect = classification.effect;
                        capability.evidence.extend(classification.evidence);
                    }
                    Ok(_) | Err(Error::NotFound(_)) => {}
                    Err(error) => return Err(error),
                }
            }
            if current.as_ref().is_some_and(|old| {
                old.capability == capability && old.compatibility == report.compatibility
            }) {
                continue;
            }
            let reference = current.map_or(
                Version {
                    id: Id::new_v4(),
                    version: 1,
                },
                |old| Version {
                    id: old.reference.id,
                    version: old.reference.version + 1,
                },
            );
            let definition = Definition {
                reference: reference.clone(),
                machine: connection.machine,
                connector: id,
                compatibility: report.compatibility.clone(),
                capability,
                binding: None,
                publication: Publication::Published,
            };
            self.cache(definition.clone()).await?;
            self.store().insert(&definition).await?;
            self.store()
                .save(&Head {
                    id: reference.id,
                    reference: reference.clone(),
                })
                .await?;
            connection
                .capabilities
                .insert(definition.capability.key, reference);
        }
        if discovery.complete {
            connection.capabilities.retain(|key, _| keys.contains(key));
        }
        connection.identity = report.identity;
        connection.compatibility = report.compatibility;
        connection.available = true;
        connection.reason = None;
        self.store().save(&connection).await?;
        if before != serde_json::to_value(&connection)? {
            let contract_changed = previous_contract
                != (
                    connection.capabilities.clone(),
                    connection.compatibility.clone(),
                    connection.available,
                );
            self.store()
                .event(
                    None,
                    if contract_changed {
                        "capabilities_changed"
                    } else {
                        "connection_changed"
                    },
                    serde_json::to_value(&connection)?,
                )
                .await?;
            for hook in &self.inner.hooks {
                hook.connection(&connection).await?;
            }
            self.inner.changed.notify_waiters();
            if contract_changed {
                self.catalog_updated();
            }
        }
        self.start_watch(connection.machine, id).await?;
        Ok(connection)
    }

    async fn discover_stages(
        &self,
        machine: Id,
        id: Id,
        connector: &SharedConnector,
    ) -> Result<DiscoveryReport> {
        self.discovery_stage(machine, id, DiscoveryStage::Attachment)
            .await?;
        connector.attach().await?;
        self.discovery_stage(machine, id, DiscoveryStage::Identification)
            .await?;
        let identity = connector.identify().await?;
        self.discovery_stage(machine, id, DiscoveryStage::Enumeration)
            .await?;
        let mut discovery = connector.enumerate().await?;
        for (key, value) in identity {
            discovery.report.identity.entry(key).or_insert(value);
        }
        self.discovery_stage(machine, id, DiscoveryStage::Enrichment)
            .await?;
        connector.enrich(&mut discovery).await?;
        self.store()
            .event(
                None,
                "discovery_report",
                json!({"machine":machine,"connector":id,"discovery":discovery}),
            )
            .await?;
        Ok(discovery)
    }

    async fn discovery_stage(
        &self,
        machine: Id,
        connector: Id,
        stage: DiscoveryStage,
    ) -> Result<()> {
        self.store()
            .event(
                None,
                "discovery_stage",
                json!({"machine":machine,"connector":connector,"stage":stage}),
            )
            .await?;
        for hook in &self.inner.hooks {
            hook.discovery_stage(machine, connector, &stage).await?;
        }
        Ok(())
    }

    async fn unavailable(&self, id: Id, reason: String) -> Result<()> {
        let mut connection = self.store().get::<Connection>(&id.to_string()).await?;
        if connection.available || connection.reason.as_ref() != Some(&reason) {
            let was_available = connection.available;
            connection.available = false;
            connection.reason = Some(reason);
            self.store().save(&connection).await?;
            self.store()
                .event(
                    None,
                    "connection_changed",
                    serde_json::to_value(&connection)?,
                )
                .await?;
            for hook in &self.inner.hooks {
                hook.connection(&connection).await?;
            }
            self.inner.changed.notify_waiters();
            if was_available {
                self.catalog_updated();
            }
        }
        Ok(())
    }

    async fn connector(&self, id: Id) -> Result<SharedConnector> {
        self.inner
            .connectors
            .read()
            .await
            .get(&id)
            .cloned()
            .ok_or_else(|| Error::Unavailable(format!("connector {id}")))
    }

    async fn cache(&self, definition: Definition) -> Result<()> {
        let input = compile(&definition.capability.input_schema)?;
        let output = compile(&definition.capability.output_schema)?;
        self.inner.definitions.write().await.insert(
            definition.reference.clone(),
            Arc::new(Prepared {
                definition,
                input,
                output,
            }),
        );
        Ok(())
    }

    pub async fn definition(&self, reference: &Version) -> Result<Definition> {
        self.inner
            .definitions
            .read()
            .await
            .get(reference)
            .map(|p| p.definition.clone())
            .ok_or_else(|| Error::Unsupported(format!("definition {}", reference.key())))
    }

    async fn prepared(&self, reference: &Version) -> Result<Arc<Prepared>> {
        self.inner
            .definitions
            .read()
            .await
            .get(reference)
            .cloned()
            .ok_or_else(|| Error::Unsupported(format!("definition {}", reference.key())))
    }

    async fn resolve_definition(
        &self,
        reference: &Version,
        input: &Value,
    ) -> Result<(Definition, Value)> {
        let mut reference = reference.clone();
        let mut input = input.clone();
        let mut visited = BTreeSet::new();
        loop {
            if !visited.insert(reference.clone()) {
                return Err(Error::Invalid("cyclic operation definition".into()));
            }
            let prepared = self.prepared(&reference).await?;
            validate(&prepared.input, &input)?;
            let definition = &prepared.definition;
            for calibration in &definition.capability.calibrations {
                self.calibration(calibration).await?;
            }
            if let Some(binding) = &definition.binding {
                let mut mapped = serde_json::Map::new();
                for (key, argument) in &binding.arguments {
                    mapped.insert(
                        key.clone(),
                        match argument {
                            Argument::Literal(value) => value.clone(),
                            Argument::Input(pointer) => {
                                input.pointer(pointer).cloned().ok_or_else(|| {
                                    Error::Invalid(format!("missing bound input {pointer}"))
                                })?
                            }
                        },
                    );
                }
                input = Value::Object(mapped);
                reference = binding.definition.clone();
            } else {
                let connection = self
                    .store()
                    .get::<Connection>(&definition.connector.to_string())
                    .await?;
                if !connection.available {
                    return Err(Error::Unavailable(
                        connection
                            .reason
                            .unwrap_or_else(|| "connector disconnected".into()),
                    ));
                }
                if connection.compatibility != definition.compatibility {
                    return Err(Error::Unavailable(
                        "definition compatibility changed; revise the definition".into(),
                    ));
                }
                if !connection
                    .capabilities
                    .contains_key(&definition.capability.key)
                {
                    return Err(Error::Unsupported(
                        "connector no longer reports this operation".into(),
                    ));
                }
                let current = self
                    .prepared(&connection.capabilities[&definition.capability.key])
                    .await?;
                validate(&current.input, &input)?;
                if current.definition.capability.effect != definition.capability.effect
                    || current.definition.capability.units != definition.capability.units
                    || current.definition.capability.coordinates
                        != definition.capability.coordinates
                    || current.definition.capability.stop != definition.capability.stop
                {
                    return Err(Error::Unavailable("operation effects or coordinate contract changed; use the current definition".into()));
                }
                if definition.capability.effect == Effect::Unknown {
                    return Err(Error::Denied(
                        "classify the operation's effects before dispatch".into(),
                    ));
                }
                self.connector(definition.connector)
                    .await?
                    .validate(&definition.capability.key, &input)
                    .await?;
                return Ok((definition.clone(), input));
            }
        }
    }

    pub async fn submit(
        &self,
        principal: &Principal,
        task: Task,
        timeout_ms: u64,
    ) -> Result<Operation> {
        if timeout_ms == 0 || timeout_ms > 86_400_000 {
            return Err(Error::Invalid(
                "timeout_ms must be between 1 and 86400000".into(),
            ));
        }
        let id = Id::new_v4();
        let parent = match principal.session {
            Some(session) => {
                let record = self.store().get::<Session>(&session.to_string()).await?;
                if record.actor != principal.actor || record.state != SessionState::Busy {
                    return Err(Error::Denied(
                        "worker calls require the active execution of their own session".into(),
                    ));
                }
                let active = self.inner.sessions.lock().await.get(&session).copied().ok_or_else(|| Error::Unavailable("worker execution context ended; start a new execution through the controller".into()))?;
                if principal.execution != Some(active) {
                    return Err(Error::Denied(
                        "worker call does not belong to this session's active execution".into(),
                    ));
                }
                Some(active)
            }
            None => None,
        };
        let mut root = id;
        let mut deadline = now() + timeout_ms;
        let machines = self.footprint(&task).await?;
        if let Some(parent) = parent {
            let parent = self.store().get::<Operation>(&parent.to_string()).await?;
            root = parent.root;
            deadline = deadline.min(parent.deadline);
            if !matches!(parent.state, State::Running) {
                return Err(Error::Conflict("parent execution is not running".into()));
            }
            if machines
                .iter()
                .any(|machine| !parent.machines.contains(machine))
            {
                return Err(Error::Denied(
                    "declare each managed write machine before executing the session or routine"
                        .into(),
                ));
            }
            let mut ancestor = Some(parent);
            while let Some(parent) = ancestor {
                if let Task::Routine { routine, .. } = &parent.task {
                    let routine = self.store().get::<Routine>(&routine.key()).await?;
                    let required = match &task {
                        Task::Capability { definition, .. } => vec![definition.clone()],
                        Task::Routine { routine, .. } => {
                            self.store()
                                .get::<Routine>(&routine.key())
                                .await?
                                .requirements
                        }
                        Task::Code { .. } => {
                            return Err(Error::Denied(
                                "a routine must invoke a declared routine or capability".into(),
                            ));
                        }
                    };
                    if required
                        .iter()
                        .any(|definition| !routine.requirements.contains(definition))
                    {
                        return Err(Error::Denied(
                            "routine did not declare this definition version".into(),
                        ));
                    }
                }
                ancestor = match parent.parent {
                    Some(id) => Some(self.store().get::<Operation>(&id.to_string()).await?),
                    None => None,
                };
            }
        }
        let mut operation = Operation {
            id,
            root,
            parent,
            caller: principal.clone(),
            authorization: None,
            task,
            state: State::Queued,
            machines,
            created_at: now(),
            updated_at: now(),
            deadline,
            dispatched: false,
            dispatched_at: None,
            result: None,
            error: None,
            evidence: vec![],
            timings: Timings::default(),
        };
        operation.timings.request_bytes = serde_json::to_vec(&operation.task)?.len();
        let decision = self.policy(principal, &operation).await?;
        match decision {
            PolicyDecision::Deny(reason) => return Err(Error::Denied(reason)),
            PolicyDecision::Confirm(reason) => {
                operation.state = State::PendingApproval;
                self.store()
                    .approval(
                        &Approval {
                            id,
                            operation: id,
                            approved: None,
                            reason,
                            decided_by: None,
                            expires_at: operation.deadline,
                        },
                        &operation,
                        "approval_requested",
                    )
                    .await?;
            }
            _ => {
                self.store().operation(&operation, "queued").await?;
                self.start(operation.clone()).await?;
                operation = self
                    .store()
                    .get::<Operation>(&operation.id.to_string())
                    .await?;
            }
        }
        Ok(operation)
    }

    async fn footprint(&self, task: &Task) -> Result<Vec<Id>> {
        let mut machines = match task {
            Task::Capability {
                definition, input, ..
            } => {
                let (definition, _) = self.resolve_definition(definition, input).await?;
                if definition.capability.effect.writes() {
                    vec![definition.machine]
                } else {
                    vec![]
                }
            }
            Task::Routine { routine, input, .. } => {
                let routine = self.store().get::<Routine>(&routine.key()).await?;
                validate(&compile(&routine.input_schema)?, input)?;
                self.check_routine(&routine).await?;
                routine.write_machines
            }
            Task::Code {
                session,
                write_machines,
                ..
            } => {
                let session = self.store().get::<Session>(&session.to_string()).await?;
                if session.state != SessionState::Ready {
                    return Err(Error::Unavailable("session is not ready".into()));
                }
                write_machines.clone()
            }
        };
        machines.sort();
        machines.dedup();
        for id in &machines {
            self.store().get::<Machine>(&id.to_string()).await?;
        }
        Ok(machines)
    }

    async fn policy(&self, principal: &Principal, operation: &Operation) -> Result<PolicyDecision> {
        let mut override_decision = None;
        for hook in &self.inner.hooks {
            match hook.policy(principal, operation).await? {
                PolicyDecision::Deny(reason) => return Ok(PolicyDecision::Deny(reason)),
                PolicyDecision::Abstain => {}
                decision => override_decision = Some(decision),
            }
        }
        if let Some(decision) = override_decision {
            return Ok(decision);
        }
        if operation.machines.is_empty() || matches!(operation.task, Task::Code { .. }) {
            return Ok(PolicyDecision::Allow);
        }
        if self.authorized(operation).await?
            || self.inherited_authorization(operation).await?.is_some()
        {
            return Ok(PolicyDecision::Allow);
        }
        Ok(PolicyDecision::Confirm(
            "managed writes require a matching grant or approval".into(),
        ))
    }

    async fn authorized(&self, operation: &Operation) -> Result<bool> {
        Ok(self.authorization(operation).await?.is_some())
    }

    async fn authorization(&self, operation: &Operation) -> Result<Option<Authorization>> {
        match self
            .store()
            .get::<Approval>(&operation.id.to_string())
            .await
        {
            Ok(approval) if approval.approved == Some(true) && approval.expires_at > now() => {
                return Ok(Some(Authorization::Approval { id: approval.id }));
            }
            Ok(_) | Err(Error::NotFound(_)) => {}
            Err(error) => return Err(error),
        }
        for prepared in self.inner.grants.read().await.values() {
            let grant = &prepared.grant;
            if grant.revoked
                || grant.expires_at <= now()
                || grant.actor != operation.caller.actor
                || operation
                    .machines
                    .iter()
                    .any(|machine| !grant.machines.contains(machine))
            {
                continue;
            }
            let matches = match &operation.task {
                Task::Routine { routine, input, .. } => {
                    grant.routine.as_ref() == Some(routine) && prepared.input.is_valid(input)
                }
                Task::Capability {
                    definition, input, ..
                } => {
                    grant.routine.is_none()
                        && grant.definitions.contains(definition)
                        && prepared.input.is_valid(input)
                }
                Task::Code { .. } => false,
            };
            if matches {
                return Ok(Some(Authorization::Grant { id: grant.id }));
            }
        }
        Ok(None)
    }

    async fn inherited_authorization(
        &self,
        operation: &Operation,
    ) -> Result<Option<Authorization>> {
        let mut ancestor = operation.parent;
        while let Some(id) = ancestor {
            let parent = self.store().get::<Operation>(&id.to_string()).await?;
            if parent.state != State::Running {
                return Ok(None);
            }
            if matches!(parent.task, Task::Routine { .. }) && self.authorized(&parent).await? {
                return Ok(Some(if id == operation.root {
                    Authorization::Root { id }
                } else {
                    Authorization::Parent { id }
                }));
            }
            ancestor = parent.parent;
        }
        Ok(None)
    }

    async fn start(&self, operation: Operation) -> Result<()> {
        let priority = match &operation.task {
            Task::Capability { definition, .. } => matches!(
                self.definition(definition).await?.capability.stop,
                Some(StopKind::Stop | StopKind::EmergencyStop)
            ),
            _ => false,
        };
        let permit = if priority {
            None
        } else {
            match self.inner.queue.clone().try_acquire_owned() {
                Ok(permit) => Some(permit),
                Err(_) => {
                    return self
                        .fail(
                            operation.id,
                            Error::Conflict("pending execution capacity reached".into()),
                        )
                        .await;
                }
            }
        };
        let cancel = match operation.parent {
            Some(parent) => {
                let token = self.inner.active.lock().await.get(&parent).cloned();
                let parent = self.store().get::<Operation>(&parent.to_string()).await?;
                match token {
                    Some(token) if !token.is_cancelled() && parent.state == State::Running => {
                        token.child_token()
                    }
                    _ => return self.fail(operation.id, Error::Cancelled).await,
                }
            }
            None => self.inner.shutdown.child_token(),
        };
        self.inner
            .active
            .lock()
            .await
            .insert(operation.id, cancel.clone());
        let controller = self.clone();
        tokio::spawn(async move {
            let _permit = permit;
            let outcome = std::panic::AssertUnwindSafe(controller.run(operation.clone(), cancel))
                .catch_unwind()
                .await;
            let outcome = outcome.unwrap_or_else(|_| {
                Err(Error::Backend(
                    "extension panicked; inspect operation evidence".into(),
                ))
            });
            if let Err(error) = outcome
                && let Err(storage_error) = controller.fail(operation.id, error).await
            {
                tracing::error!(%storage_error, "cannot record operation failure");
            }
            if let Err(error) = controller.release_sessions(operation.id).await {
                tracing::error!(%error, "cannot recover execution session after operation exit");
            }
            controller.inner.active.lock().await.remove(&operation.id);
            controller.inner.changed.notify_waiters();
        });
        Ok(())
    }

    async fn run(&self, mut operation: Operation, cancel: CancellationToken) -> Result<()> {
        let priority = match &operation.task {
            Task::Capability { definition, .. } => matches!(
                self.definition(definition).await?.capability.stop,
                Some(StopKind::Stop | StopKind::EmergencyStop)
            ),
            _ => false,
        };
        if !priority {
            loop {
                let changed = self.inner.changed.notified();
                tokio::pin!(changed);
                changed.as_mut().enable();
                if self
                    .store()
                    .claim(&operation.machines, operation.root)
                    .await?
                    && (!matches!(operation.task, Task::Capability { .. })
                        || self
                            .store()
                            .claim_action(&operation.machines, operation.id)
                            .await?)
                {
                    break;
                }
                tokio::select! {
                    _ = cancel.cancelled() => return Err(Error::Cancelled),
                    _ = tokio::time::sleep(Duration::from_millis(operation.deadline.saturating_sub(now()))) => return Err(Error::Timeout("machine write ownership".into())),
                    _ = changed => {}
                }
            }
        }
        if cancel.is_cancelled() {
            return Err(Error::Cancelled);
        }
        if now() >= operation.deadline {
            return Err(Error::Timeout("before dispatch".into()));
        }
        self.footprint(&operation.task).await?;
        if !matches!(
            self.policy(&operation.caller, &operation).await?,
            PolicyDecision::Allow
        ) {
            return Err(Error::Denied(
                "authorization expired or changed before dispatch".into(),
            ));
        }
        for hook in &self.inner.hooks {
            hook.before(&operation).await?;
        }
        Self::before_dispatch(&operation, &cancel)?;
        operation.timings.queue_ms = now().saturating_sub(operation.created_at);
        operation.state = State::Running;
        operation.updated_at = now();
        self.store().operation(&operation, "running").await?;
        let started = Instant::now();
        let result = match operation.task.clone() {
            Task::Capability {
                definition,
                input,
                completion,
            } => {
                let (bound, input) = self.resolve_definition(&definition, &input).await?;
                let connector = self.connector(bound.connector).await?;
                self.authorize_dispatch(&mut operation).await?;
                Self::before_dispatch(&operation, &cancel)?;
                operation.dispatched = true;
                operation.dispatched_at = Some(now());
                self.store().operation(&operation, "dispatched").await?;
                let context = self.context(&operation, bound.machine, cancel.clone());
                let output = tokio::time::timeout(
                    Duration::from_millis(operation.deadline.saturating_sub(now())),
                    connector.execute(&bound.capability.key, input, context),
                )
                .await
                .map_err(|_| Error::Timeout("connector outcome is unknown".into()))??;
                if !matches!(
                    output.state,
                    State::Completed
                        | State::Acknowledged
                        | State::Unknown
                        | State::Cancelled
                        | State::Failed
                        | State::Paused
                ) {
                    return Err(Error::Invalid(
                        "connector returned an invalid outcome state".into(),
                    ));
                }
                operation.timings.dispatch_ms = started.elapsed().as_millis() as u64;
                operation.timings.network_ms = output.network_ms;
                operation.timings.round_trip_ms = output.round_trip_ms;
                operation.timings.device_ms = output.device_ms;
                operation.evidence.extend(output.evidence);
                if matches!(output.state, State::Completed | State::Acknowledged) {
                    validate(&self.prepared(&definition).await?.output, &output.value)?;
                }
                operation.state = output.state;
                if !completion.is_empty()
                    && matches!(operation.state, State::Completed | State::Acknowledged)
                {
                    operation.state = State::Running;
                    operation.result = Some(output.value.clone());
                    self.store().operation(&operation, "acknowledged").await?;
                    let deadline = operation.deadline;
                    match self
                        .verify_completion(&mut operation, &completion, deadline, &cancel)
                        .await
                    {
                        Ok(()) => operation.state = State::Completed,
                        Err(error) => {
                            operation.state = State::Acknowledged;
                            operation.error = Some(format!("completion verification: {error}"))
                        }
                    }
                }
                output.value
            }
            Task::Code { session, code, .. } => {
                self.run_kernel(&mut operation, session, &code, cancel.clone())
                    .await?
            }
            Task::Routine {
                routine,
                input,
                session,
            } => {
                let routine = self.store().get::<Routine>(&routine.key()).await?;
                self.check_routine(&routine).await?;
                for condition in &routine.preconditions {
                    if !self.observations().check(condition).await? {
                        operation.state = State::Paused;
                        operation.error = Some("routine precondition is not satisfied".into());
                        return self.finish(operation).await;
                    }
                }
                let warm = Instant::now();
                let session = match session {
                    Some(session) => session,
                    None => {
                        self.session_create(&Principal {
                            actor: operation.caller.actor.clone(),
                            operator: false,
                            session: None,
                            execution: None,
                        })
                        .await?
                        .id
                    }
                };
                if let Task::Routine { session: saved, .. } = &mut operation.task {
                    *saved = Some(session);
                }
                operation.timings.worker_ms = warm.elapsed().as_millis() as u64;
                let code = format!(
                    "{}\n_mu_result = run(mu, __import__('json').loads({}))",
                    routine.source,
                    serde_json::to_string(&serde_json::to_string(&input)?)?
                );
                let result = self
                    .run_kernel(&mut operation, session, &code, cancel.clone())
                    .await?;
                if operation.state == State::Completed {
                    validate(&compile(&routine.output_schema)?, &result)?;
                    if !routine.completion.is_empty() {
                        let deadline = operation.deadline;
                        if let Err(error) = self
                            .verify_completion(
                                &mut operation,
                                &routine.completion,
                                deadline,
                                &cancel,
                            )
                            .await
                        {
                            operation.state = State::Paused;
                            operation.error = Some(format!("completion verification: {error}"));
                        }
                    }
                }
                result
            }
        };
        operation.result = Some(result);
        self.finish(operation).await
    }

    async fn run_kernel(
        &self,
        operation: &mut Operation,
        session_id: Id,
        source: &str,
        cancel: CancellationToken,
    ) -> Result<Value> {
        let backend = self
            .inner
            .backend
            .as_ref()
            .ok_or_else(|| Error::Unavailable("Python execution is not configured".into()))?;
        let mut sessions = self.inner.sessions.lock().await;
        let mut session = self.store().get::<Session>(&session_id.to_string()).await?;
        if session.state != SessionState::Ready {
            return Err(Error::Conflict("session is busy, lost, or closed".into()));
        }
        if session.actor != operation.caller.actor {
            return Err(Error::Denied("session belongs to another actor".into()));
        }
        sessions.insert(session_id, operation.id);
        session.state = SessionState::Busy;
        self.store().save(&session).await?;
        drop(sessions);
        Self::before_dispatch(operation, &cancel)?;
        self.authorize_dispatch(operation).await?;
        Self::before_dispatch(operation, &cancel)?;
        operation.dispatched = true;
        operation.dispatched_at = Some(now());
        self.store().operation(operation, "dispatched").await?;
        let output = tokio::time::timeout(
            Duration::from_millis(operation.deadline.saturating_sub(now()) + 5000),
            std::panic::AssertUnwindSafe(backend.execute(
                &session.kernel,
                source,
                self.context(
                    operation,
                    operation.machines.first().copied().unwrap_or(Id::nil()),
                    cancel,
                ),
            ))
            .catch_unwind(),
        )
        .await
        .map_err(|_| Error::Timeout("execution backend did not settle".into()))
        .and_then(|output| output.map_err(|_| Error::Backend("execution backend panicked".into())))
        .and_then(|output| output);
        self.inner.sessions.lock().await.remove(&session_id);
        session = self.store().get::<Session>(&session_id.to_string()).await?;
        session.state = if session.state == SessionState::Closed {
            SessionState::Closed
        } else if self.inner.shutdown.is_cancelled() {
            SessionState::Lost
        } else if output.is_ok() {
            SessionState::Ready
        } else {
            SessionState::Lost
        };
        self.store().save(&session).await?;
        let output = output?;
        let artifact = self
            .store()
            .artifact(
                &serde_json::to_vec(&output.outputs)?,
                "application/json".into(),
                Some(operation.id),
                vec![],
                json!({"kind":"kernel_output"}),
            )
            .await?;
        operation.evidence.push(Evidence {
            source: "kernel".into(),
            artifact: Some(artifact.id),
            note: "execution output".into(),
        });
        if let Some(error) = output.error {
            operation.state = State::Paused;
            operation.error = Some(error);
        } else {
            operation.state = State::Completed;
        }
        Ok(output.result.unwrap_or(Value::Null))
    }

    fn before_dispatch(operation: &Operation, cancel: &CancellationToken) -> Result<()> {
        if cancel.is_cancelled() {
            return Err(Error::Cancelled);
        }
        if now() >= operation.deadline {
            return Err(Error::Timeout("before dispatch".into()));
        }
        Ok(())
    }

    async fn authorize_dispatch(&self, operation: &mut Operation) -> Result<()> {
        if !matches!(
            self.policy(&operation.caller, operation).await?,
            PolicyDecision::Allow
        ) {
            return Err(Error::Denied(
                "authorization expired or changed before dispatch".into(),
            ));
        }
        operation.authorization = Some(if matches!(operation.task, Task::Code { .. }) {
            Authorization::TrustedExecution
        } else if operation.machines.is_empty() {
            Authorization::Observation
        } else if let Some(authorization) = self.authorization(operation).await? {
            authorization
        } else if let Some(authorization) = self.inherited_authorization(operation).await? {
            authorization
        } else {
            Authorization::Extension
        });
        Ok(())
    }

    async fn release_sessions(&self, operation: Id) -> Result<()> {
        let mut sessions = self.inner.sessions.lock().await;
        let lost: Vec<_> = sessions
            .iter()
            .filter_map(|(session, owner)| (*owner == operation).then_some(*session))
            .collect();
        for id in lost {
            sessions.remove(&id);
            let mut session = self.store().get::<Session>(&id.to_string()).await?;
            if session.state == SessionState::Busy {
                session.state = SessionState::Lost;
                self.store().save(&session).await?;
            }
        }
        Ok(())
    }

    async fn verify_completion(
        &self,
        operation: &mut Operation,
        conditions: &[Condition],
        deadline: u64,
        cancel: &CancellationToken,
    ) -> Result<()> {
        let started = Instant::now();
        let mut evidence = Vec::with_capacity(conditions.len());
        for condition in conditions {
            let mut condition = condition.clone();
            condition.after = Some(
                condition
                    .after
                    .unwrap_or(0)
                    .max(operation.dispatched_at.unwrap_or(operation.created_at)),
            );
            let observations = self
                .observations()
                .wait(&condition, deadline, cancel)
                .await?;
            evidence.push(json!({"condition":condition,"observations":observations}));
        }
        let artifact = self
            .store()
            .artifact(
                &serde_json::to_vec(&evidence)?,
                "application/json".into(),
                Some(operation.id),
                vec![],
                json!({"kind":"completion_observations"}),
            )
            .await?;
        operation.evidence.push(Evidence {
            source: "completion conditions".into(),
            artifact: Some(artifact.id),
            note: "observations captured after dispatch satisfy these conditions".into(),
        });
        operation.timings.verification_ms += started.elapsed().as_millis() as u64;
        Ok(())
    }

    fn context(
        &self,
        operation: &Operation,
        machine: Id,
        cancellation: CancellationToken,
    ) -> Context {
        Context {
            operation: operation.id,
            root: operation.root,
            machine,
            deadline: operation.deadline,
            cancellation,
            store: self.store().clone(),
            observations: self.observations().clone(),
        }
    }

    async fn finish(&self, mut operation: Operation) -> Result<()> {
        operation.updated_at = now();
        operation.timings.result_bytes = operation
            .result
            .as_ref()
            .map(serde_json::to_vec)
            .transpose()?
            .map_or(0, |bytes| bytes.len());
        if operation.root == operation.id
            && matches!(
                operation.state,
                State::Completed | State::Failed | State::Cancelled
            )
        {
            let unresolved = self
                .store()
                .family(operation.id)
                .await?
                .into_iter()
                .any(|child| child.id != operation.id && unresolved(&child.state));
            if unresolved {
                operation.state = State::Paused;
                operation.error = Some("a child operation requires reconciliation".into());
            }
        }
        let persisted = Instant::now();
        self.store().operation(&operation, "outcome").await?;
        operation.timings.persistence_ms += persisted.elapsed().as_millis() as u64;
        self.store().save(&operation).await?;
        if matches!(
            operation.state,
            State::Completed | State::Cancelled | State::Failed
        ) {
            self.store().release(operation.id).await?;
        }
        for hook in &self.inner.hooks {
            let outcome = std::panic::AssertUnwindSafe(hook.after(&operation))
                .catch_unwind()
                .await
                .unwrap_or_else(|_| Err(Error::Backend("result hook panicked".into())));
            if let Err(error) = outcome {
                self.store()
                    .event(
                        Some(operation.id),
                        "result_hook_failed",
                        json!({"error":error.to_string()}),
                    )
                    .await?;
            }
        }
        self.inner.changed.notify_waiters();
        Ok(())
    }

    async fn fail(&self, id: Id, error: Error) -> Result<()> {
        let mut operation = self.store().get::<Operation>(&id.to_string()).await?;
        if operation.state.settled() {
            return Ok(());
        }
        operation.state = if operation.dispatched {
            State::Unknown
        } else if matches!(error, Error::Cancelled) {
            State::Cancelled
        } else {
            State::Failed
        };
        operation.error = Some(error.to_string());
        self.finish(operation).await
    }

    pub async fn wait(&self, id: Id, timeout_ms: u64) -> Result<Operation> {
        let deadline = now().saturating_add(timeout_ms.min(60000));
        loop {
            let changed = self.inner.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            let operation = self.store().get::<Operation>(&id.to_string()).await?;
            if operation.state.settled()
                || operation.state == State::PendingApproval
                || now() >= deadline
            {
                return Ok(operation);
            }
            tokio::select! {
                _ = changed => {},
                _ = tokio::time::sleep(Duration::from_millis(deadline.saturating_sub(now()))) => return self.store().get::<Operation>(&id.to_string()).await,
            }
        }
    }

    pub async fn cancel(&self, id: Id) -> Result<Operation> {
        let decision = self.inner.decisions.lock().await;
        let operation = self.store().get::<Operation>(&id.to_string()).await?;
        if matches!(
            operation.state,
            State::Completed | State::Failed | State::Cancelled
        ) {
            return Ok(operation);
        }
        if operation.state == State::PendingApproval {
            self.cancel_pending(operation, "operation cancelled before approval")
                .await?;
            return self.store().get::<Operation>(&id.to_string()).await;
        }
        let family = self.store().family(operation.root).await?;
        let parents: BTreeMap<_, _> = family
            .iter()
            .map(|child| (child.id, child.parent))
            .collect();
        let descendants: BTreeSet<_> = family
            .iter()
            .filter(|child| {
                let mut current = Some(child.id);
                while let Some(current_id) = current {
                    if current_id == id {
                        return true;
                    }
                    current = parents.get(&current_id).copied().flatten();
                }
                false
            })
            .map(|child| child.id)
            .collect();
        for child in family {
            if descendants.contains(&child.id) && child.state == State::PendingApproval {
                self.cancel_pending(child, "parent execution was cancelled")
                    .await?;
            }
        }
        drop(decision);
        let mut supported = !operation.dispatched;
        if let Task::Capability {
            definition, input, ..
        } = &operation.task
        {
            let (definition, _) = self.resolve_definition(definition, input).await?;
            if operation.dispatched && definition.capability.cancellation {
                self.connector(definition.connector)
                    .await?
                    .cancel(id)
                    .await?;
                supported = true;
            }
        } else {
            supported = true;
        }
        if !supported {
            return Err(Error::Unsupported(
                "this operation cannot be cancelled through its connector".into(),
            ));
        }
        let active = self.inner.active.lock().await;
        for (child_id, token) in active.iter() {
            let child = self.store().get::<Operation>(&child_id.to_string()).await?;
            if descendants.contains(&child.id) {
                token.cancel();
            }
        }
        drop(active);
        self.store()
            .event(
                Some(id),
                "cancellation_requested",
                json!({"physical_stop_confirmed":false}),
            )
            .await?;
        self.wait(id, 1000).await
    }

    async fn cancel_pending(&self, mut operation: Operation, reason: &str) -> Result<()> {
        operation.state = State::Cancelled;
        operation.error = Some(reason.into());
        let mut approval = self
            .store()
            .get::<Approval>(&operation.id.to_string())
            .await?;
        approval.approved = Some(false);
        approval.reason = reason.into();
        self.store()
            .approval(&approval, &operation, "cancelled_before_approval")
            .await?;
        self.finish(operation).await
    }

    async fn session_create(&self, principal: &Principal) -> Result<Session> {
        let backend = self
            .inner
            .backend
            .as_ref()
            .ok_or_else(|| Error::Unavailable("Python execution is not configured".into()))?;
        let id = Id::new_v4();
        let kernel = backend.create(id, &principal.actor).await?;
        let session = Session {
            id,
            actor: principal.actor.clone(),
            backend: backend.name().into(),
            kernel,
            state: SessionState::Ready,
            created_at: now(),
        };
        self.store().insert(&session).await?;
        Ok(session)
    }

    async fn check_routine(&self, routine: &Routine) -> Result<()> {
        compile(&routine.input_schema)?;
        compile(&routine.output_schema)?;
        for reference in &routine.requirements {
            let definition = self.definition(reference).await?;
            let connection = self
                .store()
                .get::<Connection>(&definition.connector.to_string())
                .await?;
            if !connection.available || connection.compatibility != definition.compatibility {
                return Err(Error::Unavailable(format!(
                    "routine dependency {} changed or disconnected",
                    reference.key()
                )));
            }
            if definition.capability.effect.writes()
                && !routine.write_machines.contains(&definition.machine)
            {
                return Err(Error::Invalid(
                    "routine must declare every machine written by its requirements".into(),
                ));
            }
        }
        for reference in &routine.calibrations {
            self.calibration(reference).await?;
        }
        Ok(())
    }

    async fn calibration(&self, reference: &Version) -> Result<Calibration> {
        let calibration = self.store().get::<Calibration>(&reference.key()).await?;
        for (id, expected) in &calibration.compatibility {
            let connection = self.store().get::<Connection>(&id.to_string()).await?;
            if !connection.available || &connection.compatibility != expected {
                return Err(Error::Unavailable(
                    "calibration compatibility changed".into(),
                ));
            }
        }
        Ok(calibration)
    }

    fn operator(principal: &Principal) -> Result<()> {
        if !principal.operator {
            return Err(Error::Denied("operator authorization is required".into()));
        }
        Ok(())
    }

    pub async fn call(&self, principal: &Principal, request: Request) -> Result<Value> {
        macro_rules! value {
            ($expr:expr) => {
                serde_json::to_value($expr).map_err(Error::from)
            };
        }
        match request {
            Request::Machines {} => value!(self.store().list::<Machine>(10000).await?),
            Request::MachineCreate { name, id } => {
                Self::operator(principal)?;
                value!(self.machine(name, id).await?)
            }
            Request::Connections {} => value!(self.store().list::<Connection>(10000).await?),
            Request::Discover { connector } => value!(self.refresh(connector).await?),
            Request::Definitions { machine } => {
                let mut definitions = vec![];
                for head in self.store().list::<Head>(10000).await? {
                    if let Ok(definition) = self.definition(&head.reference).await
                        && machine.is_none_or(|machine| machine == definition.machine)
                    {
                        definitions.push(definition);
                    }
                }
                definitions.sort_by(|a, b| a.reference.cmp(&b.reference));
                value!(definitions)
            }
            Request::DefinitionGet { reference } => value!(self.definition(&reference).await?),
            Request::DefinitionCreate {
                base,
                name,
                input_schema,
                arguments,
                evidence,
            } => {
                if name.trim().is_empty() || evidence.is_empty() {
                    return Err(Error::Invalid(
                        "a declarative definition needs a name and supporting evidence".into(),
                    ));
                }
                let original = self.definition(&base).await?;
                let mut capability = original.capability.clone();
                capability.key = name;
                capability.input_schema = input_schema;
                capability.origin = Origin::Inferred;
                capability.evidence = evidence;
                let definition = Definition {
                    reference: Version {
                        id: Id::new_v4(),
                        version: 1,
                    },
                    capability,
                    binding: Some(Binding {
                        definition: base,
                        arguments,
                    }),
                    publication: Publication::Draft,
                    ..original
                };
                self.cache(definition.clone()).await?;
                self.store().insert(&definition).await?;
                value!(definition)
            }
            Request::DefinitionPublish {
                reference,
                test_operation,
            } => {
                let _catalog = self.inner.catalog.lock().await;
                let mut definition = self.definition(&reference).await?;
                let test = self
                    .store()
                    .get::<Operation>(&test_operation.to_string())
                    .await?;
                if test.state != State::Completed
                    || !matches!(&test.task, Task::Capability { definition, .. } if definition == &reference)
                {
                    return Err(Error::Invalid(
                        "a completed test of this exact definition version is required".into(),
                    ));
                }
                definition.publication = Publication::Published;
                self.store().save(&definition).await?;
                self.cache(definition.clone()).await?;
                self.publish_head(reference).await?;
                value!(definition)
            }
            Request::DefinitionRevise {
                reference,
                input_schema,
                arguments,
                evidence,
            } => {
                let _catalog = self.inner.catalog.lock().await;
                let mut definition = self.definition(&reference).await?;
                let binding = definition.binding.as_mut().ok_or_else(|| {
                    Error::Invalid(
                        "revise a declarative definition; connector schemas come from discovery"
                            .into(),
                    )
                })?;
                binding.arguments = arguments;
                definition.reference.version = self
                    .inner
                    .definitions
                    .read()
                    .await
                    .keys()
                    .filter(|version| version.id == reference.id)
                    .map(|version| version.version)
                    .max()
                    .unwrap_or(reference.version)
                    .checked_add(1)
                    .ok_or_else(|| Error::Invalid("definition version exhausted".into()))?;
                definition.capability.input_schema = input_schema;
                definition.capability.evidence.extend(evidence);
                definition.publication = Publication::Draft;
                compile(&definition.capability.input_schema)?;
                self.store().insert(&definition).await?;
                self.cache(definition.clone()).await?;
                value!(definition)
            }
            Request::DefinitionClassify {
                reference,
                effect,
                evidence,
            } => {
                Self::operator(principal)?;
                let _catalog = self.inner.catalog.lock().await;
                if effect == Effect::Unknown || evidence.is_empty() {
                    return Err(Error::Invalid(
                        "classification needs known effects and supporting evidence".into(),
                    ));
                }
                let mut definition = self.definition(&reference).await?;
                if definition.binding.is_some() {
                    return Err(Error::Invalid(
                        "classify the underlying connector operation".into(),
                    ));
                }
                let current = self
                    .store()
                    .get::<Connection>(&definition.connector.to_string())
                    .await?;
                if current.capabilities.get(&definition.capability.key) != Some(&reference) {
                    return Err(Error::Conflict(
                        "classify the current connector definition".into(),
                    ));
                }
                if definition.capability.effect != Effect::Unknown {
                    return Err(Error::Invalid("classification applies to unknown effects; change known connector declarations through discovery".into()));
                }
                let classification = Classification {
                    id: reference.id,
                    reported: definition.capability.clone(),
                    compatibility: definition.compatibility.clone(),
                    effect: effect.clone(),
                    evidence: evidence.clone(),
                };
                definition.reference.version += 1;
                definition.capability.effect = effect;
                definition.capability.evidence.extend(evidence);
                self.store().insert(&definition).await?;
                self.store().save(&classification).await?;
                self.cache(definition.clone()).await?;
                self.store()
                    .save(&Head {
                        id: definition.reference.id,
                        reference: definition.reference.clone(),
                    })
                    .await?;
                let mut connection = self
                    .store()
                    .get::<Connection>(&definition.connector.to_string())
                    .await?;
                connection.capabilities.insert(
                    definition.capability.key.clone(),
                    definition.reference.clone(),
                );
                self.store().save(&connection).await?;
                self.catalog_updated();
                value!(definition)
            }
            Request::Invoke {
                definition,
                input,
                timeout_ms,
                completion,
            } => value!(
                self.submit(
                    principal,
                    Task::Capability {
                        definition,
                        input,
                        completion
                    },
                    timeout_ms
                )
                .await?
            ),
            Request::Operation { id } => {
                value!(self.store().get::<Operation>(&id.to_string()).await?)
            }
            Request::OperationFamily { id } => {
                let operation = self.store().get::<Operation>(&id.to_string()).await?;
                value!(self.store().family(operation.root).await?)
            }
            Request::OperationVerify {
                id,
                conditions,
                timeout_ms,
            } => {
                let mut operation = self.store().get::<Operation>(&id.to_string()).await?;
                if operation.caller.actor != principal.actor && !principal.operator {
                    return Err(Error::Denied("operation belongs to another actor".into()));
                }
                if conditions.is_empty()
                    || !matches!(operation.state, State::Acknowledged | State::Unknown)
                {
                    return Err(Error::Invalid("verification needs an acknowledged or uncertain operation and explicit completion conditions".into()));
                }
                let deadline = now() + timeout_ms.min(60000);
                self.verify_completion(&mut operation, &conditions, deadline, &self.inner.shutdown)
                    .await?;
                let _decision = self.inner.decisions.lock().await;
                let current = self.store().get::<Operation>(&id.to_string()).await?;
                if current.updated_at != operation.updated_at || current.state != operation.state {
                    return Err(Error::Conflict(
                        "operation changed during verification".into(),
                    ));
                }
                operation.state = State::Completed;
                self.finish(operation).await?;
                value!(self.store().get::<Operation>(&id.to_string()).await?)
            }
            Request::Operations { limit } => value!(self.store().list::<Operation>(limit).await?),
            Request::Wait { id, timeout_ms } => value!(self.wait(id, timeout_ms).await?),
            Request::Cancel { id } => {
                let operation = self.store().get::<Operation>(&id.to_string()).await?;
                if operation.caller.actor != principal.actor && !principal.operator {
                    return Err(Error::Denied("operation belongs to another actor".into()));
                }
                value!(self.cancel(id).await?)
            }
            Request::Resolve {
                id,
                state,
                evidence,
            } => {
                Self::operator(principal)?;
                let _decision = self.inner.decisions.lock().await;
                if evidence.is_empty()
                    || !matches!(state, State::Completed | State::Failed | State::Cancelled)
                {
                    return Err(Error::Invalid(
                        "reconciliation needs evidence and a terminal outcome".into(),
                    ));
                }
                let mut operation = self.store().get::<Operation>(&id.to_string()).await?;
                if !matches!(
                    operation.state,
                    State::Unknown | State::Acknowledged | State::Paused
                ) {
                    return Err(Error::Conflict(
                        "only an unresolved operation can be reconciled".into(),
                    ));
                }
                operation.state = state;
                operation.evidence.extend(evidence);
                self.finish(operation).await?;
                value!(self.store().get::<Operation>(&id.to_string()).await?)
            }
            Request::Approvals {} => value!(self.store().list::<Approval>(10000).await?),
            Request::Approve { id, allow, reason } => {
                Self::operator(principal)?;
                let _decision = self.inner.decisions.lock().await;
                let mut approval = self.store().get::<Approval>(&id.to_string()).await?;
                let mut operation = self
                    .store()
                    .get::<Operation>(&approval.operation.to_string())
                    .await?;
                if approval.approved.is_some() || operation.state != State::PendingApproval {
                    return Err(Error::Conflict("approval already settled".into()));
                }
                if approval.expires_at <= now() {
                    return Err(Error::Denied("approval expired".into()));
                }
                approval.approved = Some(allow);
                approval.reason = reason;
                approval.decided_by = Some(principal.actor.clone());
                if allow {
                    operation.state = State::Queued;
                    self.store()
                        .approval(&approval, &operation, "approved")
                        .await?;
                    self.start(operation.clone()).await?;
                } else {
                    operation.state = State::Cancelled;
                    self.store()
                        .approval(&approval, &operation, "denied")
                        .await?;
                    self.finish(operation.clone()).await?;
                }
                value!(
                    self.store()
                        .get::<Operation>(&operation.id.to_string())
                        .await?
                )
            }
            Request::Grants {} => value!(self.store().list::<Grant>(10000).await?),
            Request::GrantCreate { grant } => {
                Self::operator(principal)?;
                let input = compile(&grant.input_schema)?;
                if grant.actor.is_empty() || grant.expires_at <= now() {
                    return Err(Error::Invalid(
                        "grant requires an actor and a future expiry".into(),
                    ));
                }
                self.store().insert(&grant).await?;
                let value = serde_json::to_value(&grant)?;
                self.inner
                    .grants
                    .write()
                    .await
                    .insert(grant.id, PreparedGrant { grant, input });
                Ok(value)
            }
            Request::GrantRevoke { id } => {
                Self::operator(principal)?;
                let mut grant = self.store().get::<Grant>(&id.to_string()).await?;
                grant.revoked = true;
                self.store().save(&grant).await?;
                if let Some(prepared) = self.inner.grants.write().await.get_mut(&id) {
                    prepared.grant = grant.clone();
                }
                value!(grant)
            }
            Request::Observe {
                machine,
                topic,
                since,
                limit,
            } => value!(
                self.observations()
                    .read(machine, &topic, since, limit as usize)
                    .await
            ),
            Request::ObserveWait {
                condition,
                timeout_ms,
            } => value!(
                self.observations()
                    .wait(
                        &condition,
                        now().saturating_add(timeout_ms.min(60000)),
                        &self.inner.shutdown
                    )
                    .await?
            ),
            Request::Sessions {} => value!(self.store().list::<Session>(10000).await?),
            Request::SessionCreate {} => value!(self.session_create(principal).await?),
            Request::Execute {
                session,
                code,
                write_machines,
                timeout_ms,
            } => value!(
                self.submit(
                    principal,
                    Task::Code {
                        session,
                        code,
                        write_machines
                    },
                    timeout_ms
                )
                .await?
            ),
            Request::SessionInterrupt { id } | Request::SessionClose { id } => {
                let mut session = self.store().get::<Session>(&id.to_string()).await?;
                if session.actor != principal.actor && !principal.operator {
                    return Err(Error::Denied("session belongs to another actor".into()));
                }
                let backend = self
                    .inner
                    .backend
                    .as_ref()
                    .ok_or_else(|| Error::Unavailable("execution backend".into()))?;
                if matches!(request, Request::SessionClose { .. }) {
                    backend.close(&session.kernel).await?;
                    session.state = SessionState::Closed;
                    self.store().save(&session).await?;
                } else {
                    backend.interrupt(&session.kernel).await?;
                }
                value!(session)
            }
            Request::DataSave {
                session,
                name,
                value,
            } => {
                self.store().get::<Session>(&session.to_string()).await?;
                if name.is_empty() {
                    return Err(Error::Invalid("saved data needs a name".into()));
                }
                let data = SavedData {
                    session,
                    name,
                    value,
                };
                self.store().save(&data).await?;
                value!(data)
            }
            Request::DataGet { session, name } => value!(
                self.store()
                    .get::<SavedData>(&format!("{session}:{name}"))
                    .await?
            ),
            Request::RoutineSave { mut routine } => {
                if routine.reference.version == 0
                    || routine.name.trim().is_empty()
                    || routine.source.trim().is_empty()
                {
                    return Err(Error::Invalid(
                        "a routine needs a positive version, name, and source".into(),
                    ));
                }
                self.check_routine(&routine).await?;
                routine.publication = Publication::Draft;
                self.store().insert(&routine).await?;
                value!(routine)
            }
            Request::Routines {} => value!(self.store().list::<Routine>(10000).await?),
            Request::RoutineGet { reference } => {
                value!(self.store().get::<Routine>(&reference.key()).await?)
            }
            Request::RoutineCurrent { id } => {
                let head = self.store().get::<Head>(&id.to_string()).await?;
                value!(self.store().get::<Routine>(&head.reference.key()).await?)
            }
            Request::RoutineTest {
                reference,
                input,
                session,
                timeout_ms,
            } => value!(
                self.submit(
                    principal,
                    Task::Routine {
                        routine: reference,
                        input,
                        session
                    },
                    timeout_ms
                )
                .await?
            ),
            Request::RoutineInvoke {
                reference,
                input,
                session,
                timeout_ms,
            } => {
                let routine = self.store().get::<Routine>(&reference.key()).await?;
                if routine.publication != Publication::Published {
                    return Err(Error::Denied(
                        "publish a tested routine version before invoking it".into(),
                    ));
                }
                value!(
                    self.submit(
                        principal,
                        Task::Routine {
                            routine: reference,
                            input,
                            session
                        },
                        timeout_ms
                    )
                    .await?
                )
            }
            Request::RoutinePublish {
                reference,
                test_operation,
            } => {
                let _catalog = self.inner.catalog.lock().await;
                let mut routine = self.store().get::<Routine>(&reference.key()).await?;
                let test = self
                    .store()
                    .get::<Operation>(&test_operation.to_string())
                    .await?;
                if test.state != State::Completed
                    || !matches!(&test.task, Task::Routine { routine, .. } if routine == &reference)
                {
                    return Err(Error::Invalid(
                        "a completed test of this exact routine version is required".into(),
                    ));
                }
                if routine.publication != Publication::Published {
                    routine.publication = Publication::Published;
                    routine.evidence.push(Evidence {
                        source: test_operation.to_string(),
                        artifact: None,
                        note: "completed routine validation".into(),
                    });
                    self.store().save(&routine).await?;
                }
                self.publish_head(reference).await?;
                value!(routine)
            }
            Request::RoutineRollback { reference } => {
                let _catalog = self.inner.catalog.lock().await;
                let routine = self.store().get::<Routine>(&reference.key()).await?;
                if routine.publication != Publication::Published {
                    return Err(Error::Invalid("rollback target must be published".into()));
                }
                self.publish_head(reference).await?;
                value!(routine)
            }
            Request::CalibrationSave { calibration } => {
                if calibration.reference.version == 0
                    || calibration.affine.iter().any(|v| !v.is_finite())
                    || calibration.compatibility.is_empty()
                    || calibration.evidence.is_empty()
                {
                    return Err(Error::Invalid("calibration needs a version, finite transform, compatibility, and evidence".into()));
                }
                self.store().insert(&calibration).await?;
                value!(calibration)
            }
            Request::CalibrationGet { reference } => value!(self.calibration(&reference).await?),
            Request::CalibrationTransform { reference, point } => {
                let calibration = self.calibration(&reference).await?;
                let [a, b, c, d, e, f] = calibration.affine;
                value!([
                    a * point[0] + b * point[1] + c,
                    d * point[0] + e * point[1] + f
                ])
            }
            Request::ArtifactPut {
                mime,
                base64,
                operation,
                derived_from,
                metadata,
            } => {
                let bytes = base64::engine::general_purpose::STANDARD
                    .decode(base64)
                    .map_err(|e| Error::Invalid(e.to_string()))?;
                value!(
                    self.store()
                        .artifact(&bytes, mime, operation, derived_from, metadata)
                        .await?
                )
            }
            Request::ArtifactGet { id, include_data } => {
                if include_data {
                    let (artifact, bytes) = self.store().artifact_bytes(id).await?;
                    Ok(
                        json!({"artifact":artifact,"base64":base64::engine::general_purpose::STANDARD.encode(bytes)}),
                    )
                } else {
                    value!(self.store().get::<Artifact>(&id.to_string()).await?)
                }
            }
            Request::EventAppend {
                operation,
                kind,
                data,
            } => {
                self.store()
                    .get::<Operation>(&operation.to_string())
                    .await?;
                value!(
                    self.store()
                        .event(Some(operation), &format!("procedure.{kind}"), data)
                        .await?
                )
            }
            Request::Events {
                operation,
                since,
                limit,
            } => value!(self.store().events(operation, since, limit).await?),
            Request::ViewPublish { view } => {
                self.store()
                    .get::<Operation>(&view.operation.to_string())
                    .await?;
                if !view.assets.contains_key("index.html") {
                    return Err(Error::Invalid("view needs index.html".into()));
                }
                for (name, artifact) in &view.assets {
                    if name.is_empty()
                        || name.contains('\\')
                        || name
                            .split('/')
                            .any(|part| part.is_empty() || part == "." || part == "..")
                    {
                        return Err(Error::Invalid(
                            "view asset paths must be relative normal paths".into(),
                        ));
                    }
                    self.store().get::<Artifact>(&artifact.to_string()).await?;
                }
                for control in &view.controls {
                    self.definition(control).await?;
                }
                self.store().insert(&view).await?;
                value!(view)
            }
            Request::Views {} => value!(self.store().list::<View>(10000).await?),
            Request::Describe { method } => crate::api::schema(method.as_deref()),
        }
    }
}

fn compile(schema: &Value) -> Result<jsonschema::Validator> {
    jsonschema::validator_for(schema).map_err(|e| Error::Invalid(format!("JSON schema: {e}")))
}

fn unresolved(state: &State) -> bool {
    !matches!(state, State::Completed | State::Failed | State::Cancelled)
}

fn validate(schema: &jsonschema::Validator, input: &Value) -> Result<()> {
    schema
        .validate(input)
        .map_err(|e| Error::Invalid(e.to_string()))
}

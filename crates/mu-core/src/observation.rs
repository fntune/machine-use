use std::{
    collections::{BTreeMap, VecDeque},
    sync::Arc,
    time::Duration,
};

use tokio::sync::{Mutex, Notify, RwLock};
use tokio_util::sync::CancellationToken;

use crate::{
    error::{Error, Result},
    model::*,
    store::Store,
};

#[derive(Default)]
struct Buffer {
    values: VecDeque<Observation>,
    evicted: u64,
}
type Buffers = BTreeMap<(Id, String), Arc<Mutex<Buffer>>>;

#[derive(Clone)]
pub struct Observations {
    buffers: Arc<RwLock<Buffers>>,
    sequence: Arc<Mutex<std::ops::Range<u64>>>,
    notify: Arc<Notify>,
    capacity: usize,
    epoch: u64,
    store: Store,
}

impl Observations {
    pub async fn new(store: Store, capacity: usize) -> Result<Self> {
        if capacity == 0 {
            return Err(Error::Invalid(
                "observation capacity must be positive".into(),
            ));
        }
        let block = store.sequence_block().await?;
        let epoch = block.start;
        Ok(Self {
            buffers: Arc::default(),
            sequence: Arc::new(Mutex::new(block)),
            notify: Arc::default(),
            capacity,
            epoch,
            store,
        })
    }

    pub async fn publish(&self, mut observation: Observation) -> Result<Observation> {
        let key = (observation.machine, observation.topic.clone());
        let existing = self.buffers.read().await.get(&key).cloned();
        let buffer = match existing {
            Some(buffer) => buffer,
            None => self.buffers.write().await.entry(key).or_default().clone(),
        };
        let mut buffer = buffer.lock().await;
        let mut sequence = self.sequence.lock().await;
        if sequence.is_empty() {
            *sequence = self.store.sequence_block().await?;
        }
        observation.sequence = sequence.start;
        sequence.start += 1;
        drop(sequence);
        observation.received_at = now();
        if observation.critical {
            self.store
                .event(None, "observation", serde_json::to_value(&observation)?)
                .await?;
        }
        if buffer.values.len() == self.capacity
            && let Some(evicted) = buffer.values.pop_front()
        {
            buffer.evicted = evicted.sequence;
        }
        buffer.values.push_back(observation.clone());
        drop(buffer);
        self.notify.notify_waiters();
        Ok(observation)
    }

    pub async fn read(
        &self,
        machine: Id,
        topic: &str,
        since: Option<u64>,
        limit: usize,
    ) -> ObservationPage {
        let buffer = self
            .buffers
            .read()
            .await
            .get(&(machine, topic.into()))
            .cloned();
        let Some(buffer) = buffer else {
            return ObservationPage {
                observations: vec![],
                cursor: since.unwrap_or(0),
                gap: since.is_some(),
            };
        };
        let buffer = buffer.lock().await;
        let gap = since
            .is_some_and(|cursor| cursor < buffer.evicted || (cursor != 0 && cursor < self.epoch));
        let observations: Vec<_> = if let Some(cursor) = since {
            buffer
                .values
                .iter()
                .filter(|v| v.sequence > cursor)
                .take(limit.min(self.capacity))
                .cloned()
                .collect()
        } else {
            buffer.values.back().cloned().into_iter().collect()
        };
        let cursor = observations
            .last()
            .map_or(since.unwrap_or(0), |v| v.sequence);
        ObservationPage {
            observations,
            cursor,
            gap,
        }
    }

    pub async fn check(&self, condition: &Condition) -> Result<bool> {
        let page = self
            .read(condition.machine, &condition.topic, None, 1)
            .await;
        Self::matches(condition, &page)
    }

    fn matches(condition: &Condition, page: &ObservationPage) -> Result<bool> {
        let Some(observation) = page.observations.last() else {
            return Ok(false);
        };
        if observation.captured_at > now().saturating_add(1000)
            || now().saturating_sub(observation.captured_at) > condition.max_age_ms
            || condition
                .after
                .is_some_and(|after| observation.captured_at < after)
        {
            return Ok(false);
        }
        let value = observation
            .value
            .pointer(&condition.pointer)
            .ok_or_else(|| {
                Error::Invalid(format!("observation has no value at {}", condition.pointer))
            })?;
        Ok(match condition.comparison {
            Comparison::Eq => value == &condition.value,
            Comparison::Ne | Comparison::Changed => value != &condition.value,
            Comparison::Lt | Comparison::Le | Comparison::Gt | Comparison::Ge => {
                let left = value.as_f64().ok_or_else(|| {
                    Error::Invalid("comparison requires numeric observations".into())
                })?;
                let right = condition
                    .value
                    .as_f64()
                    .ok_or_else(|| Error::Invalid("comparison requires a numeric value".into()))?;
                match condition.comparison {
                    Comparison::Lt => left < right,
                    Comparison::Le => left <= right,
                    Comparison::Gt => left > right,
                    _ => left >= right,
                }
            }
        })
    }

    pub async fn wait(
        &self,
        condition: &Condition,
        deadline: u64,
        cancel: &CancellationToken,
    ) -> Result<ObservationPage> {
        loop {
            let changed = self.notify.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            let page = self
                .read(condition.machine, &condition.topic, None, 1)
                .await;
            if Self::matches(condition, &page)? {
                return Ok(page);
            }
            tokio::select! {
                _ = cancel.cancelled() => return Err(Error::Cancelled),
                _ = tokio::time::sleep(Duration::from_millis(deadline.saturating_sub(now()))) => return Err(Error::Timeout("observation condition".into())),
                _ = changed => {}
            }
        }
    }
}

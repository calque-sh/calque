use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    sync::Mutex as StdMutex,
    time::{Duration, Instant},
};

use sync_protocol::{MAX_LONG_POLL_TIMEOUT_MS, MAX_PENDING_MUTATION_IDS};
use sync_types::MutationId;

// Outlives every stream that opened before the write.
pub(super) const REGISTRATION_LIFETIME: Duration =
    Duration::from_millis(MAX_LONG_POLL_TIMEOUT_MS as u64 + 30_000);

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(super) struct Writer {
    plan_id: String,
    client_instance_id: String,
    device_id: String,
}

impl Writer {
    pub(super) fn new(plan_id: &str, client_instance_id: &str, device_id: &str) -> Self {
        Self {
            plan_id: plan_id.to_owned(),
            client_instance_id: client_instance_id.to_owned(),
            device_id: device_id.to_owned(),
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
pub(super) struct RegistryFull;

#[derive(Default)]
pub(super) struct WriteRegistry {
    state: StdMutex<State>,
}

#[derive(Default)]
struct State {
    writers: HashMap<Writer, BTreeMap<MutationId, Instant>>,
    swept_at: Option<Instant>,
}

impl WriteRegistry {
    pub(super) fn register(
        &self,
        writer: &Writer,
        ids: &BTreeSet<MutationId>,
        now: Instant,
    ) -> Result<BTreeSet<MutationId>, RegistryFull> {
        let mut state = self.lock();
        state.sweep(now);
        let entries = state.writers.entry(writer.clone()).or_default();
        entries.retain(|_, registered| live(*registered, now));
        let added = ids
            .iter()
            .filter(|id| !entries.contains_key(*id))
            .cloned()
            .collect::<BTreeSet<_>>();
        if entries.len() + added.len() > MAX_PENDING_MUTATION_IDS {
            if entries.is_empty() {
                state.writers.remove(writer);
            }
            return Err(RegistryFull);
        }
        for id in ids {
            entries.insert(id.clone(), now);
        }
        Ok(added)
    }

    pub(super) fn registered(&self, writer: &Writer, now: Instant) -> BTreeSet<MutationId> {
        self.lock()
            .writers
            .get(writer)
            .map(|entries| {
                entries
                    .iter()
                    .filter(|(_, registered)| live(**registered, now))
                    .map(|(id, _)| id.clone())
                    .collect()
            })
            .unwrap_or_default()
    }

    pub(super) fn forget<'a>(
        &self,
        writer: &Writer,
        ids: impl IntoIterator<Item = &'a MutationId>,
    ) {
        let mut state = self.lock();
        let Some(entries) = state.writers.get_mut(writer) else {
            return;
        };
        for id in ids {
            entries.remove(id);
        }
        if entries.is_empty() {
            state.writers.remove(writer);
        }
    }

    pub(super) fn forget_acknowledged(&self, writer: &Writer, acknowledged: &[String]) {
        if acknowledged.is_empty() {
            return;
        }
        let ids = acknowledged
            .iter()
            .filter_map(|id| MutationId::new(id.clone()).ok())
            .collect::<Vec<_>>();
        self.forget(writer, &ids);
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, State> {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

impl State {
    fn sweep(&mut self, now: Instant) {
        if self
            .swept_at
            .is_some_and(|swept| now.saturating_duration_since(swept) < REGISTRATION_LIFETIME)
        {
            return;
        }
        self.writers.retain(|_, entries| {
            entries.retain(|_, registered| live(*registered, now));
            !entries.is_empty()
        });
        self.swept_at = Some(now);
    }
}

fn live(registered: Instant, now: Instant) -> bool {
    now.saturating_duration_since(registered) < REGISTRATION_LIFETIME
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ids(names: &[&str]) -> BTreeSet<MutationId> {
        names
            .iter()
            .map(|name| MutationId::new((*name).to_owned()).unwrap())
            .collect()
    }

    fn page() -> Writer {
        Writer::new("plan-1", "client-1", "device-1")
    }

    #[test]
    fn a_registered_id_is_registered_only_for_the_page_that_wrote_it() {
        let registry = WriteRegistry::default();
        let now = Instant::now();
        registry.register(&page(), &ids(&["m-1"]), now).unwrap();
        assert_eq!(registry.registered(&page(), now), ids(&["m-1"]));
        for other in [
            Writer::new("plan-2", "client-1", "device-1"),
            Writer::new("plan-1", "client-2", "device-1"),
            Writer::new("plan-1", "client-1", "device-2"),
        ] {
            assert!(registry.registered(&other, now).is_empty(), "{other:?}");
        }
    }

    #[test]
    fn an_id_is_registered_until_its_lifetime_ends() {
        let registry = WriteRegistry::default();
        let now = Instant::now();
        registry.register(&page(), &ids(&["m-1"]), now).unwrap();
        let last = now + REGISTRATION_LIFETIME - Duration::from_millis(1);
        assert_eq!(registry.registered(&page(), last), ids(&["m-1"]));
        assert!(registry
            .registered(&page(), now + REGISTRATION_LIFETIME)
            .is_empty());
    }

    #[test]
    fn registering_an_id_again_keeps_it_from_then_on() {
        let registry = WriteRegistry::default();
        let now = Instant::now();
        registry.register(&page(), &ids(&["m-1"]), now).unwrap();
        let resent = now + Duration::from_secs(60);
        let added = registry.register(&page(), &ids(&["m-1"]), resent).unwrap();
        assert!(added.is_empty());
        assert_eq!(
            registry.registered(&page(), now + REGISTRATION_LIFETIME),
            ids(&["m-1"])
        );
    }

    #[test]
    fn an_acknowledged_or_forgotten_id_is_no_longer_registered() {
        let registry = WriteRegistry::default();
        let now = Instant::now();
        registry
            .register(&page(), &ids(&["m-1", "m-2", "m-3"]), now)
            .unwrap();
        registry.forget_acknowledged(&page(), &["m-1".to_owned()]);
        registry.forget(&page(), &ids(&["m-2"]));
        assert_eq!(registry.registered(&page(), now), ids(&["m-3"]));
        registry.forget_acknowledged(
            &Writer::new("plan-1", "client-1", "device-2"),
            &["m-3".to_owned()],
        );
        assert_eq!(registry.registered(&page(), now), ids(&["m-3"]));
    }

    #[test]
    fn a_page_holds_at_most_as_many_ids_as_a_request_may_name() {
        let registry = WriteRegistry::default();
        let now = Instant::now();
        let full = (0..MAX_PENDING_MUTATION_IDS)
            .map(|index| MutationId::new(format!("m-{index}")).unwrap())
            .collect::<BTreeSet<_>>();
        assert_eq!(registry.register(&page(), &full, now).unwrap(), full);
        assert_eq!(
            registry.register(&page(), &ids(&["one-more"]), now),
            Err(RegistryFull)
        );
        assert_eq!(registry.registered(&page(), now), full);
        let resent = full.iter().take(3).cloned().collect();
        assert!(registry.register(&page(), &resent, now).unwrap().is_empty());
        let other = Writer::new("plan-1", "client-2", "device-1");
        registry.register(&other, &ids(&["one-more"]), now).unwrap();
        registry.forget(&page(), full.iter().take(1));
        registry
            .register(&page(), &ids(&["one-more"]), now)
            .unwrap();
    }

    #[test]
    fn an_expired_id_leaves_its_page_room_between_sweeps() {
        let registry = WriteRegistry::default();
        let start = Instant::now();
        let idle = Writer::new("plan-2", "client-2", "device-2");
        registry.register(&idle, &ids(&["m-1"]), start).unwrap();
        let written = start + Duration::from_secs(10);
        let full = (0..MAX_PENDING_MUTATION_IDS)
            .map(|index| MutationId::new(format!("m-{index}")).unwrap())
            .collect::<BTreeSet<_>>();
        registry.register(&page(), &full, written).unwrap();
        assert_eq!(
            registry.register(&page(), &ids(&["one-more"]), start + REGISTRATION_LIFETIME),
            Err(RegistryFull)
        );
        let expired = written + REGISTRATION_LIFETIME;
        registry
            .register(&page(), &ids(&["one-more"]), expired)
            .unwrap();
        assert_eq!(registry.registered(&page(), expired), ids(&["one-more"]));
    }

    #[test]
    fn an_expired_id_leaves_room_and_the_sweep_drops_idle_pages() {
        let registry = WriteRegistry::default();
        let now = Instant::now();
        let full = (0..MAX_PENDING_MUTATION_IDS)
            .map(|index| MutationId::new(format!("m-{index}")).unwrap())
            .collect::<BTreeSet<_>>();
        registry.register(&page(), &full, now).unwrap();
        let idle = Writer::new("plan-2", "client-2", "device-2");
        registry.register(&idle, &ids(&["m-1"]), now).unwrap();
        let later = now + REGISTRATION_LIFETIME;
        registry
            .register(&page(), &ids(&["one-more"]), later)
            .unwrap();
        assert_eq!(registry.registered(&page(), later), ids(&["one-more"]));
        assert!(!registry.lock().writers.contains_key(&idle));
    }
}

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;

use agent2api_provider_protocol as proto;
use tokio::sync::oneshot;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use super::monitor::Resources;
use super::{AcquireError, CapacityRejection, Class, Limits, Manager, RejectCounts, RejectReason};

pub(super) struct State {
    pub active: [usize; 7],
    pub memory: usize,
    pub waiters: Vec<Waiter>,
    pub queue_bytes: usize,
    pub rejected: u64,
    pub reject_counts: RejectCounts,
    sequence: u64,
    providers: [HashMap<String, usize>; 7],
    callers: [HashMap<String, usize>; 7],
}

impl Default for State {
    fn default() -> Self {
        Self {
            active: [0; 7],
            memory: 0,
            waiters: Vec::new(),
            queue_bytes: 0,
            rejected: 0,
            reject_counts: RejectCounts::default(),
            sequence: 0,
            providers: std::array::from_fn(|_| HashMap::new()),
            callers: std::array::from_fn(|_| HashMap::new()),
        }
    }
}

pub(super) struct Waiter {
    id: u64,
    class: Class,
    provider: String,
    caller: String,
    bytes: usize,
    deadline: Instant,
    tx: oneshot::Sender<Ticket>,
}

pub struct Ticket {
    manager: Arc<Manager>,
    class: Class,
    provider: String,
    caller: String,
    suppress_dispatch: bool,
}

impl Drop for Ticket {
    fn drop(&mut self) {
        let should_dispatch = {
            let mut state = self.manager.state.lock().unwrap_or_else(|error| error.into_inner());
            let index = self.class.index();
            state.active[index] = state.active[index].saturating_sub(1);
            decrement(&mut state.providers[index], self.provider.as_str());
            decrement(&mut state.callers[index], self.caller.as_str());
            !self.suppress_dispatch && !state.waiters.is_empty()
        };
        if should_dispatch {
            dispatch_for_manager(&self.manager, Some(self.class));
        }
    }
}

fn decrement(table: &mut HashMap<String, usize>, key: &str) {
    if let Some(count) = table.get_mut(key) {
        *count = count.saturating_sub(1);
        if *count == 0 {
            table.remove(key);
        }
    }
}

struct Waiting {
    manager: Arc<Manager>,
    id: u64,
    disarmed: bool,
}

impl Drop for Waiting {
    fn drop(&mut self) {
        if self.disarmed {
            return;
        }
        let mut state = self.manager.state.lock().unwrap_or_else(|error| error.into_inner());
        remove_waiter(&mut state, self.id);
    }
}

fn block_reason_with(
    state: &State,
    class: Class,
    provider: &str,
    limits: &Limits,
    provider_limits: &BTreeMap<String, usize>,
) -> Option<RejectReason> {
    if limits.memory_ceiling
        && matches!(
            class,
            Class::Conversation | Class::Image | Class::Background | Class::Request | Class::ImageRequest
        )
    {
        return Some(RejectReason::MemoryCeiling);
    }
    if limits.memory_pressure
        && matches!(class, Class::Image | Class::Background | Class::ImageRequest)
        && limits.for_class(class) == 0
    {
        return Some(RejectReason::MemoryPressure);
    }
    if limits.cpu_pressure
        && matches!(class, Class::Image | Class::Background | Class::ImageRequest)
        && limits.for_class(class) == 0
    {
        return Some(RejectReason::CpuPressure);
    }
    let idx = class.index();
    if state.active[idx] >= limits.for_class(class) {
        return Some(RejectReason::ConcurrencyLimit);
    }
    let count = state.providers[idx].get(provider).copied().unwrap_or(0);
    if class == Class::Background && count >= limits.background_per_provider {
        return Some(RejectReason::ProviderLimit);
    }
    if matches!(class, Class::Conversation | Class::Image)
        && provider_limits.get(provider).is_some_and(|limit| count >= *limit)
    {
        return Some(RejectReason::ProviderLimit);
    }
    None
}

fn pick_best_waiter_index(
    state: &State,
    limits: &Limits,
    provider_limits: &BTreeMap<String, usize>,
    only_class: Option<Class>,
    now: Instant,
) -> Option<usize> {
    state
        .waiters
        .iter()
        .enumerate()
        .filter(|(_, waiter)| {
            only_class.is_none_or(|c| waiter.class == c)
                && waiter.deadline > now
                && !waiter.tx.is_closed()
                && block_reason_with(state, waiter.class, &waiter.provider, limits, provider_limits).is_none()
        })
        .min_by_key(|(_, waiter)| {
            let caller_active = state.callers[waiter.class.index()]
                .get(waiter.caller.as_str())
                .copied()
                .unwrap_or(0);
            (caller_active, waiter.id)
        })
        .map(|(idx, _)| idx)
}

fn prune_closed_waiters(state: &mut State) {
    let mut i = 0;
    while i < state.waiters.len() {
        if state.waiters[i].tx.is_closed() {
            let removed = state.waiters.swap_remove(i);
            state.queue_bytes = state.queue_bytes.saturating_sub(removed.bytes);
        } else {
            i += 1;
        }
    }
}

fn dispatch_ready_locked(
    state: &mut State,
    manager: &Arc<Manager>,
    limits: &Limits,
    provider_limits: &BTreeMap<String, usize>,
    only_class: Option<Class>,
    now: Instant,
) -> Vec<(oneshot::Sender<Ticket>, Ticket)> {
    prune_closed_waiters(state);
    let mut handoffs = Vec::new();
    while let Some(index) = pick_best_waiter_index(state, limits, provider_limits, only_class, now) {
        let waiter = state.waiters.swap_remove(index);
        state.queue_bytes = state.queue_bytes.saturating_sub(waiter.bytes);
        let ticket = enter(state, manager.clone(), waiter.class, waiter.provider, waiter.caller);
        handoffs.push((waiter.tx, ticket));
    }
    handoffs
}

fn deliver_handoffs(
    manager: &Arc<Manager>,
    mut handoffs: Vec<(oneshot::Sender<Ticket>, Ticket)>,
    only_class: Option<Class>,
) {
    loop {
        if handoffs.is_empty() {
            return;
        }
        let mut any_dropped = false;
        for (tx, ticket) in handoffs {
            if let Err(mut returned) = tx.send(ticket) {
                returned.suppress_dispatch = true;
                drop(returned);
                any_dropped = true;
            }
        }
        if !any_dropped {
            return;
        }
        let (limits, _) = super::snapshot_inputs();
        let configured = crate::server::config::runtime_capacity::current();
        let now = Instant::now();
        let mut state = manager.state.lock().unwrap_or_else(|error| error.into_inner());
        if state.waiters.is_empty() {
            return;
        }
        handoffs = dispatch_ready_locked(
            &mut state,
            manager,
            &limits,
            &configured.settings.provider_limits,
            only_class,
            now,
        );
    }
}

fn dispatch_for_manager(manager: &Arc<Manager>, only_class: Option<Class>) {
    let (limits, _) = super::snapshot_inputs();
    let configured = crate::server::config::runtime_capacity::current();
    let now = Instant::now();
    let handoffs = {
        let mut state = manager.state.lock().unwrap_or_else(|error| error.into_inner());
        if state.waiters.is_empty() {
            return;
        }
        dispatch_ready_locked(
            &mut state,
            manager,
            &limits,
            &configured.settings.provider_limits,
            only_class,
            now,
        )
    };
    deliver_handoffs(manager, handoffs, only_class);
}

pub(super) fn dispatch_all() {
    dispatch_for_manager(super::manager(), None);
}

fn ensure_pressure_recheck(manager: &Arc<Manager>) {
    if manager
        .recheck_active
        .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
        .is_err()
    {
        return;
    }
    let Ok(handle) = tokio::runtime::Handle::try_current() else {
        manager.recheck_active.store(false, Ordering::Release);
        return;
    };
    let manager = manager.clone();
    handle.spawn(async move {
        loop {
            tokio::time::sleep(Duration::from_millis(250)).await;
            let empty = {
                let mut state = manager.state.lock().unwrap_or_else(|error| error.into_inner());
                prune_closed_waiters(&mut state);
                state.waiters.is_empty()
            };
            if empty {
                manager.recheck_active.store(false, Ordering::Release);
                let still_empty = {
                    let state = manager.state.lock().unwrap_or_else(|error| error.into_inner());
                    state.waiters.is_empty()
                };
                if still_empty
                    || manager
                        .recheck_active
                        .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
                        .is_err()
                {
                    break;
                }
                continue;
            }
            dispatch_for_manager(&manager, None);
        }
    });
}

fn enter(
    state: &mut State,
    manager: Arc<Manager>,
    class: Class,
    provider: String,
    caller: String,
) -> Ticket {
    let index = class.index();
    state.active[index] += 1;
    *state.providers[index].entry(provider.clone()).or_insert(0) += 1;
    *state.callers[index].entry(caller.clone()).or_insert(0) += 1;
    Ticket {
        manager,
        class,
        provider,
        caller,
        suppress_dispatch: false,
    }
}

fn remove_waiter(state: &mut State, id: u64) {
    if let Some(index) = state.waiters.iter().position(|waiter| waiter.id == id) {
        let waiter = state.waiters.swap_remove(index);
        state.queue_bytes = state.queue_bytes.saturating_sub(waiter.bytes);
    }
}

fn record_rejection(
    state: &mut State,
    reason: RejectReason,
    class: Class,
    waited: Duration,
    limits: &Limits,
    resources: Resources,
) -> CapacityRejection {
    state.rejected = state.rejected.saturating_add(1);
    state.reject_counts.record(reason);
    CapacityRejection {
        reason,
        class,
        waited_ms: waited.as_millis() as u64,
        active: state.active[class.index()],
        limit: limits.for_class(class),
        queued: state.waiters.len(),
        queue_limit: limits.queue_requests,
        queue_bytes: state.queue_bytes,
        queue_bytes_limit: limits.queue_bytes,
        available_bytes: resources.available_bytes,
        total_bytes: resources.total_bytes,
        used_bytes: resources.container_bytes.unwrap_or(resources.process_bytes),
        os_pressure_level: resources.os_pressure_level,
    }
}

pub async fn acquire_detailed(
    class: Class,
    provider: &str,
    caller: &str,
    bytes: usize,
    deadline: Instant,
    cancel: &CancellationToken,
) -> Result<Ticket, AcquireError> {
    let manager = super::manager().clone();
    let started = Instant::now();
    if cancel.is_cancelled() {
        return Err(AcquireError::Cancelled);
    }
    let (limits, resources) = super::snapshot_inputs();
    let configured = crate::server::config::runtime_capacity::current();
    let provider_limits = &configured.settings.provider_limits;
    if started >= deadline {
        let mut state = manager.state.lock().unwrap_or_else(|error| error.into_inner());
        let reason = block_reason_with(&state, class, provider, &limits, provider_limits)
            .unwrap_or(RejectReason::QueueTimeout);
        return Err(AcquireError::Rejected(record_rejection(
            &mut state,
            reason,
            class,
            Duration::ZERO,
            &limits,
            resources,
        )));
    }

    let (id, mut rx, last_reason, immediate_handoffs) = {
        let mut state = manager.state.lock().unwrap_or_else(|error| error.into_inner());
        if cancel.is_cancelled() {
            return Err(AcquireError::Cancelled);
        }
        // 先排空当前已可放行的同类别等待者，杜绝「空闲槽位存在却仍被旧队列堵死快路径」的锁护航活锁。
        let handoffs = if state.waiters.is_empty() {
            Vec::new()
        } else {
            dispatch_ready_locked(&mut state, &manager, &limits, provider_limits, Some(class), started)
        };
        let blocked = block_reason_with(&state, class, provider, &limits, provider_limits);
        if blocked.is_none() {
            let ticket = enter(&mut state, manager.clone(), class, provider.into(), caller.into());
            drop(state);
            deliver_handoffs(&manager, handoffs, Some(class));
            return Ok(ticket);
        }
        let reservation = bytes
            .saturating_add(provider.len())
            .saturating_add(caller.len())
            .saturating_add(256);
        let queue_reason = if state.waiters.len() >= limits.queue_requests {
            Some(RejectReason::QueueFull)
        } else if state.queue_bytes.saturating_add(reservation) > limits.queue_bytes {
            Some(RejectReason::QueueMemoryFull)
        } else {
            None
        };
        if let Some(reason) = queue_reason {
            let rejection = record_rejection(&mut state, reason, class, started.elapsed(), &limits, resources);
            drop(state);
            deliver_handoffs(&manager, handoffs, Some(class));
            return Err(AcquireError::Rejected(rejection));
        }
        state.sequence = state.sequence.wrapping_add(1);
        let id = state.sequence;
        let (tx, rx) = oneshot::channel();
        state.waiters.push(Waiter {
            id,
            class,
            provider: provider.into(),
            caller: caller.into(),
            bytes: reservation,
            deadline,
            tx,
        });
        state.queue_bytes += reservation;
        (id, rx, blocked, handoffs)
    };
    deliver_handoffs(&manager, immediate_handoffs, Some(class));
    ensure_pressure_recheck(&manager);

    let mut waiting = Waiting {
        manager: manager.clone(),
        id,
        disarmed: false,
    };

    tokio::select! {
        biased;
        res = &mut rx => {
            waiting.disarmed = true;
            if let Ok(ticket) = res {
                if cancel.is_cancelled() {
                    drop(ticket);
                    return Err(AcquireError::Cancelled);
                }
                return Ok(ticket);
            }
            let (limits, resources) = super::snapshot_inputs();
            let configured = crate::server::config::runtime_capacity::current();
            let mut state = manager.state.lock().unwrap_or_else(|error| error.into_inner());
            let reason = block_reason_with(&state, class, provider, &limits, &configured.settings.provider_limits)
                .or(last_reason)
                .unwrap_or(RejectReason::QueueTimeout);
            remove_waiter(&mut state, id);
            Err(AcquireError::Rejected(record_rejection(&mut state, reason, class, started.elapsed(), &limits, resources)))
        }
        _ = cancel.cancelled() => {
            if let Ok(ticket) = rx.try_recv() {
                waiting.disarmed = true;
                drop(ticket);
            }
            Err(AcquireError::Cancelled)
        }
        _ = tokio::time::sleep_until(deadline) => {
            if let Ok(ticket) = rx.try_recv() {
                waiting.disarmed = true;
                if cancel.is_cancelled() {
                    drop(ticket);
                    return Err(AcquireError::Cancelled);
                }
                return Ok(ticket);
            }
            let (limits, resources) = super::snapshot_inputs();
            let configured = crate::server::config::runtime_capacity::current();
            let mut state = manager.state.lock().unwrap_or_else(|error| error.into_inner());
            // 极窄窗口：若就在拿锁瞬间刚好完成移交，优先接受票据避免误报超时。
            if let Ok(ticket) = rx.try_recv() {
                waiting.disarmed = true;
                drop(state);
                if cancel.is_cancelled() {
                    drop(ticket);
                    return Err(AcquireError::Cancelled);
                }
                return Ok(ticket);
            }
            let reason = block_reason_with(&state, class, provider, &limits, &configured.settings.provider_limits)
                .or(last_reason)
                .unwrap_or(RejectReason::QueueTimeout);
            let rejection = record_rejection(&mut state, reason, class, started.elapsed(), &limits, resources);
            remove_waiter(&mut state, id);
            waiting.disarmed = true;
            Err(AcquireError::Rejected(rejection))
        }
    }
}

pub fn try_acquire(class: Class, provider: &str) -> Result<Ticket, proto::WireError> {
    let manager = super::manager().clone();
    let (limits, resources) = super::snapshot_inputs();
    let configured = crate::server::config::runtime_capacity::current();
    let mut state = manager.state.lock().unwrap_or_else(|error| error.into_inner());
    if let Some(reason) = block_reason_with(
        &state,
        class,
        provider,
        &limits,
        &configured.settings.provider_limits,
    ) {
        return Err(record_rejection(&mut state, reason, class, Duration::ZERO, &limits, resources).into_wire_error());
    }
    Ok(enter(
        &mut state,
        manager.clone(),
        class,
        provider.into(),
        super::caller(),
    ))
}

pub fn record_slot_rejection(class: Class, waited: Duration) -> CapacityRejection {
    let manager = super::manager().clone();
    let (limits, resources) = super::snapshot_inputs();
    let mut state = manager.state.lock().unwrap_or_else(|error| error.into_inner());
    record_rejection(&mut state, RejectReason::PluginSlotLimit, class, waited, &limits, resources)
}

pub fn provider_active(class: Class, provider: &str) -> usize {
    let state = super::manager()
        .state
        .lock()
        .unwrap_or_else(|error| error.into_inner());
    state.providers[class.index()]
        .get(provider)
        .copied()
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;
    use super::*;

    #[tokio::test]
    async fn direct_handoff_drains_heavy_queue_without_convoy_timeout() {
        // 隔离测试：用独立 Manager 验证 200 并发竞争 8 个槽位时零误超时、零槽位/队列内存泄漏。
        let mgr = Arc::new(Manager {
            state: Mutex::new(State::default()),
            recheck_active: std::sync::atomic::AtomicBool::new(false),
        });
        let limits = Limits {
            conversations: 1200,
            interactive: 8,
            background: 32,
            background_per_provider: 8,
            images: 16,
            connections: 4096,
            memory_bytes: 1024 * super::super::MIB,
            queue_requests: 2048,
            queue_bytes: 256 * super::super::MIB,
            queue_wait_seconds: 10,
            cpu_pressure: false,
            memory_pressure: false,
            memory_ceiling: false,
        };
        let provider_limits = BTreeMap::new();
        let now = Instant::now();
        let deadline = now + Duration::from_secs(5);

        let mut held = Vec::new();
        let mut rxs = Vec::new();
        {
            let mut state = mgr.state.lock().unwrap();
            for i in 0..8 {
                let mut t = enter(&mut state, mgr.clone(), Class::Interactive, "officeace".into(), format!("c{i}"));
                t.suppress_dispatch = true;
                held.push(t);
            }
            for i in 0..200 {
                let (tx, rx) = oneshot::channel();
                state.sequence += 1;
                let id = state.sequence;
                state.waiters.push(Waiter {
                    id,
                    class: Class::Interactive,
                    provider: "officeace".into(),
                    caller: format!("caller-{}", i % 4),
                    bytes: 1024,
                    deadline,
                    tx,
                });
                state.queue_bytes += 1024;
                rxs.push(rx);
            }
        }

        // 释放全部 8 个槽位，分波次驱动 dispatch_ready_locked，确认 200 个全部顺利移交且无泄漏
        drop(held);
        let mut completed = 0usize;
        let mut pending_rxs = rxs;
        while !pending_rxs.is_empty() {
            let handoffs = {
                let mut state = mgr.state.lock().unwrap();
                dispatch_ready_locked(&mut state, &mgr, &limits, &provider_limits, Some(Class::Interactive), Instant::now())
            };
            assert!(!handoffs.is_empty(), "must hand off up to 8 slots each wave");
            assert!(handoffs.len() <= 8);
            for (tx, mut t) in handoffs {
                t.suppress_dispatch = true;
                tx.send(t).ok().unwrap();
            }
            let mut still_pending = Vec::new();
            let mut received = Vec::new();
            for mut rx in pending_rxs {
                match rx.try_recv() {
                    Ok(ticket) => {
                        completed += 1;
                        received.push(ticket);
                    }
                    Err(oneshot::error::TryRecvError::Empty) => still_pending.push(rx),
                    Err(oneshot::error::TryRecvError::Closed) => panic!("waiter closed unexpectedly"),
                }
            }
            assert!(!received.is_empty());
            drop(received);
            pending_rxs = still_pending;
        }
        assert_eq!(completed, 200);
        let state = mgr.state.lock().unwrap();
        assert_eq!(state.active[Class::Interactive.index()], 0);
        assert_eq!(state.waiters.len(), 0);
        assert_eq!(state.queue_bytes, 0);
    }

    #[tokio::test]
    async fn acquire_detailed_concurrent_burst_has_zero_spurious_timeouts() {
        let cancel = CancellationToken::new();
        let mut handles = Vec::new();
        for i in 0..160usize {
            let cancel = cancel.clone();
            handles.push(tokio::spawn(async move {
                let deadline = Instant::now() + Duration::from_secs(5);
                let ticket = acquire_detailed(
                    Class::Interactive,
                    "officeace",
                    &format!("burst-caller-{}", i % 8),
                    1024,
                    deadline,
                    &cancel,
                )
                .await
                .expect("concurrent burst should not spuriously timeout");
                tokio::time::sleep(Duration::from_millis(2)).await;
                drop(ticket);
            }));
        }
        for handle in handles {
            handle.await.expect("task should not panic");
        }
    }

    #[tokio::test]
    async fn direct_handoff_respects_caller_fairness_and_cleans_cancelled_waiters() {
        let mgr = Arc::new(Manager {
            state: Mutex::new(State::default()),
            recheck_active: std::sync::atomic::AtomicBool::new(false),
        });
        let limits = Limits {
            conversations: 1200,
            interactive: 2,
            background: 32,
            background_per_provider: 8,
            images: 16,
            connections: 4096,
            memory_bytes: 1024 * super::super::MIB,
            queue_requests: 2048,
            queue_bytes: 256 * super::super::MIB,
            queue_wait_seconds: 10,
            cpu_pressure: false,
            memory_pressure: false,
            memory_ceiling: false,
        };
        let provider_limits = BTreeMap::new();
        let now = Instant::now();
        let deadline = now + Duration::from_secs(5);

        let (mut t1, mut t2, mut rx_heavy, rx_cancelled, rx_light);
        {
            let mut state = mgr.state.lock().unwrap();
            t1 = enter(&mut state, mgr.clone(), Class::Interactive, "officeace".into(), "heavy".into());
            t2 = enter(&mut state, mgr.clone(), Class::Interactive, "officeace".into(), "heavy".into());
            t1.suppress_dispatch = true;
            t2.suppress_dispatch = true;

            let (tx1, r1) = oneshot::channel();
            let (tx2, r2) = oneshot::channel();
            let (tx3, r3) = oneshot::channel();
            rx_heavy = r1;
            rx_cancelled = r2;
            rx_light = r3;

            state.waiters.push(Waiter { id: 1, class: Class::Interactive, provider: "officeace".into(), caller: "heavy".into(), bytes: 512, deadline, tx: tx1 });
            state.waiters.push(Waiter { id: 2, class: Class::Interactive, provider: "officeace".into(), caller: "cancelled".into(), bytes: 512, deadline, tx: tx2 });
            state.waiters.push(Waiter { id: 3, class: Class::Interactive, provider: "officeace".into(), caller: "light".into(), bytes: 512, deadline, tx: tx3 });
            state.queue_bytes = 1536;
        }
        // Drop cancelled receiver before dispatch
        drop(rx_cancelled);
        // Release 1 ticket from "heavy" (so "heavy" still has 1 active, "light" has 0 active)
        drop(t1);

        let handoffs = {
            let mut state = mgr.state.lock().unwrap();
            dispatch_ready_locked(&mut state, &mgr, &limits, &provider_limits, Some(Class::Interactive), Instant::now())
        };
        assert_eq!(handoffs.len(), 1);
        for (tx, mut t) in handoffs {
            t.suppress_dispatch = true;
            tx.send(t).ok().unwrap();
        }
        // "light" (0 active) must win over "heavy" (1 active), and "cancelled" must have been pruned!
        let won = rx_light.await.expect("light caller should be handed off first");
        assert_eq!(won.caller, "light");
        drop(won);
        drop(t2);
        assert!(rx_heavy.try_recv().is_err());

        let state = mgr.state.lock().unwrap();
        assert_eq!(state.waiters.len(), 1);
        assert_eq!(state.queue_bytes, 512);
    }
}

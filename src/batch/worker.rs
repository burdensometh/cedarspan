use super::Engine;
use crate::{Error, Result, Seq};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Condvar, Mutex, Weak};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

const MIN_PERIOD_MS: u64 = 10;
const MAX_PERIOD_MS: u64 = 600_000;
const MAX_WORK: usize = 64;

#[derive(Clone, Copy, Debug)]
pub struct Policy {
    pub period_ms: u64,
    pub flush_above: usize,
    pub compact_above: usize,
    pub max_work: usize,
}

impl Default for Policy {
    fn default() -> Self {
        Self {
            period_ms: 1_000,
            flush_above: 8 * 1024 * 1024,
            compact_above: 16,
            max_work: 4,
        }
    }
}

impl Policy {
    pub fn validate(self) -> Result<Self> {
        if !(MIN_PERIOD_MS..=MAX_PERIOD_MS).contains(&self.period_ms) {
            return Err(Error::Invalid("maintenance period out of range".into()));
        }
        if self.flush_above == 0 || self.flush_above > super::MAX_ACTIVE_BYTES {
            return Err(Error::Invalid("maintenance flush threshold out of range".into()));
        }
        if self.compact_above == 1 || self.compact_above > crate::version::MAX_TABLES {
            return Err(Error::Invalid("maintenance compaction threshold out of range".into()));
        }
        if !(1..=MAX_WORK).contains(&self.max_work) {
            return Err(Error::Invalid("maintenance work limit out of range".into()));
        }
        Ok(self)
    }

    fn period(self) -> Duration {
        Duration::from_millis(self.period_ms)
    }
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub enum Action {
    Flush,
    Compact,
}

impl Action {
    pub fn name(self) -> &'static str {
        match self {
            Self::Flush => "flush",
            Self::Compact => "compact",
        }
    }
}

#[derive(Debug)]
pub struct WorkEvent {
    pub turn: u64,
    pub family: String,
    pub action: Action,
    pub through: Option<Seq>,
    pub error: Option<&'static str>,
}

#[derive(Debug)]
pub struct Status {
    pub policy: Policy,
    pub paused: bool,
    pub sweeping: bool,
    pub requested: bool,
    pub turns: u64,
    pub successful: u64,
    pub rejected: u64,
    pub recent: Vec<Arc<WorkEvent>>,
}

struct Candidate {
    name: String,
    action: Action,
    urgency: usize,
    frontier: Seq,
}

#[derive(Default)]
struct Queue {
    recent_attempt: BTreeMap<(String, Action), u64>,
}

impl Queue {
    fn plan(&mut self, engine: &Engine, policy: Policy, turn: u64) -> Vec<Candidate> {
        let status = engine.status();
        let mut candidates = Vec::new();
        let mut live = BTreeSet::new();
        for family in status.families {
            live.insert(family.name.clone());
            // A quarantined family is never maintained: its published files
            // are not trustworthy until an operator repairs the store.
            if family.quarantined.is_some() {
                continue;
            }
            // A full run list is repaired before trying to flush this family.
            if family.tables >= crate::version::MAX_TABLES
                || (policy.compact_above > 0 && family.tables >= policy.compact_above)
            {
                candidates.push(Candidate {
                    name: family.name,
                    action: Action::Compact,
                    urgency: family.tables,
                    frontier: family.frontier,
                });
            } else if family.active_bytes >= policy.flush_above {
                candidates.push(Candidate {
                    name: family.name,
                    action: Action::Flush,
                    urgency: family.active_bytes,
                    frontier: family.frontier,
                });
            }
        }
        self.recent_attempt.retain(|(name, _), _| live.contains(name));
        candidates.sort_by(|a, b| {
            let previous = |job: &Candidate| {
                self.recent_attempt.get(&(job.name.clone(), job.action)).copied().unwrap_or(0)
            };
            previous(a).cmp(&previous(b))
                .then_with(|| a.frontier.cmp(&b.frontier))
                .then_with(|| b.urgency.cmp(&a.urgency))
                .then_with(|| a.name.cmp(&b.name))
        });
        candidates.truncate(policy.max_work);
        for candidate in &candidates {
            self.recent_attempt.insert((candidate.name.clone(), candidate.action), turn);
        }
        candidates
    }
}

struct State {
    policy: Policy,
    requested: bool,
    paused: bool,
    sweeping: bool,
    stop: bool,
    turns: u64,
    successful: u64,
    rejected: u64,
    last_change: Instant,
    recent: std::collections::VecDeque<Arc<WorkEvent>>,
}

impl State {
    fn new(policy: Policy) -> Self {
        Self {
            policy,
            requested: false,
            paused: false,
            sweeping: false,
            stop: false,
            turns: 0,
            successful: 0,
            rejected: 0,
            last_change: Instant::now(),
            recent: std::collections::VecDeque::new(),
        }
    }

    fn record(&mut self, event: WorkEvent) {
        if event.error.is_some() {
            self.rejected = self.rejected.saturating_add(1);
        } else {
            self.successful = self.successful.saturating_add(1);
        }
        if self.recent.len() == 24 {
            self.recent.pop_front();
        }
        self.recent.push_back(Arc::new(event));
    }
}

pub struct Supervisor {
    state: Mutex<State>,
    changed: Condvar,
}

impl Supervisor {
    fn new(policy: Policy) -> Self {
        Self {
            state: Mutex::new(State::new(policy)),
            changed: Condvar::new(),
        }
    }

    pub fn status(&self) -> Status {
        let state = self.state.lock().unwrap();
        Status {
            policy: state.policy,
            paused: state.paused,
            sweeping: state.sweeping,
            requested: state.requested,
            turns: state.turns,
            successful: state.successful,
            rejected: state.rejected,
            recent: state.recent.iter().cloned().collect(),
        }
    }

    pub fn update(&self, policy: Policy) -> Result<()> {
        let policy = policy.validate()?;
        let mut state = self.state.lock().unwrap();
        state.policy = policy;
        state.last_change = Instant::now();
        self.changed.notify_all();
        Ok(())
    }

    pub fn schedule(&self) {
        let mut state = self.state.lock().unwrap();
        state.requested = true;
        self.changed.notify_all();
    }

    pub fn pause(&self, paused: bool) {
        let mut state = self.state.lock().unwrap();
        state.paused = paused;
        self.changed.notify_all();
    }

    fn stop(&self) {
        let mut state = self.state.lock().unwrap();
        state.stop = true;
        self.changed.notify_all();
    }

    fn next(&self, mut done_at: Instant) -> Option<(Policy, u64)> {
        let mut state = self.state.lock().unwrap();
        loop {
            if state.stop {
                return None;
            }
            if state.paused {
                state = self.changed.wait(state).unwrap();
                done_at = Instant::now();
                continue;
            }
            let elapsed = done_at.max(state.last_change).elapsed();
            if state.requested || elapsed >= state.policy.period() {
                state.requested = false;
                state.sweeping = true;
                state.turns = state.turns.saturating_add(1);
                return Some((state.policy, state.turns));
            }
            let wait = state.policy.period() - elapsed;
            let (updated, _) = self.changed.wait_timeout(state, wait).unwrap();
            state = updated;
        }
    }

    fn can_continue(&self) -> bool {
        let state = self.state.lock().unwrap();
        !state.stop && !state.paused
    }

    fn record(&self, event: WorkEvent) {
        self.state.lock().unwrap().record(event);
    }

    fn end_sweep(&self) {
        self.state.lock().unwrap().sweeping = false;
    }
}

pub struct Worker {
    control: Arc<Supervisor>,
    thread: Option<JoinHandle<()>>,
    engine: Weak<Engine>,
}

impl Worker {
    pub fn start(engine: &Arc<Engine>, policy: Policy) -> Result<Self> {
        let policy = policy.validate()?;
        let control = Arc::new(Supervisor::new(policy));
        let engine = Arc::downgrade(engine);
        let worker_control = control.clone();
        let worker_engine = engine.clone();
        let thread = thread::Builder::new()
            .name("cedar-maintenance".into())
            .spawn(move || run(worker_engine, worker_control))?;
        Ok(Self { control, thread: Some(thread), engine })
    }

    pub fn control(&self) -> Arc<Supervisor> {
        self.control.clone()
    }
}

impl Drop for Worker {
    fn drop(&mut self) {
        self.control.stop();
        if let Some(engine) = self.engine.upgrade() {
            engine.control.disable_pause();
        }
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

fn run(engine: Weak<Engine>, control: Arc<Supervisor>) {
    let mut last = Instant::now();
    let mut queue = Queue::default();
    while let Some((policy, turn)) = control.next(last) {
        let Some(engine) = engine.upgrade() else {
            control.end_sweep();
            break;
        };
        for candidate in queue.plan(&engine, policy, turn) {
            if !control.can_continue() {
                break;
            }
            let result = match candidate.action {
                Action::Flush => engine.flush(&candidate.name).map(|done| done.through),
                Action::Compact => engine.compact(&candidate.name).map(|done| done.through),
            };
            let (through, error) = match result {
                Ok(through) => (Some(through), None),
                Err(error) => (None, Some(error.code())),
            };
            control.record(WorkEvent {
                turn,
                family: candidate.name,
                action: candidate.action,
                through,
                error,
            });
        }
        control.end_sweep();
        last = Instant::now();
    }
}

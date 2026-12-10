use crate::{Error, Result};
use std::fmt;
use std::str::FromStr;
use std::sync::{Condvar, Mutex};

pub const CRASH_EXIT: i32 = 86;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Stage {
    WalPartial,
    WalPrepare,
    WalSync,
    TableReady,
    ManifestSync,
    FeedSync,
    /// Retirement has published its manifest generation and switched the live
    /// name binding; the command reply has not been sent yet.
    Retire,
    RetireManifest,
    RetireSync,
    RetireFamily,
}

impl fmt::Display for Stage {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::WalPartial => "wal-partial",
            Self::WalPrepare => "wal-prepare",
            Self::WalSync => "wal-sync",
            Self::TableReady => "table-ready",
            Self::ManifestSync => "manifest-sync",
            Self::FeedSync => "feed-sync",
            Self::Retire => "retire",
            Self::RetireManifest => "retire-manifest",
            Self::RetireSync => "retire-sync",
            Self::RetireFamily => "retire-family",
        })
    }
}

impl FromStr for Stage {
    type Err = Error;

    fn from_str(name: &str) -> Result<Self> {
        match name.to_ascii_lowercase().as_str() {
            "wal-partial" => Ok(Self::WalPartial),
            "wal-prepare" => Ok(Self::WalPrepare),
            "wal-sync" => Ok(Self::WalSync),
            "table-ready" => Ok(Self::TableReady),
            "manifest-sync" => Ok(Self::ManifestSync),
            "feed-sync" => Ok(Self::FeedSync),
            "retire" | "retirement" | "decommission" => Ok(Self::Retire),
            "retire-manifest" | "retire-commit" => Ok(Self::RetireManifest),
            "retire-sync" => Ok(Self::RetireSync),
            "retire-family" | "family-retire" | "drop-family" => Ok(Self::RetireFamily),
            _ => Err(Error::Invalid(format!("unknown storage boundary {name}"))),
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub struct Rule {
    pub stage: Stage,
    pub remaining: u64,
}

impl FromStr for Rule {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self> {
        let (stage, count) = value.split_once(':').unwrap_or((value, "1"));
        let remaining = count.parse().map_err(|_| Error::Invalid("invalid boundary count".into()))?;
        if remaining == 0 {
            return Err(Error::Invalid("boundary count must be positive".into()));
        }
        Ok(Self { stage: stage.parse()?, remaining })
    }
}

fn take_hit(slot: &mut Option<Rule>, stage: Stage) -> bool {
    let Some(rule) = slot.as_mut().filter(|rule| rule.stage == stage) else {
        return false;
    };
    rule.remaining -= 1;
    if rule.remaining > 0 {
        return false;
    }
    *slot = None;
    true
}

#[derive(Default)]
struct State {
    crash: Option<Rule>,
    pause: Option<Rule>,
    waiting: Option<Stage>,
}

#[derive(Default)]
pub struct Control {
    state: Mutex<State>,
    changed: Condvar,
}

impl Control {
    pub fn new(crash: Option<Rule>, pause: Option<Rule>) -> Result<Self> {
        if pause.is_some_and(|rule| rule.stage == Stage::WalPartial) {
            return Err(Error::Invalid("wal-partial is an exit boundary only".into()));
        }
        Ok(Self {
            state: Mutex::new(State { crash, pause, waiting: None }),
            changed: Condvar::new(),
        })
    }

    pub fn partial_write_requested(&self) -> bool {
        take_hit(&mut self.state.lock().unwrap().crash, Stage::WalPartial)
    }

    pub fn must_sync_prepare(&self) -> bool {
        let state = self.state.lock().unwrap();
        [state.crash, state.pause].into_iter().flatten()
            .any(|rule| rule.stage == Stage::WalPrepare && rule.remaining == 1)
    }

    pub fn crash_now(stage: Stage) -> ! {
        eprintln!("cedarspan: controlled process exit at {stage}");
        std::process::exit(CRASH_EXIT);
    }

    pub fn at(&self, stage: Stage) {
        let mut state = self.state.lock().unwrap();
        if take_hit(&mut state.crash, stage) {
            Self::crash_now(stage);
        }
        if take_hit(&mut state.pause, stage) {
            state.waiting = Some(stage);
            drop(self.changed.wait_while(state, |state| state.waiting.is_some()).unwrap());
        }
    }

    pub fn paused_at(&self) -> Option<Stage> {
        self.state.lock().unwrap().waiting
    }

    pub fn resume(&self) -> bool {
        let mut state = self.state.lock().unwrap();
        let was_paused = state.waiting.take().is_some();
        self.changed.notify_all();
        was_paused
    }

    pub(crate) fn disable_pause(&self) {
        let mut state = self.state.lock().unwrap();
        state.pause = None;
        state.waiting = None;
        self.changed.notify_all();
    }
}

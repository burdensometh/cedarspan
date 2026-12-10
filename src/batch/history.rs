use super::Engine;
use super::model::Commit;
use crate::{Error, Result, Seq};
use std::collections::BTreeSet;
use std::sync::Arc;

pub const MAX_HISTORY_PAGE: usize = 256;
const HISTORY_BYTES: usize = 1024 * 1024;

#[derive(Debug)]
pub struct HistoryPage {
    /// Position scanned through; the next page's exclusive cursor.
    pub after: Seq,
    /// Effective inclusive cutoff of this verification run.
    pub through: Seq,
    /// Sequence published to clients when the page was captured.
    pub observed: Seq,
    pub more: bool,
    pub commits: Vec<Arc<Commit>>,
}

/// Estimated encoded size of one commit on the wire, mirroring the feed's budget.
fn cost(commit: &Commit) -> usize {
    96 + commit.request.writes.iter().map(|write| {
        64 + write.family.len() + 2 * (write.key.len() + write.value.as_ref().map_or(0, Vec::len))
    }).sum::<usize>()
}

impl Engine {
    /// Read-only page of the committed history for operational verification.
    ///
    /// The window `(after, through]` is bounded by the sequence published to
    /// clients, never by what the WAL already holds on disk, so a batch that
    /// is not yet public cannot appear. When `through` is omitted the current
    /// published sequence is pinned and reported, letting a caller keep one
    /// fixed cutoff across pages while commits, segment rolls and flushes
    /// continue. A batch matched by the family selection is returned whole.
    ///
    /// The scan performs no I/O and never touches the writer, feed or
    /// maintenance locks, so a failed page cannot disturb an active store.
    pub fn history(
        &self,
        after: Seq,
        through: Option<Seq>,
        selectors: &[String],
        limit: usize,
    ) -> Result<HistoryPage> {
        if !(1..=MAX_HISTORY_PAGE).contains(&limit) {
            return Err(Error::Invalid("history page limit out of range".into()));
        }
        let observed = *self.visible.lock().unwrap();
        if after > observed {
            return Err(Error::Invalid("history cursor beyond published commits".into()));
        }
        let through = through.map_or(observed, |through| through.min(observed));
        if through < after {
            return Err(Error::Invalid("history lower cutoff exceeds upper cutoff".into()));
        }
        let state = self.state.read().unwrap();
        let mut selection = BTreeSet::new();
        for family in selectors {
            selection.insert(state.family_id(family)?);
        }
        let first = state.history.partition_point(|commit| commit.seq <= after);
        let mut commits = Vec::new();
        let mut bytes = 0;
        let mut scanned = after;
        for commit in state.history[first..].iter().take_while(|commit| commit.seq <= through) {
            if selection.is_empty() || commit.changes.iter().any(|change| selection.contains(&change.family)) {
                let estimated = cost(commit);
                if !commits.is_empty() && (commits.len() >= limit || bytes + estimated > HISTORY_BYTES) {
                    break;
                }
                commits.push(commit.clone());
                bytes += estimated;
            }
            scanned = commit.seq;
        }
        Ok(HistoryPage { after: scanned, through, observed, more: scanned < through, commits })
    }
}

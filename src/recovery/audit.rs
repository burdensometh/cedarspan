use super::{Owner, Scanned, scan};
use crate::batch::model::{Commit, Test};
use crate::family::{Cell, Rows};
use crate::feed::catalog::Subscriber;
use crate::version::{Manifest, validate_name};
use crate::{Error, FamilyId, Result, Seq};
use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::Path;
use std::sync::Arc;

pub const MAX_AUDIT_PAGE: usize = 256;

fn read(root: &Path) -> Result<Scanned> {
    let manifest = Manifest::load(root)?
        .ok_or_else(|| Error::Missing("storage manifest does not exist".into()))?;
    scan(root, manifest)
}

#[derive(Debug, Default)]
pub struct ReplayAudit {
    pub commits: usize,
    pub writes: usize,
    pub conditions: usize,
    pub deletions: usize,
    pub live: usize,
    pub tombstones: usize,
}

type Contents = BTreeMap<FamilyId, Rows>;

fn lookup<'a>(contents: &'a Contents, id: FamilyId, key: &[u8]) -> Option<&'a Cell> {
    contents.get(&id).and_then(|family| family.get(key))
}

/// Resolves a family name recorded in a condition to the stable identity it was
/// bound to at a given commit sequence. Retire-and-recreate lets one name have
/// several generations; each retired generation's `retired_at` is the global
/// commit boundary that ends its era.
struct NameIndex {
    generations: BTreeMap<String, Vec<Generation>>,
}

struct Generation {
    id: FamilyId,
    boundary: Seq,
}

impl NameIndex {
    fn from_manifest(manifest: &Manifest) -> Self {
        let mut generations: BTreeMap<String, Vec<Generation>> = BTreeMap::new();
        // `Manifest.families` is keyed by id, so each vector is allocation ordered.
        for family in manifest.families.values() {
            generations.entry(family.name.clone()).or_default().push(Generation {
                id: family.id,
                boundary: if family.retired { family.retired_at } else { Seq::MAX },
            });
        }
        Self { generations }
    }

    fn resolve(&self, name: &str, seq: Seq) -> Option<FamilyId> {
        let generations = self.generations.get(name)?;
        for generation in generations {
            if seq <= generation.boundary {
                return Some(generation.id);
            }
        }
        generations.last().map(|generation| generation.id)
    }
}

fn replay(history: &[Arc<Commit>], names: &NameIndex) -> Result<(ReplayAudit, Contents)> {
    let mut contents = Contents::new();
    let mut audit = ReplayAudit::default();
    for commit in history {
        for condition in &commit.request.checks {
            let family = names.resolve(&condition.family, commit.seq)
                .ok_or_else(|| Error::Corrupt(format!("unknown condition family in commit {}", commit.seq)))?;
            let cell = lookup(&contents, family, &condition.key);
            let valid = match &condition.test {
                Test::Missing => cell.is_none_or(|cell| cell.value.is_none()),
                Test::Value(expected) => cell.and_then(|cell| cell.value.as_ref()) == Some(expected),
                Test::Revision(expected) => cell.is_some_and(|cell| cell.seq == *expected),
            };
            if !valid {
                return Err(Error::Corrupt(format!("unsatisfied recorded condition at commit {}", commit.seq)));
            }
            audit.conditions += 1;
        }
        for change in &commit.changes {
            let cell = Cell { seq: commit.seq, value: change.value.clone() };
            contents.entry(change.family).or_default().insert(change.key.clone(), cell);
            audit.deletions += change.value.is_none() as usize;
            audit.writes += 1;
        }
        audit.commits += 1;
    }
    for cell in contents.values().flat_map(Rows::values) {
        if cell.value.is_some() {
            audit.live += 1;
        } else {
            audit.tombstones += 1;
        }
    }
    Ok((audit, contents))
}

fn names(scanned: &Scanned) -> BTreeMap<&str, FamilyId> {
    scanned.manifest.active().map(|family| (family.name.as_str(), family.id)).collect()
}

pub(super) fn verify_replay(scanned: &Scanned) -> Result<ReplayAudit> {
    let names = NameIndex::from_manifest(&scanned.manifest);
    replay(&scanned.inventory.commits, &names).map(|(audit, _)| audit)
}

#[derive(Debug)]
pub struct LogWindow {
    pub latest: Seq,
    pub scanned_through: Seq,
    pub more: bool,
    pub commits: Vec<Arc<Commit>>,
}

pub fn log_window(
    root: &Path,
    after: Seq,
    through: Option<Seq>,
    families: &[String],
    limit: usize,
) -> Result<LogWindow> {
    if !(1..=MAX_AUDIT_PAGE).contains(&limit) {
        return Err(Error::Invalid("log page limit out of range".into()));
    }
    if through.is_some_and(|through| through < after) {
        return Err(Error::Invalid("log lower cutoff exceeds upper cutoff".into()));
    }
    let _owner = Owner::acquire(root, false)?;
    let scanned = read(root)?;
    let latest = scanned.report.latest;
    if after > latest {
        return Err(Error::Invalid("log cursor beyond durable history".into()));
    }
    let available = names(&scanned);
    let mut selection = BTreeSet::new();
    for family in families {
        if !validate_name(family) {
            return Err(Error::Invalid("invalid log family name".into()));
        }
        let id = available.get(family.as_str()).ok_or_else(|| Error::Missing(format!("no family {family}")))?;
        if !selection.insert(*id) {
            return Err(Error::Invalid("repeated log family name".into()));
        }
    }
    let history = &scanned.inventory.commits;
    let end = through.map_or(latest, |through| through.min(latest));
    let first = history.partition_point(|commit| commit.seq <= after);
    let available = history[first..].iter().take_while(|commit| commit.seq <= end);
    let mut commits = Vec::new();
    let mut scanned_through = after;
    for commit in available {
        if selection.is_empty() || commit.changes.iter().any(|change| selection.contains(&change.family)) {
            if commits.len() == limit {
                break;
            }
            commits.push(commit.clone());
        }
        scanned_through = commit.seq;
    }
    Ok(LogWindow { latest, scanned_through, more: scanned_through < end, commits })
}

#[derive(Debug)]
pub struct FamilyDelta {
    pub name: String,
    pub left_id: Option<FamilyId>,
    pub right_id: Option<FamilyId>,
    pub left_frontier: Option<Seq>,
    pub right_frontier: Option<Seq>,
    pub only_left: usize,
    pub only_right: usize,
    pub different: usize,
    pub first_difference: Option<Vec<u8>>,
}

impl FamilyDelta {
    fn see(&mut self, key: &[u8], left: Option<&Cell>, right: Option<&Cell>) {
        match (left, right) {
            (Some(left), Some(right)) if left == right => return,
            (Some(_), Some(_)) => self.different += 1,
            (Some(_), None) => self.only_left += 1,
            (None, Some(_)) => self.only_right += 1,
            (None, None) => return,
        }
        if self.first_difference.as_deref().is_none_or(|old| key < old) {
            self.first_difference = Some(key.to_vec());
        }
    }
}

#[derive(Debug)]
pub struct SubscriptionDelta {
    pub name: String,
    pub left_cursor: Option<Seq>,
    pub right_cursor: Option<Seq>,
    pub left_pending: Option<u64>,
    pub right_pending: Option<u64>,
    pub same: bool,
}

#[derive(Debug)]
pub struct Comparison {
    pub left_latest: Seq,
    pub right_latest: Seq,
    pub common_through: Seq,
    pub divergent: Option<Seq>,
    pub families: Vec<FamilyDelta>,
    pub subscriptions: Vec<SubscriptionDelta>,
}

impl Comparison {
    pub fn left_is_prefix(&self) -> bool {
        self.divergent.is_none() && self.left_latest <= self.right_latest
            && self.families.iter().all(|family| {
                family.left_id.is_none() || family.left_id == family.right_id
            })
    }
}

fn family_delta(
    name: String,
    left: &Scanned,
    right: &Scanned,
    left_contents: &Contents,
    right_contents: &Contents,
    left_id: Option<FamilyId>,
    right_id: Option<FamilyId>,
) -> FamilyDelta {
    let mut delta = FamilyDelta {
        name,
        left_id,
        right_id,
        left_frontier: left_id.map(|id| left.manifest.families[&id].frontier),
        right_frontier: right_id.map(|id| right.manifest.families[&id].frontier),
        only_left: 0,
        only_right: 0,
        different: 0,
        first_difference: None,
    };
    let left = left_id.and_then(|id| left_contents.get(&id));
    let right = right_id.and_then(|id| right_contents.get(&id));
    for (key, cell) in left.into_iter().flat_map(Rows::iter) {
        delta.see(key, Some(cell), right.and_then(|rows| rows.get(key)));
    }
    for (key, cell) in right.into_iter().flat_map(Rows::iter) {
        if left.is_none_or(|rows| !rows.contains_key(key)) {
            delta.see(key, None, Some(cell));
        }
    }
    delta
}

fn equivalent(left: &Subscriber, right: &Subscriber) -> bool {
    left.cursor == right.cursor && left.last_ack == right.last_ack && left.families == right.families
        && match (&left.pending, &right.pending) {
            (None, None) => true,
            (Some(left), Some(right)) => {
                left.id == right.id && left.through == right.through && left.sequences == right.sequences
            }
            _ => false,
        }
}

fn subscription_deltas(left: &Scanned, right: &Scanned) -> Vec<SubscriptionDelta> {
    let left = &left.catalog.subscriptions;
    let right = &right.catalog.subscriptions;
    let names: BTreeSet<_> = left.keys().chain(right.keys()).collect();
    names.into_iter().map(|name| {
        let a = left.get(name);
        let b = right.get(name);
        SubscriptionDelta {
            name: name.to_string(),
            left_cursor: a.map(|sub| sub.cursor),
            right_cursor: b.map(|sub| sub.cursor),
            left_pending: a.and_then(|sub| sub.pending.as_ref().map(|offer| offer.id)),
            right_pending: b.and_then(|sub| sub.pending.as_ref().map(|offer| offer.id)),
            same: a.zip(b).is_some_and(|(a, b)| equivalent(a, b)),
        }
    }).collect()
}

pub fn compare(left: &Path, right: &Path) -> Result<Comparison> {
    let left = fs::canonicalize(left)?;
    let right = fs::canonicalize(right)?;
    if left == right {
        return Err(Error::Invalid("comparison requires two independent directories".into()));
    }
    let _left = Owner::acquire(&left, false)?;
    let _right = Owner::acquire(&right, false)?;
    let left = read(&left)?;
    let right = read(&right)?;
    super::inspect_projection(&left.families, &left.inventory.commits)?;
    super::inspect_projection(&right.families, &right.inventory.commits)?;
    let left_names = names(&left);
    let right_names = names(&right);
    let left_index = NameIndex::from_manifest(&left.manifest);
    let right_index = NameIndex::from_manifest(&right.manifest);
    let (_, left_contents) = replay(&left.inventory.commits, &left_index)?;
    let (_, right_contents) = replay(&right.inventory.commits, &right_index)?;

    let mut common_through = 0;
    let mut divergent = None;
    for (left, right) in left.inventory.commits.iter().zip(&right.inventory.commits) {
        if left != right {
            divergent = Some(left.seq);
            break;
        }
        common_through = left.seq;
    }
    let all: BTreeSet<_> = left_names.keys().chain(right_names.keys()).copied().collect();
    let families = all.into_iter().map(|name| {
        family_delta(
            name.to_owned(), &left, &right, &left_contents, &right_contents,
            left_names.get(name).copied(), right_names.get(name).copied(),
        )
    }).collect();
    Ok(Comparison {
        left_latest: left.report.latest,
        right_latest: right.report.latest,
        common_through,
        divergent,
        families,
        subscriptions: subscription_deltas(&left, &right),
    })
}

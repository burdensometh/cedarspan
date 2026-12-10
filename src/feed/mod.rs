pub mod catalog;

use self::catalog::{Catalog, MAX_DELIVERY, MAX_SUBSCRIPTIONS, Offer, Subscriber};
use crate::batch::model::Commit;
use crate::version::validate_name;
use crate::{Error, FamilyId, Result, Seq};
use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::sync::Arc;

const INSPECT_LIMIT: usize = 4096;
const DELIVERY_BYTES: usize = 512 * 1024;

#[derive(Clone, Debug)]
pub struct Delivery {
    pub id: Option<u64>,
    pub through: Seq,
    pub observed: Seq,
    pub commits: Vec<Arc<Commit>>,
}

#[derive(Clone, Copy, Debug)]
pub struct Confirmation {
    pub cursor: Seq,
    pub duplicate: bool,
}

#[derive(Clone, Copy, Debug)]
pub enum Start {
    After(Seq),
    Latest,
}

pub struct PlannedPoll {
    pub delivery: Delivery,
    catalog: Option<Catalog>,
}

pub struct Book {
    root: PathBuf,
    catalog: Catalog,
}

fn missing(name: &str) -> Error {
    Error::Missing(format!("no subscription {name}"))
}

fn index_after(cursor: Seq) -> Result<usize> {
    usize::try_from(cursor).map_err(|_| Error::Limit("history index out of range".into()))
}

fn select_commit(history: &[Arc<Commit>], seq: Seq) -> Result<&Arc<Commit>> {
    let position = index_after(seq - 1)?;
    history.get(position).filter(|commit| commit.seq == seq)
        .ok_or_else(|| Error::Corrupt(format!("delivery references missing commit {seq}")))
}

fn matches(sub: &Subscriber, commit: &Commit) -> bool {
    sub.families.is_empty() || commit.changes.iter().any(|change| sub.families.contains(&change.family))
}

fn cost(commit: &Commit) -> usize {
    96 + commit.request.writes.iter().zip(&commit.changes).map(|(write, change)| {
        let prior = match &change.prior {
            crate::batch::model::Prior::Absent => 0,
            crate::batch::model::Prior::Value(value) => value.as_ref().map_or(0, Vec::len),
        };
        64 + write.family.len() + 2 * (write.key.len() + write.value.as_ref().map_or(0, Vec::len))
            + 2 * prior + 2
    }).sum::<usize>()
}

impl Book {
    pub fn new(root: &Path, catalog: Catalog) -> Self {
        Self { root: root.to_owned(), catalog }
    }

    fn publish(&mut self, catalog: Catalog) -> Result<()> {
        catalog.save(&self.root)?;
        self.catalog = catalog;
        Ok(())
    }

    pub fn subscribe(&mut self, name: &str, families: BTreeSet<FamilyId>, start: Start, high: Seq) -> Result<Seq> {
        if !validate_name(name) {
            return Err(Error::Invalid("invalid subscription name".into()));
        }
        if self.catalog.subscriptions.contains_key(name) {
            return Err(Error::Conflict(format!("subscription {name} already exists")));
        }
        if self.catalog.subscriptions.len() >= MAX_SUBSCRIPTIONS {
            return Err(Error::Limit("subscription limit reached".into()));
        }
        let cursor = match start {
            Start::Latest => high,
            Start::After(seq) if seq <= high => seq,
            Start::After(_) => return Err(Error::Invalid("subscription start beyond latest commit".into())),
        };
        let sub = Subscriber { name: name.to_owned(), families, cursor, last_ack: 0, pending: None };
        let mut catalog = self.catalog.clone();
        catalog.subscriptions.insert(name.to_owned(), sub);
        self.publish(catalog)?;
        Ok(cursor)
    }

    pub fn unsubscribe(&mut self, name: &str) -> Result<()> {
        let mut catalog = self.catalog.clone();
        if catalog.subscriptions.remove(name).is_none() {
            return Err(missing(name));
        }
        self.publish(catalog)
    }

    pub fn subscribers(&self) -> impl Iterator<Item = &Subscriber> {
        self.catalog.subscriptions.values()
    }

    pub fn plan_poll(&self, name: &str, limit: usize, history: &[Arc<Commit>]) -> Result<PlannedPoll> {
        if limit == 0 || limit > MAX_DELIVERY {
            return Err(Error::Invalid("delivery limit out of range".into()));
        }
        let sub = self.catalog.subscriptions.get(name).ok_or_else(|| missing(name))?;
        let observed = history.last().map_or(0, |commit| commit.seq);
        if let Some(offer) = &sub.pending {
            let commits = offer.sequences.iter().map(|seq| select_commit(history, *seq).cloned())
                .collect::<Result<_>>()?;
            return Ok(PlannedPoll {
                catalog: None,
                delivery: Delivery { id: Some(offer.id), through: offer.through, observed, commits },
            });
        }
        let start = index_after(sub.cursor)?;
        let mut commits = Vec::new();
        let mut through = sub.cursor;
        let mut bytes = 0;
        for commit in history.iter().skip(start).take(INSPECT_LIMIT) {
            if matches(sub, commit) {
                let estimated = cost(commit);
                if !commits.is_empty() && (commits.len() >= limit || bytes + estimated > DELIVERY_BYTES) {
                    break;
                }
                commits.push(commit.clone());
                bytes += estimated;
            }
            through = commit.seq;
        }
        if through == sub.cursor {
            return Ok(PlannedPoll {
                catalog: None,
                delivery: Delivery { id: None, through, observed, commits },
            });
        }
        let mut catalog = self.catalog.clone();
        let id = if commits.is_empty() { None } else { Some(catalog.allocate()?) };
        let changed = catalog.subscriptions.get_mut(name).expect("catalog clone retains subscriber");
        if let Some(id) = id {
            changed.pending = Some(Offer { id, through, sequences: commits.iter().map(|commit| commit.seq).collect() });
        } else {
            changed.cursor = through;
        }
        Ok(PlannedPoll {
            catalog: Some(catalog),
            delivery: Delivery { id, through, observed, commits },
        })
    }

    pub fn apply_poll(&mut self, plan: PlannedPoll) -> Result<(Delivery, bool)> {
        let changed = plan.catalog.is_some();
        if let Some(catalog) = plan.catalog {
            self.publish(catalog)?;
        }
        Ok((plan.delivery, changed))
    }

    pub fn confirm(&mut self, name: &str, delivery: u64) -> Result<Confirmation> {
        if delivery == 0 {
            return Err(Error::Invalid("delivery identity must be positive".into()));
        }
        let sub = self.catalog.subscriptions.get(name).ok_or_else(|| missing(name))?;
        if sub.last_ack == delivery {
            return Ok(Confirmation { cursor: sub.cursor, duplicate: true });
        }
        let offer = sub.pending.as_ref().filter(|offer| offer.id == delivery)
            .ok_or_else(|| Error::Conflict(format!("delivery {delivery} is not pending for {name}")))?;
        let cursor = offer.through;
        let mut catalog = self.catalog.clone();
        let changed = catalog.subscriptions.get_mut(name).expect("catalog clone retains subscriber");
        changed.pending = None;
        changed.last_ack = delivery;
        changed.cursor = cursor;
        self.publish(catalog)?;
        Ok(Confirmation { cursor, duplicate: false })
    }
}

pub fn audit(catalog: &Catalog, history: &[Arc<Commit>], families: &BTreeSet<FamilyId>) -> Result<()> {
    let latest = history.last().map_or(0, |commit| commit.seq);
    for sub in catalog.subscriptions.values() {
        if sub.cursor > latest || !sub.families.is_subset(families) {
            return Err(Error::Corrupt(format!("subscription {} does not match store history", sub.name)));
        }
        if let Some(offer) = &sub.pending {
            if offer.through > latest {
                return Err(Error::Corrupt(format!("subscription {} is ahead of published commits", sub.name)));
            }
            if offer.through - sub.cursor > INSPECT_LIMIT as u64 {
                return Err(Error::Corrupt("pending delivery window exceeds limit".into()));
            }
            let start = index_after(sub.cursor)?;
            let end = index_after(offer.through)?;
            let expected = history.get(start..end)
                .ok_or_else(|| Error::Corrupt("subscriber history window missing".into()))?;
            if !expected.iter().filter(|commit| matches(sub, commit)).map(|commit| commit.seq)
                .eq(offer.sequences.iter().copied())
            {
                return Err(Error::Corrupt(format!("pending delivery no longer matches subscriber {}", sub.name)));
            }
        }
    }
    Ok(())
}

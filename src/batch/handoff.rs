use super::{Engine, State};
use crate::handoff::{
    HandoffInfo, HandoffPage, HandoffReceipt, HandoffRecord, Snapshot, TailState,
};
use crate::feed::{Confirmation, Delivery};
use crate::recovery::control::Stage;
use crate::version::validate_name;
use crate::{Error, FamilyId, Result, Seq};
use std::collections::BTreeSet;
use std::sync::Arc;

/// Result of an idempotent `HANDOFF BEGIN`.
#[derive(Clone, Debug)]
pub struct HandoffBegin {
    pub id: String,
    pub base: Seq,
    pub duplicate: bool,
    pub rows: u64,
    pub families: Vec<String>,
}

/// Resolve the requested selector list (`[]` means every family existing at
/// the snapshot position) to sorted family ids and canonical names.
fn resolve_selection(state: &State, selectors: &[String]) -> Result<(BTreeSet<FamilyId>, Vec<String>)> {
    if selectors.is_empty() {
        if state.manifest.families.is_empty() {
            return Err(Error::Invalid("no column families available for handoff".into()));
        }
        let ids = state.manifest.families.keys().copied().collect();
        let mut names: Vec<String> = state.manifest.families.values()
            .map(|family| family.name.clone())
            .collect();
        names.sort();
        return Ok((ids, names));
    }
    let mut ids = BTreeSet::new();
    let mut names = Vec::with_capacity(selectors.len());
    for name in selectors {
        let id = state.family_id(name)?;
        if ids.insert(id) {
            names.push(name.clone());
        }
    }
    names.sort();
    Ok((ids, names))
}

fn family_names(state: &State, ids: &BTreeSet<FamilyId>) -> Vec<String> {
    let mut names: Vec<String> = ids.iter()
        .map(|id| state.manifest.families[id].name.clone())
        .collect();
    names.sort();
    names
}

impl Engine {
    /// Create or resume a handoff identity. A repeated call with the same
    /// identity and selection returns the original pinned position.
    pub fn handoff_begin(&self, id: &str, selectors: &[String]) -> Result<HandoffBegin> {
        if !validate_name(id) {
            return Err(Error::Invalid("invalid handoff identity".into()));
        }
        self.ensure_writable()?;
        let mut book = self.handoff.lock().unwrap();

        if book.catalog.records.contains_key(id) {
            let stored_families = book.catalog.records[id].families.clone();
            let stored_base = book.catalog.records[id].base;
            let stored_rows = book.catalog.records[id].rows;
            let state = self.state.read().unwrap();
            let (requested, _) = resolve_selection(&state, selectors)?;
            if requested != stored_families {
                return Err(Error::Conflict(format!(
                    "handoff {id} already pins a different family selection"
                )));
            }
            // Warm the page cache (rebuilds from the WAL after a restart).
            book.snapshot(id, &state.history)?;
            let families = family_names(&state, &stored_families);
            return Ok(HandoffBegin {
                id: id.to_owned(),
                base: stored_base,
                duplicate: true,
                rows: stored_rows,
                families,
            });
        }

        let (ids, names, base, snapshot) = {
            let state = self.state.read().unwrap();
            let (ids, names) = resolve_selection(&state, selectors)?;
            // The read lock covers history and the latest sequence together;
            // every family projection below is cut at this one `base`.
            let base = state.latest();
            let snapshot = Snapshot::build(&state.history, base, &ids);
            (ids, names, base, Arc::new(snapshot))
        };
        let rows = snapshot.cell_count();
        let record = HandoffRecord {
            id: id.to_owned(),
            families: ids.clone(),
            base,
            rows,
            complete: false,
            // The incremental tail starts immediately after the snapshot point:
            // commits with seq <= base are already inside the export.
            tail: TailState { cursor: base, ..TailState::default() },
        };
        let mut catalog = book.catalog.clone();
        catalog.records.insert(id.to_owned(), record);
        self.persistence(book.publish_catalog(catalog))?;
        book.remember_snapshot(id, snapshot);
        self.control.at(Stage::HandoffSync);
        Ok(HandoffBegin { id: id.to_owned(), base, duplicate: false, rows, families: names })
    }

    /// Serve one repeatable page of the frozen snapshot for one family.
    pub fn handoff_page(
        &self,
        id: &str,
        family: &str,
        after: Option<Vec<u8>>,
        limit: usize,
    ) -> Result<HandoffPage> {
        if !(1..=crate::handoff::MAX_PAGE_ROWS).contains(&limit) {
            return Err(Error::Invalid("handoff page limit out of range".into()));
        }
        let mut book = self.handoff.lock().unwrap();
        let state = self.state.read().unwrap();
        let family_id = state.family_id(family)?;
        let record = book.catalog.records.get(id)
            .ok_or_else(|| Error::Missing(format!("no handoff {id}")))?;
        if !record.families.contains(&family_id) {
            return Err(Error::Missing(format!("family {family} is not part of handoff {id}")));
        }
        let canonical = state.manifest.families[&family_id].name.clone();
        let base = record.base;
        let snapshot = book.snapshot(id, &state.history)?;
        let (rows, more, examined) = snapshot.page(family_id, after.as_deref(), limit)?;
        Ok(HandoffPage { id: id.to_owned(), base, family: canonical, more, examined, rows })
    }

    /// Mark the snapshot export complete and return the stable receipt.
    /// Repeating the call after a lost reply returns the same receipt.
    pub fn handoff_complete(&self, id: &str) -> Result<HandoffReceipt> {
        self.ensure_writable()?;
        let mut book = self.handoff.lock().unwrap();
        let receipt = book.complete(id)?;
        if !receipt.duplicate {
            self.control.at(Stage::HandoffSync);
        }
        Ok(receipt)
    }

    /// Page the complete-batch tail after the handoff's pinned base.
    pub fn handoff_poll(&self, id: &str, limit: usize) -> Result<Delivery> {
        self.ensure_writable()?;
        let mut book = self.handoff.lock().unwrap();
        let plan = {
            let state = self.state.read().unwrap();
            book.plan_poll(id, limit, &state.history)?
        };
        let changed = plan.catalog.is_some();
        if let Some(catalog) = plan.catalog {
            self.persistence(book.publish_catalog(catalog))?;
        }
        if changed {
            self.control.at(Stage::HandoffSync);
        }
        Ok(plan.delivery)
    }

    /// Acknowledge a tail delivery. A repeated acknowledgement of the same
    /// identity returns the persisted cursor with `duplicate=true`.
    pub fn handoff_ack(&self, id: &str, delivery: u64) -> Result<Confirmation> {
        self.ensure_writable()?;
        let mut book = self.handoff.lock().unwrap();
        let receipt = book.confirm(id, delivery)?;
        if !receipt.duplicate {
            self.control.at(Stage::HandoffSync);
        }
        Ok(receipt)
    }

    pub fn handoff_list(&self) -> Vec<HandoffInfo> {
        let book = self.handoff.lock().unwrap();
        let state = self.state.read().unwrap();
        book.catalog.records.values().map(|record| HandoffInfo {
            id: record.id.clone(),
            base: record.base,
            rows: record.rows,
            complete: record.complete,
            cursor: record.tail.cursor,
            families: family_names(&state, &record.families),
            pending: record.tail.pending.as_ref()
                .map(|offer| (offer.id, offer.through, offer.sequences.len())),
        }).collect()
    }
}

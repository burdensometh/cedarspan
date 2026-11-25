use super::Engine;
use crate::feed::{Confirmation, Delivery, Start};
use crate::recovery::control::Stage;
use crate::{Result, Seq};

#[derive(Debug)]
pub struct SubscriptionStatus {
    pub name: String,
    pub cursor: Seq,
    pub last_ack: u64,
    pub pending: Option<(u64, Seq, usize)>,
    pub families: Vec<String>,
}

impl Engine {
    pub fn subscribe(&self, name: &str, selectors: &[String], start: Start) -> Result<Seq> {
        let mut feed = self.feed.lock().unwrap();
        self.ensure_writable()?;
        let (families, high) = {
            let state = self.state.read().unwrap();
            let families = selectors.iter().map(|family| state.family_id(family)).collect::<Result<_>>()?;
            (families, state.latest())
        };
        self.persistence(feed.subscribe(name, families, start, high))
    }

    pub fn unsubscribe(&self, name: &str) -> Result<()> {
        let mut feed = self.feed.lock().unwrap();
        self.ensure_writable()?;
        self.persistence(feed.unsubscribe(name))
    }

    pub fn poll(&self, name: &str, limit: usize) -> Result<Delivery> {
        let mut feed = self.feed.lock().unwrap();
        self.ensure_writable()?;
        let plan = {
            let state = self.state.read().unwrap();
            feed.plan_poll(name, limit, &state.history)?
        };
        let (delivery, changed) = self.persistence(feed.apply_poll(plan))?;
        if changed {
            self.control.at(Stage::FeedSync);
        }
        Ok(delivery)
    }

    pub fn confirm(&self, name: &str, delivery: u64) -> Result<Confirmation> {
        let mut feed = self.feed.lock().unwrap();
        self.ensure_writable()?;
        let receipt = self.persistence(feed.confirm(name, delivery))?;
        if !receipt.duplicate {
            self.control.at(Stage::FeedSync);
        }
        Ok(receipt)
    }

    pub fn subscriptions(&self) -> Vec<SubscriptionStatus> {
        let feed = self.feed.lock().unwrap();
        let state = self.state.read().unwrap();
        feed.subscribers().map(|sub| SubscriptionStatus {
            name: sub.name.clone(),
            cursor: sub.cursor,
            last_ack: sub.last_ack,
            pending: sub.pending.as_ref().map(|offer| (offer.id, offer.through, offer.sequences.len())),
            families: sub.families.iter().map(|id| state.manifest.families[id].name.clone()).collect(),
        }).collect()
    }
}

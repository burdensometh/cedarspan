use super::Engine;
use crate::recovery::control::Stage;
use crate::{Error, FamilyId, Result};

impl Engine {
    /// Retire the live generation currently bound to `name`.
    ///
    /// The family identity and its published sorted tables stay in the manifest
    /// as a retired generation. Already-pinned views hold immutable snapshots
    /// of the generation's rows, and changefeed subscriptions persist their
    /// selection as family ids, so both keep reading the old data and batches.
    /// The name is unbound and can afterwards be created again with a fresh
    /// identity via [`Engine::create_family`]; the new generation starts empty
    /// and neither old pins nor old subscriptions reach it.
    ///
    /// The atomic manifest replacement is the durable linearization point.
    /// Retirement is deliberately not rolled back by reopening: recovery accepts
    /// the retired record together with its WAL history. Controlled process
    /// exits at the retirement boundaries occur after publication, so a crash
    /// during the operation leaves the retirement in effect.
    pub fn retire_family(&self, name: &str) -> Result<FamilyId> {
        let retired_id = {
            let _maintenance = self.maintenance.lock().unwrap();
            self.ensure_writable()?;
            // The WAL writer lock is a commit barrier: the boundary sequence and
            // the name lookup are stable while the retirement is prepared.
            let _writer = self.writer.lock().unwrap();
            let (id, manifest) = {
                let state = self.state.read().unwrap();
                let Some(id) = state.names.get(name).copied() else {
                    return Err(Error::Missing(format!("no active column family {name}")));
                };
                let at = state.latest();
                let mut manifest = state.manifest.clone();
                manifest.retire_family(name, at)?;
                (id, manifest)
            };
            self.persistence(manifest.publish(&self.root))?;
            let mut state = self.state.write().unwrap();
            state.manifest = manifest;
            state.names.remove(name);
            // The Family handle for `id` is retained in state.families: it is
            // the recovery target for the retired generation's WAL suffix and
            // the owner of the in-memory runs shared by old pinned views.
            id
            // Locks release here, before the process boundaries below.
        };
        // The retirement is durable and the live name binding has switched.
        // Every boundary is post-commit; a controlled exit (status 86) leaves
        // the retired manifest behind and a pause holds the completed switch.
        self.control.at(Stage::Retire);
        self.control.at(Stage::RetireManifest);
        self.control.at(Stage::RetireSync);
        self.control.at(Stage::RetireFamily);
        self.control.at(Stage::ManifestSync);
        Ok(retired_id)
    }

    /// Alias matching the `RETIRE` wire command.
    pub fn retire(&self, name: &str) -> Result<FamilyId> {
        self.retire_family(name)
    }

    /// SQL-style alias for the same lifecycle operation.
    pub fn drop_family(&self, name: &str) -> Result<FamilyId> {
        self.retire_family(name)
    }
}

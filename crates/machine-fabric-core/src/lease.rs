use crate::now_ms;
use machine_fabric_schema::{Lease, LeaseKind};
use std::collections::BTreeMap;
use thiserror::Error;
use uuid::Uuid;

#[derive(Debug, Error, PartialEq, Eq)]
pub enum LeaseError {
    #[error("resource is leased by {owner} until {expires_at}")]
    Active { owner: String, expires_at: u64 },
    #[error("lease not found")]
    NotFound,
    #[error("lease is owned by another writer")]
    OwnedByOther,
    #[error("handoff target does not match")]
    InvalidHandoff,
}

#[derive(Debug, Default)]
pub struct LeaseTable {
    leases: BTreeMap<String, Lease>,
    fences: BTreeMap<String, u64>,
    #[cfg(feature = "tracked-state")]
    dirty: BTreeMap<String, u64>,
    #[cfg(feature = "tracked-state")]
    dirty_epoch: u64,
}

/// Captured lease change for a single resource.
#[cfg(feature = "tracked-state")]
#[derive(Debug, Clone)]
pub struct PendingLeaseChange {
    pub resource: String,
    pub epoch: u64,
    pub lease: Option<Lease>,
    pub fence: Option<u64>,
}

impl LeaseTable {
    pub fn from_leases(leases: impl IntoIterator<Item = Lease>) -> Self {
        Self::from_snapshot(leases, BTreeMap::new())
    }

    pub fn from_snapshot(
        leases: impl IntoIterator<Item = Lease>,
        mut fences: BTreeMap<String, u64>,
    ) -> Self {
        let mut table = Self::default();
        for lease in leases {
            let fence = fences.entry(lease.resource.clone()).or_default();
            *fence = (*fence).max(lease.fence);
            table.leases.insert(lease.resource.clone(), lease);
        }
        table.fences = fences;
        table
    }

    pub fn acquire(
        &mut self,
        kind: LeaseKind,
        resource: impl Into<String>,
        owner: impl Into<String>,
        ttl_ms: u64,
    ) -> Result<Lease, LeaseError> {
        let now = now_ms();
        let resource = resource.into();
        let owner = owner.into();
        if let Some(existing) = self.leases.get(&resource)
            && existing.expires_at > now
        {
            return Err(LeaseError::Active {
                owner: existing.owner.clone(),
                expires_at: existing.expires_at,
            });
        }
        let fence = self.fences.get(&resource).copied().unwrap_or(0) + 1;
        self.fences.insert(resource.clone(), fence);
        let lease = Lease {
            id: format!("lease_{}", Uuid::new_v4().simple()),
            kind,
            resource: resource.clone(),
            owner,
            token: format!("token_{}", Uuid::new_v4().simple()),
            fence,
            acquired_at: now,
            updated_at: now,
            expires_at: now.saturating_add(ttl_ms),
            handoff_to: None,
        };
        self.leases.insert(resource.clone(), lease.clone());
        #[cfg(feature = "tracked-state")]
        self.mark_dirty(&resource);
        Ok(lease)
    }

    pub fn get(&self, resource: &str) -> Option<&Lease> {
        self.leases.get(resource)
    }

    pub fn validate(&self, resource: &str, owner: &str, token: &str) -> Result<&Lease, LeaseError> {
        let lease = self.leases.get(resource).ok_or(LeaseError::NotFound)?;
        if lease.expires_at <= now_ms() {
            return Err(LeaseError::NotFound);
        }
        if lease.owner != owner || lease.token != token {
            return Err(LeaseError::OwnedByOther);
        }
        Ok(lease)
    }

    pub fn renew(
        &mut self,
        resource: &str,
        owner: &str,
        token: &str,
        ttl_ms: u64,
    ) -> Result<Lease, LeaseError> {
        self.validate(resource, owner, token)?;
        let now = now_ms();
        let lease = self.leases.get_mut(resource).expect("validated lease");
        lease.updated_at = now;
        lease.expires_at = now.saturating_add(ttl_ms);
        let result = lease.clone();
        #[cfg(feature = "tracked-state")]
        self.mark_dirty(resource);
        Ok(result)
    }

    pub fn handoff(
        &mut self,
        resource: &str,
        owner: &str,
        token: &str,
        target: impl Into<String>,
    ) -> Result<Lease, LeaseError> {
        self.validate(resource, owner, token)?;
        let lease = self.leases.get_mut(resource).expect("validated lease");
        lease.handoff_to = Some(target.into());
        lease.updated_at = now_ms();
        let result = lease.clone();
        #[cfg(feature = "tracked-state")]
        self.mark_dirty(resource);
        Ok(result)
    }

    pub fn take_handoff(
        &mut self,
        resource: &str,
        target: &str,
        ttl_ms: u64,
    ) -> Result<Lease, LeaseError> {
        let now = now_ms();
        let lease = self.leases.get_mut(resource).ok_or(LeaseError::NotFound)?;
        if lease.handoff_to.as_deref() != Some(target) {
            return Err(LeaseError::InvalidHandoff);
        }
        let fence = self.fences.get(resource).copied().unwrap_or(lease.fence) + 1;
        self.fences.insert(resource.to_owned(), fence);
        lease.owner = target.to_owned();
        lease.token = format!("token_{}", Uuid::new_v4().simple());
        lease.fence = fence;
        lease.acquired_at = now;
        lease.updated_at = now;
        lease.expires_at = now.saturating_add(ttl_ms);
        lease.handoff_to = None;
        let result = lease.clone();
        #[cfg(feature = "tracked-state")]
        self.mark_dirty(resource);
        Ok(result)
    }

    pub fn release(
        &mut self,
        resource: &str,
        owner: &str,
        token: &str,
    ) -> Result<Lease, LeaseError> {
        self.validate(resource, owner, token)?;
        let removed = self.leases.remove(resource).ok_or(LeaseError::NotFound)?;
        #[cfg(feature = "tracked-state")]
        self.mark_dirty(resource);
        Ok(removed)
    }

    pub fn snapshot(&self) -> Vec<Lease> {
        self.leases.values().cloned().collect()
    }

    pub fn fence_snapshot(&self) -> BTreeMap<String, u64> {
        self.fences.clone()
    }

    pub fn reap_expired(&mut self) -> Vec<Lease> {
        let now = now_ms();
        let resources: Vec<String> = self
            .leases
            .values()
            .filter(|lease| lease.expires_at <= now)
            .map(|lease| lease.resource.clone())
            .collect();
        let removed: Vec<Lease> = resources
            .into_iter()
            .filter_map(|resource| self.leases.remove(&resource))
            .collect();
        #[cfg(feature = "tracked-state")]
        for lease in &removed {
            self.mark_dirty(&lease.resource);
        }
        removed
    }

    /// Capture active leases and dirty fences under the same caller-held lock.
    #[cfg(feature = "tracked-state")]
    pub fn pending_state(&self) -> (Vec<Lease>, Vec<PendingLeaseChange>) {
        let changes = self
            .dirty
            .iter()
            .map(|(resource, epoch)| PendingLeaseChange {
                resource: resource.clone(),
                epoch: *epoch,
                lease: self.leases.get(resource).cloned(),
                fence: self.fences.get(resource).copied(),
            })
            .collect();
        (self.snapshot(), changes)
    }

    /// Only call after the captured state was durably committed.
    #[cfg(feature = "tracked-state")]
    pub fn acknowledge_changes(&mut self, changes: &[PendingLeaseChange]) {
        for change in changes {
            if self.dirty.get(&change.resource) == Some(&change.epoch) {
                self.dirty.remove(&change.resource);
            }
        }
    }

    /// Full snapshots do not need an incremental change journal.
    #[cfg(feature = "tracked-state")]
    pub fn clear_journal(&mut self) {
        self.dirty.clear();
    }

    #[cfg(feature = "tracked-state")]
    fn mark_dirty(&mut self, resource: &str) {
        self.dirty_epoch = self
            .dirty_epoch
            .checked_add(1)
            .expect("lease dirty epoch exhausted");
        self.dirty.insert(resource.to_owned(), self.dirty_epoch);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(feature = "tracked-state")]
    #[test]
    fn captured_lease_changes_preserve_newer_updates_and_release_fence() {
        let mut leases = LeaseTable::default();
        let first = leases
            .acquire(LeaseKind::Driver, "workspace:s", "owner", 60_000)
            .unwrap();
        let (active, captured) = leases.pending_state();
        assert_eq!(active.len(), 1);
        assert_eq!(captured.len(), 1);
        assert_eq!(captured[0].fence, Some(first.fence));
        leases
            .renew("workspace:s", "owner", &first.token, 60_000)
            .unwrap();
        leases.acknowledge_changes(&captured);
        let (_, newer) = leases.pending_state();
        assert_eq!(newer.len(), 1);
        assert!(newer[0].epoch > captured[0].epoch);
        assert!(
            leases
                .renew("workspace:s", "wrong", &first.token, 60_000)
                .is_err()
        );
        assert_eq!(leases.pending_state().1[0].epoch, newer[0].epoch);
        leases
            .release("workspace:s", "owner", &first.token)
            .unwrap();
        leases.acknowledge_changes(&newer);
        let (active, removed) = leases.pending_state();
        assert!(active.is_empty());
        assert_eq!(removed.len(), 1);
        assert!(removed[0].lease.is_none());
        assert_eq!(removed[0].fence, Some(first.fence));
        leases.acknowledge_changes(&removed);
        assert!(leases.pending_state().1.is_empty());
    }

    #[cfg(feature = "tracked-state")]
    #[test]
    fn restored_leases_start_clean_and_expiry_is_tracked() {
        let mut source = LeaseTable::default();
        source
            .acquire(LeaseKind::Driver, "workspace:s", "owner", 0)
            .unwrap();
        let mut restored = LeaseTable::from_snapshot(source.snapshot(), source.fence_snapshot());
        assert!(restored.pending_state().1.is_empty());
        assert_eq!(restored.reap_expired().len(), 1);
        let (active, changes) = restored.pending_state();
        assert!(active.is_empty());
        assert_eq!(changes.len(), 1);
        assert!(changes[0].lease.is_none());
        assert_eq!(changes[0].fence, Some(1));
    }

    #[test]
    fn conflict_handoff_and_stale_writer_rejection() {
        let mut table = LeaseTable::default();
        let first = table
            .acquire(LeaseKind::Driver, "workspace:a", "agent-a", 60_000)
            .unwrap();
        assert!(matches!(
            table.acquire(LeaseKind::Driver, "workspace:a", "agent-b", 60_000),
            Err(LeaseError::Active { .. })
        ));
        table
            .handoff("workspace:a", "agent-a", &first.token, "agent-b")
            .unwrap();
        let second = table
            .take_handoff("workspace:a", "agent-b", 60_000)
            .unwrap();
        assert_ne!(first.token, second.token);
        assert!(matches!(
            table.validate("workspace:a", "agent-a", &first.token),
            Err(LeaseError::OwnedByOther)
        ));
        table
            .release("workspace:a", "agent-b", &second.token)
            .unwrap();
    }

    #[test]
    fn expired_resources_are_reaped_without_renewal() {
        let mut table = LeaseTable::default();
        table
            .acquire(LeaseKind::Resource, "port:1", "controller", 0)
            .unwrap();
        assert_eq!(table.reap_expired().len(), 1);
        assert!(table.get("port:1").is_none());
    }

    #[test]
    fn released_fence_survives_snapshot_restore() {
        let mut table = LeaseTable::default();
        let first = table
            .acquire(LeaseKind::Resource, "file:a", "controller-a", 60_000)
            .unwrap();
        table
            .release("file:a", "controller-a", &first.token)
            .unwrap();
        let mut restored = LeaseTable::from_snapshot(table.snapshot(), table.fence_snapshot());
        let second = restored
            .acquire(LeaseKind::Resource, "file:a", "controller-b", 60_000)
            .unwrap();
        assert_eq!(second.fence, first.fence + 1);
    }
}

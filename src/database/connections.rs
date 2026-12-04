//! The registry of tenant connections: when to replace a registration, and the optional cap on
//! open tenant connections with least-recently-used eviction.
//!
//! Every connection registered through [`register_connection`] (tenant database and RLS
//! connections) is tracked per application. With
//! [`DatabaseTenancyConfig::max_open_connections`](super::DatabaseTenancyConfig::max_open_connections)
//! set, registering a connection beyond the cap closes the idle connection that was used least
//! recently. A connection is *in use* while a [`ConnectionLease`] for it is alive; the tenancy
//! scopes ([`run`](crate::run), [`scoped`](super::scoped), the identification and job
//! middleware, the database jobs) hold one for their whole duration, so a running scope never
//! loses its connection.
//!
//! When every open connection is in use, the registry temporarily exceeds the cap instead of
//! waiting or failing: waiting could deadlock nested or interdependent scopes (a scope of one
//! tenant running work for another), and failing would turn load into errors. The extra
//! connections are closed as soon as their leases end, so the overshoot lasts only while the
//! busy scopes run and never exceeds their number.
//!
//! In-memory SQLite connections are never evicted (closing them would destroy their only copy)
//! and don't count against the cap.

use super::config::{connection_fingerprint, in_memory_sqlite, source_text};
use laravel::{config::database::ConnectionConfig, db::DatabaseManager};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError, Weak},
};

/// A tenant connection was closed to keep the open tenant connections under
/// [`max_open_connections`](super::DatabaseTenancyConfig::max_open_connections). Its
/// registration is remembered: the next scope or registration that needs it opens it again.
///
/// Dispatched in the background, like [`laravel::event::dispatch_background`].
#[derive(Debug, Clone, laravel::event::Event)]
pub struct TenantConnectionEvicted {
    /// The evicted connection's name (`tenant_{key}` or `tenant_rls_{key}`).
    pub connection: String,
}

struct Entry {
    fingerprint: u64,
    source: String,
    config: ConnectionConfig,
    /// Whether the connection is registered with the database manager.
    open: bool,
    /// Live [`ConnectionLease`]s.
    leases: usize,
    /// The registry's clock when the connection was last registered or leased.
    last_used: u64,
    /// In-memory SQLite: never evicted, not counted.
    pinned: bool,
}

/// The tenant connections of one application's database manager.
struct Registry {
    manager: Weak<DatabaseManager>,
    entries: HashMap<String, Entry>,
    clock: u64,
}

impl Registry {
    fn tick(&mut self) -> u64 {
        self.clock += 1;
        self.clock
    }

    /// Close idle, unpinned connections, least recently used first, until at most `cap` are
    /// open. Connections in use are skipped, so the result may stay above the cap.
    fn evict(&mut self, manager: &DatabaseManager, cap: Option<usize>) -> Vec<String> {
        let Some(cap) = cap else {
            return Vec::new();
        };
        let counted = |entries: &HashMap<String, Entry>| {
            entries
                .values()
                .filter(|entry| entry.open && !entry.pinned)
                .count()
        };
        if counted(&self.entries) <= cap {
            return Vec::new();
        }
        // Connections removed behind the registry's back (`DB::purge`) aren't open anymore.
        let registered = manager.connection_names();
        for (name, entry) in &mut self.entries {
            entry.open = entry.open && registered.contains(name);
        }
        let mut idle: Vec<(u64, String)> = self
            .entries
            .iter()
            .filter(|(_, entry)| entry.open && !entry.pinned && entry.leases == 0)
            .map(|(name, entry)| (entry.last_used, name.clone()))
            .collect();
        idle.sort_unstable();
        let excess = counted(&self.entries).saturating_sub(cap);
        let mut evicted = Vec::new();
        for (_, name) in idle.into_iter().take(excess) {
            manager.remove_connection(&name);
            if let Some(entry) = self.entries.get_mut(&name) {
                entry.open = false;
            }
            evicted.push(name);
        }
        evicted
    }
}

type Registries = HashMap<usize, Registry>;

fn registries() -> &'static Mutex<Registries> {
    static REGISTRIES: OnceLock<Mutex<Registries>> = OnceLock::new();
    REGISTRIES.get_or_init(Mutex::default)
}

fn lock() -> MutexGuard<'static, Registries> {
    registries().lock().unwrap_or_else(PoisonError::into_inner)
}

/// The registry of `manager`, created (or reset, when a dropped manager's address is reused)
/// as needed. Registries of dropped managers are forgotten.
fn registry<'a>(
    registries: &'a mut Registries,
    manager: &Arc<DatabaseManager>,
) -> &'a mut Registry {
    registries.retain(|_, registry| registry.manager.strong_count() > 0);
    let key = Arc::as_ptr(manager) as usize;
    let registry = registries.entry(key).or_insert_with(|| Registry {
        manager: Arc::downgrade(manager),
        entries: HashMap::new(),
        clock: 0,
    });
    if !std::ptr::eq(registry.manager.as_ptr(), Arc::as_ptr(manager)) {
        *registry = Registry {
            manager: Arc::downgrade(manager),
            entries: HashMap::new(),
            clock: 0,
        };
    }
    registry
}

fn manager() -> Arc<DatabaseManager> {
    laravel::db::manager().into()
}

fn cap() -> Option<usize> {
    crate::TenancyConfig::current()
        .database
        .max_open_connections
}

/// Announce evictions, when there's an application context to dispatch in.
fn announce(evicted: Vec<String>) {
    if evicted.is_empty() || laravel::context::Context::current().is_none() {
        return;
    }
    for connection in evicted {
        // Eviction already happened; a listener that can't be scheduled changes nothing.
        let _ = laravel::event::dispatch_background(TenantConnectionEvicted { connection });
    }
}

/// Register `config` under `name` unless the same configuration is already registered there;
/// otherwise `add_connection` replaces the entry and closes its old pools. Tenant database and
/// RLS connections register through it, so a changed template or tenant setting takes effect.
///
/// An in-memory SQLite database is kept as long as its source is the same, whatever else
/// changed, because replacing its pools would destroy its only copy.
///
/// With [`max_open_connections`](super::DatabaseTenancyConfig::max_open_connections) set, the
/// least recently used idle tenant connections are closed to make room (see the
/// [module documentation](self)).
pub fn register_connection(name: &str, config: ConnectionConfig) {
    let manager = manager();
    let cap = cap();
    let fingerprint = connection_fingerprint(&config);
    let source = source_text(&config);
    let pinned = in_memory_sqlite(&config.source);
    let evicted = {
        let mut registries = lock();
        let registry = registry(&mut registries, &manager);
        let now = registry.tick();
        let exists = manager.configuration(name).is_ok();
        let previous = registry.entries.remove(name);
        let keep = exists
            && previous.as_ref().is_some_and(|previous| {
                previous.fingerprint == fingerprint || (pinned && previous.source == source)
            });
        let mut entry = match previous {
            Some(mut previous) if keep => {
                previous.open = true;
                previous.last_used = now;
                previous
            }
            previous => {
                manager.add_connection(name.to_owned(), config.clone());
                Entry {
                    fingerprint,
                    source,
                    config,
                    open: true,
                    leases: previous.map_or(0, |previous| previous.leases),
                    last_used: now,
                    pinned,
                }
            }
        };
        // The connection being registered is about to be used: protect it while making room.
        entry.leases += 1;
        registry.entries.insert(name.to_owned(), entry);
        let evicted = registry.evict(&manager, cap);
        if let Some(entry) = registry.entries.get_mut(name) {
            entry.leases -= 1;
        }
        evicted
    };
    announce(evicted);
}

/// Forget the registration of `name` (after it was removed from the database manager).
pub(crate) fn forget_connection(name: &str) {
    let manager = manager();
    let mut registries = lock();
    registry(&mut registries, &manager).entries.remove(name);
}

/// Keeps a registered tenant connection open: the cap never evicts a connection while a lease
/// for it is alive. Dropping the lease marks the connection idle and closes the least recently
/// used idle connections if the cap was exceeded meanwhile.
///
/// The tenancy scopes hold one already; take one with [`lease_connection`] to keep using a
/// tenant connection outside them.
#[derive(Debug)]
#[must_use = "the connection may be evicted once the lease is dropped"]
pub struct ConnectionLease {
    manager: Arc<DatabaseManager>,
    name: String,
}

impl ConnectionLease {
    /// The leased connection's name.
    #[must_use]
    pub fn name(&self) -> &str {
        &self.name
    }
}

impl Drop for ConnectionLease {
    fn drop(&mut self) {
        let cap = cap_outside_context();
        let evicted = {
            let mut registries = lock();
            let registry = registry(&mut registries, &self.manager);
            if let Some(entry) = registry.entries.get_mut(&self.name) {
                entry.leases = entry.leases.saturating_sub(1);
            }
            registry.evict(&self.manager, cap)
        };
        announce(evicted);
    }
}

/// The cap, when there's an application context to read it from (a lease can be dropped while
/// a task is torn down).
fn cap_outside_context() -> Option<usize> {
    laravel::context::Context::current().and_then(|_| cap())
}

/// Lease the tenant connection `name`, opening it again if the cap evicted it, and mark it as
/// the most recently used. Returns `None` for connections the tenancy registry doesn't manage
/// (the central connection, connections never registered through [`register_connection`]).
///
/// # Panics
/// Panics outside an application context.
#[must_use = "the connection may be evicted once the lease is dropped"]
pub fn lease_connection(name: &str) -> Option<ConnectionLease> {
    let manager = manager();
    let cap = cap();
    let evicted = {
        let mut registries = lock();
        let registry = registry(&mut registries, &manager);
        let now = registry.tick();
        let entry = registry.entries.get_mut(name)?;
        entry.leases += 1;
        entry.last_used = now;
        if !entry.open || manager.configuration(name).is_err() {
            manager.add_connection(name.to_owned(), entry.config.clone());
            entry.open = true;
        }
        registry.evict(&manager, cap)
    };
    announce(evicted);
    Some(ConnectionLease {
        manager,
        name: name.to_owned(),
    })
}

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
//! loses its connection. In a `tenants:run` subprocess the process tenant's connection is the
//! application's default connection for the whole process, outside any scope: it holds a lease
//! for as long as the process lives.
//!
//! When every open connection is in use, the registry temporarily exceeds the cap instead of
//! waiting or failing: waiting could deadlock nested or interdependent scopes (a scope of one
//! tenant running work for another), and failing would turn load into errors. A connection
//! whose lease just ended is never evicted by that same release, since its caller may be about
//! to use it again (as the tenancy events around a request do); the next registration or
//! lease release of another connection closes it if it is then the least recently used idle
//! one. The overshoot is therefore at most the busy connections plus one.
//!
//! Releases evict, rather than leaving it to the next registration or lease, so that the cap
//! holds again as soon as a burst of concurrent scopes ends, even if no tenant is served for a
//! while. A release-only `Drop` would make it cheaper (~40 ns) and needs no cross-application
//! notice queue, but after a burst of 40 scopes under a cap of 5 it keeps all 40 connections
//! open until the next tenant is served.
//!
//! In-memory SQLite connections are never evicted (closing them would destroy their only copy)
//! and don't count against the cap. A relative `file:` filename that SQLite would open in memory
//! as a URI (`file::memory:`, `?mode=memory`, `?vfs=memdb`) is always treated as in-memory:
//! whether it is a URI depends on the database manager's base path, which can't be read. Under a
//! non-empty base path such a name is a file on disk, and it stays out of the cap too.

use super::config::{fingerprint_with_source, in_memory_sqlite, source_text};
use laravel::{
    config::{Config, database::ConnectionConfig},
    context::Context,
    db::DatabaseManager,
};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError, Weak},
};

/// A tenant connection was closed to keep the open tenant connections under
/// [`max_open_connections`](super::DatabaseTenancyConfig::max_open_connections). Its
/// registration is remembered: the next scope or registration that needs it opens it again.
///
/// Dispatched in the background, like [`laravel::event::dispatch_background`], in the application
/// that owns the connection. An eviction made by releasing a [`ConnectionLease`] outside that
/// application's context is announced at its next tenant connection registration or lease.
#[derive(Debug, Clone, laravel::event::Event)]
pub struct TenantConnectionEvicted {
    /// The evicted connection's name (`tenant_{key}` or `rls_tenant_{key}`).
    pub connection: String,
}

struct Entry {
    fingerprint: u64,
    config: ConnectionConfig,
    /// Whether the connection is registered with the database manager.
    open: bool,
    /// Live [`ConnectionLease`]s.
    leases: usize,
    /// The registry's clock when the connection was last registered, leased or released.
    last_used: u64,
    /// The registry's clock when this registration began: a lease taken before
    /// [`purge_connection`] doesn't count against a later registration under the same name.
    generation: u64,
    /// In-memory SQLite: never evicted, not counted.
    pinned: bool,
}

impl Entry {
    fn counted(&self) -> bool {
        self.open && !self.pinned
    }
}

/// The tenant connections of one application's database manager.
struct Registry {
    manager: Weak<DatabaseManager>,
    entries: HashMap<String, Entry>,
    open_count: usize,
    clock: u64,
    /// Evictions made outside the application's context, announced by its next registration
    /// or lease.
    pending: Vec<String>,
}

impl Registry {
    fn tick(&mut self) -> u64 {
        self.clock += 1;
        self.clock
    }

    /// Close idle, unpinned connections other than `keep`, least recently used first, until at
    /// most `cap` are open. Connections in use are skipped, so the result may stay above the cap.
    fn evict(&mut self, manager: &DatabaseManager, cap: Option<usize>, keep: &str) -> Vec<String> {
        let Some(cap) = cap else {
            return Vec::new();
        };
        if self.open_count <= cap {
            return Vec::new();
        }
        // Connections removed behind the registry's back (`DB::purge`) aren't open anymore.
        let registered = manager.connection_names();
        for (name, entry) in &mut self.entries {
            if entry.open && registered.binary_search(name).is_err() {
                self.open_count -= usize::from(entry.counted());
                entry.open = false;
            }
        }
        let mut idle: Vec<(u64, String)> = self
            .entries
            .iter()
            .filter(|(name, entry)| entry.counted() && entry.leases == 0 && name.as_str() != keep)
            .map(|(name, entry)| (entry.last_used, name.clone()))
            .collect();
        idle.sort_unstable();
        let excess = self.open_count.saturating_sub(cap);
        let mut evicted = Vec::new();
        for (_, name) in idle.into_iter().take(excess) {
            manager.remove_connection(&name);
            if let Some(entry) = self.entries.get_mut(&name) {
                entry.open = false;
                self.open_count -= 1;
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
        open_count: 0,
        clock: 0,
        pending: Vec::new(),
    });
    if !std::ptr::eq(registry.manager.as_ptr(), Arc::as_ptr(manager)) {
        *registry = Registry {
            manager: Arc::downgrade(manager),
            entries: HashMap::new(),
            open_count: 0,
            clock: 0,
            pending: Vec::new(),
        };
    }
    registry
}

fn manager() -> Arc<DatabaseManager> {
    laravel::db::manager().into()
}

fn cap() -> Option<usize> {
    crate::TenancyConfig::for_app(&laravel::config())
        .database
        .max_open_connections
}

/// Announce evictions in the current application context, when there is one. Registrations
/// and leases run in the context of the application whose manager they use; a released lease
/// announces only in its own application's context (see [`ConnectionLease`]'s `Drop`).
fn announce(evicted: Vec<String>) {
    if evicted.is_empty() || Context::current().is_none() {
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
/// least recently used idle tenant connections are closed to make room.
pub fn register_connection(name: &str, config: ConnectionConfig) {
    let manager = manager();
    let cap = cap();
    let source = source_text(&config);
    let fingerprint = fingerprint_with_source(&config, &source);
    let pinned = in_memory_sqlite(&config.source);
    let evicted = {
        let mut registries = lock();
        let registry = registry(&mut registries, &manager);
        let now = registry.tick();
        let exists = manager.configuration(name).is_ok();
        let previous = registry.entries.remove(name);
        registry.open_count -= usize::from(previous.as_ref().is_some_and(Entry::counted));
        let keep = exists
            && previous.as_ref().is_some_and(|previous| {
                previous.fingerprint == fingerprint
                    || (pinned && source_text(&previous.config) == source)
            });
        let entry = match previous {
            Some(mut previous) if keep => {
                previous.open = true;
                previous.last_used = now;
                previous
            }
            previous => {
                manager.add_connection(name.to_owned(), config.clone());
                // A replaced configuration keeps its leases and generation: the scopes holding
                // them use the same name.
                let (leases, generation) =
                    previous.map_or((0, now), |previous| (previous.leases, previous.generation));
                Entry {
                    fingerprint,
                    config,
                    open: true,
                    leases,
                    last_used: now,
                    generation,
                    pinned,
                }
            }
        };
        registry.open_count += usize::from(entry.counted());
        registry.entries.insert(name.to_owned(), entry);
        // The connection being registered is about to be used: never make room with it.
        let mut evicted = std::mem::take(&mut registry.pending);
        evicted.extend(registry.evict(&manager, cap, name));
        evicted
    };
    announce(evicted);
}

/// Refuse `name` as the connection of `tenant` when it is the application's own, which registering
/// or purging it would replace or remove for every tenant.
pub(crate) fn refuse_application_connection(tenant: &str, name: &str) -> laravel::Result<()> {
    if !belongs_to_application(name) {
        return Ok(());
    }
    Err(application_connection(tenant, name))
}

pub(super) fn application_connection(tenant: &str, name: &str) -> laravel::Error {
    crate::Error::InvalidDatabaseParameter(format!(
        "tenant `{tenant}`: `{name}` is a connection of the application"
    ))
    .into()
}

/// Whether the database manager has a connection `name` that wasn't registered for a tenant. An
/// evicted tenant connection is still known here, until it is purged.
fn belongs_to_application(name: &str) -> bool {
    let manager = manager();
    let mut registries = lock();
    !registry(&mut registries, &manager)
        .entries
        .contains_key(name)
        && manager.configuration(name).is_ok()
}

/// Remove `name` from the database manager and forget its registration, in one step under the
/// registry's lock: a registration in between would leave a connection no entry knows, which
/// [`refuse_application_connection`] takes for the application's.
pub(crate) fn purge_connection(name: &str) {
    let manager = manager();
    let mut registries = lock();
    let registry = registry(&mut registries, &manager);
    if manager.configuration(name).is_ok() {
        manager.remove_connection(name);
    }
    if let Some(entry) = registry.entries.remove(name) {
        registry.open_count -= usize::from(entry.counted());
    }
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
    /// The registration leased: see [`Entry::generation`].
    generation: u64,
    /// The cap when the lease was taken, enforced on release even outside the application
    /// context.
    cap: Option<usize>,
    /// The configuration of the application the lease was taken in, which identifies it
    /// without keeping anything alive.
    config: Weak<Config>,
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
        // Announce now only in the lease's own application (`laravel::config()` needs just a
        // context, unlike a service lookup); elsewhere, leave the notice to that application.
        let owner_current = Context::current().is_some()
            && self
                .config
                .upgrade()
                .is_some_and(|config| Arc::ptr_eq(&config, &laravel::config()));
        let evicted = {
            let mut registries = lock();
            let registry = registry(&mut registries, &self.manager);
            let now = registry.tick();
            if let Some(entry) = registry.entries.get_mut(&self.name)
                && entry.generation == self.generation
            {
                entry.leases = entry.leases.saturating_sub(1);
                entry.last_used = now;
            }
            // The released connection may be used again right away: leave it to the next
            // registration or release.
            let evicted = registry.evict(&self.manager, self.cap, &self.name);
            if owner_current {
                evicted
            } else {
                registry.pending.extend(evicted);
                Vec::new()
            }
        };
        announce(evicted);
    }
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
    let (evicted, generation) = {
        let mut registries = lock();
        let registry = registry(&mut registries, &manager);
        let now = registry.tick();
        let entry = registry.entries.get_mut(name)?;
        entry.leases += 1;
        entry.last_used = now;
        if !entry.open || manager.configuration(name).is_err() {
            manager.add_connection(name.to_owned(), entry.config.clone());
            registry.open_count += usize::from(!entry.open && !entry.pinned);
            entry.open = true;
        }
        let generation = entry.generation;
        let mut evicted = std::mem::take(&mut registry.pending);
        evicted.extend(registry.evict(&manager, cap, name));
        (evicted, generation)
    };
    announce(evicted);
    Some(ConnectionLease {
        manager,
        name: name.to_owned(),
        generation,
        cap,
        config: Arc::downgrade(&laravel::config()),
    })
}

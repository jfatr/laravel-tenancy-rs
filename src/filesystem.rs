//! Tenant storage, as stancl/tenancy's `FilesystemTenancyBootstrapper`, `CreateTenantStorage`,
//! `DeleteTenantStorage`, storage symlinks and `TenantAssetController`.
//!
//! laravel-rust builds its disks once, so `storage::disk("local")` can't be re-rooted per
//! tenant. Use [`disk`] instead: with the bootstrapper active it returns the disk rooted in the
//! tenant's directory, otherwise the configured disk. The tenant's directory is
//! `{base_path}/storage/{suffix_base}{key}` ([`tenant_storage_path`]); a local disk rooted inside
//! `{base_path}/storage` keeps its relative place in it (`storage/app` becomes
//! `storage/tenant{key}/app`, as v4's `root_override`), so the scoped disks, tenant storage
//! creation and deletion, and the public symlink all use one directory.

use crate::{BoxFuture, CurrentTenant, Error, TenancyBootstrapper, events::tenant_event};
use laravel::{
    config::filesystems::{DiskConfig, LocalDisk},
    http::Request,
    storage::{Disk, FileResponse},
};
use std::path::{Path, PathBuf};

const SUFFIX: &str = "tenancy.storage_suffix";

/// Refuse a tenant key that can't name a file or directory of its own: an empty key, one that
/// starts with a dot (`.`, `..`, hidden names and the deletion tombstones), or one with a path
/// separator or a NUL, and on Windows one with a `:` (a drive prefix such as `C:`, or an alternate
/// data stream). Storage directories, public symlinks and log directories are named after
/// the key, so such a key would reach outside its own directory. Keys that differ only in case
/// are not refused: on a case-insensitive file system (macOS's and Windows's defaults) they name
/// the same directories and share their files.
///
/// # Errors
/// Returns [`std::io::ErrorKind::InvalidInput`] for such a key.
pub(crate) fn check_path_key(tenant: &str) -> std::io::Result<()> {
    if tenant.is_empty()
        || tenant.starts_with('.')
        || tenant.contains(['/', '\\', '\0'])
        || (cfg!(windows) && tenant.contains(':'))
    {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            format!(
                "tenant key `{}` can't name a file: it is empty, starts with a dot, or has a path separator, a NUL or (on Windows) a `:`",
                tenant.escape_debug()
            ),
        ));
    }
    Ok(())
}
const DISKS: &str = "tenancy.storage_disks";

tenant_event!(
    /// A tenant's public storage symlink is about to be created.
    CreatingStorageSymlink
);
tenant_event!(
    /// A tenant's public storage symlink was created.
    StorageSymlinkCreated
);
tenant_event!(
    /// A tenant's public storage symlink is about to be removed.
    RemovingStorageSymlink
);
tenant_event!(
    /// A tenant's public storage symlink was removed.
    StorageSymlinkRemoved
);

/// Roots local disks in a directory per tenant.
#[derive(Debug, Clone)]
pub struct FilesystemTenancyBootstrapper {
    /// Disks to scope; others keep their root. The directory name's prefix is
    /// [`TenancyConfig::storage_suffix_base`](crate::TenancyConfig::storage_suffix_base).
    pub disks: Vec<String>,
}

impl Default for FilesystemTenancyBootstrapper {
    fn default() -> Self {
        Self {
            disks: vec!["local".into(), "public".into()],
        }
    }
}

impl FilesystemTenancyBootstrapper {
    /// The bootstrapper's name.
    pub const NAME: &'static str = "filesystem";
}

impl TenancyBootstrapper for FilesystemTenancyBootstrapper {
    fn name(&self) -> &'static str {
        Self::NAME
    }

    fn bootstrap<'a>(&'a self, tenant: &'a CurrentTenant) -> BoxFuture<'a, laravel::Result<()>> {
        Box::pin(async move {
            check_path_key(&tenant.id)?;
            crate::state::set(SUFFIX, tenant_directory_name(tenant));
            crate::state::set(DISKS, &self.disks);
            Ok(())
        })
    }

    fn revert(&self) -> BoxFuture<'_, laravel::Result<()>> {
        Box::pin(async {
            crate::state::forget(SUFFIX);
            crate::state::forget(DISKS);
            Ok(())
        })
    }
}

/// The current tenant's storage directory suffix, while the bootstrapper is active.
///
/// # Panics
/// Panics outside the application.
#[must_use]
pub fn suffix() -> Option<String> {
    state()?.suffix
}

/// The bootstrapper's state, read at once and without the other bootstrappers' values.
#[derive(serde::Deserialize)]
struct StorageState {
    #[serde(rename = "tenancy.storage_suffix")]
    suffix: Option<String>,
    #[serde(rename = "tenancy.storage_disks", default)]
    disks: Vec<String>,
}

fn state() -> Option<StorageState> {
    crate::state::read()
}

/// A disk scoped to the current tenant: a local disk listed in the bootstrapper's `disks`,
/// rooted in the tenant's directory. Other disks, and every disk in the central context, are
/// the configured ones. Scoped disks have no public URL; serve them with [`tenant_asset`].
///
/// # Errors
/// Returns storage errors for unknown disks.
///
/// # Panics
/// Panics outside the application.
pub fn disk(name: &str) -> laravel::Result<Disk> {
    match state() {
        Some(StorageState {
            suffix: Some(suffix),
            disks,
        }) if disks.iter().any(|disk| disk == name) => {
            match laravel::config().filesystems.disks.get(name) {
                Some(DiskConfig::Local(local)) => {
                    let mut scoped = LocalDisk::new(scoped_root(&local.root, &suffix));
                    scoped.public = local.public;
                    laravel::storage::build(DiskConfig::Local(scoped))
                }
                _ => laravel::storage::disk(name),
            }
        }
        _ => laravel::storage::disk(name),
    }
}

fn tenant_directory_name(tenant: &CurrentTenant) -> String {
    let app = laravel::config();
    let config = crate::TenancyConfig::for_app(&app);
    format!("{}{}", config.storage_suffix_base, tenant.id)
}

fn storage_root() -> PathBuf {
    laravel::config().app.base_path.join("storage")
}

/// A disk root moved into the tenant directory named `suffix`.
fn scoped_root(root: &Path, suffix: &str) -> PathBuf {
    let base = &laravel::config().app.base_path;
    let root = if root.is_absolute() {
        root.to_path_buf()
    } else {
        base.join(root)
    };
    match root.strip_prefix(storage_root()) {
        Ok(relative) => storage_root().join(suffix).join(relative),
        Err(_) => root.join(suffix),
    }
}

/// The tenant's storage directory, `{base_path}/storage/{suffix_base}{key}`
/// (`suffix_storage_path`). The bootstrapper and the storage actions refuse a key that can't
/// name a directory (empty, starting with a dot, or with a path separator or a NUL).
#[must_use]
pub fn tenant_storage_path(tenant: &CurrentTenant) -> PathBuf {
    storage_root().join(tenant_directory_name(tenant))
}

/// Create the tenant's storage directory (`CreateTenantStorage`).
///
/// # Errors
/// Returns filesystem errors, and an invalid-input error for a key that can't name a directory.
pub fn create_tenant_storage(tenant: &CurrentTenant) -> laravel::Result<()> {
    check_path_key(&tenant.id)?;
    std::fs::create_dir_all(tenant_storage_path(tenant).join("app").join("public"))?;
    Ok(())
}

/// Delete the tenant's storage directory (`DeleteTenantStorage`).
///
/// Tenant log files kept there ([`TenantLogs::in_tenant_storage`](crate::logs::TenantLogs::in_tenant_storage))
/// are closed first, and the log writers wait while the directory is renamed to
/// `.{tenant id}.deleting` next to it (`_{tenant id}.deleting` when the storage suffix starts
/// with a dot), which is then removed; lines logged meanwhile go to new files. That name differs
/// from every tenant's directory and tombstone, whatever the storage suffix. One left by a failed
/// deletion is removed first, and a call running while another one removes it returns once it is
/// gone. It blocks, so async code calls it through `laravel::task::spawn_blocking`.
///
/// # Errors
/// Returns filesystem errors other than a missing directory, also when the tombstone can't be
/// removed (or named: it is 10 bytes longer than the key), and an invalid-input error for a key
/// that can't name a directory.
pub fn delete_tenant_storage(tenant: &CurrentTenant) -> laravel::Result<()> {
    fn remove(path: &Path) -> std::io::Result<()> {
        match std::fs::remove_dir_all(path) {
            Err(error) if error.kind() != std::io::ErrorKind::NotFound => Err(error),
            _ => Ok(()),
        }
    }

    check_path_key(&tenant.id)?;
    let path = tenant_storage_path(tenant);
    let tombstone = tombstone(&path, &tenant.id);
    remove(&tombstone)?;
    // Only the rename runs while the writers wait; it stays on the same filesystem. A missing
    // directory may have been renamed by a concurrent call: either way the tombstone must go.
    match crate::logs::while_closed(&tenant.id, || std::fs::rename(&path, &tombstone)) {
        Err(error) if error.kind() != std::io::ErrorKind::NotFound => return Err(error.into()),
        _ => {}
    }
    remove(&tombstone)?;
    Ok(())
}

/// Where [`delete_tenant_storage`] moves the tenant's directory `path` before removing it: next to
/// it, so the rename stays on one filesystem. Every tenant directory there starts like `path`'s
/// name: with the suffix's last segment, or with a key, which never starts with a dot
/// ([`check_path_key`]). The tombstone starts with another character, so it is never a tenant's
/// directory, and with the key, so it is never another tenant's tombstone.
fn tombstone(path: &Path, tenant: &str) -> PathBuf {
    let dotted = path
        .file_name()
        .is_some_and(|name| name.as_encoded_bytes().starts_with(b"."));
    let lead = if dotted { '_' } else { '.' };
    path.with_file_name(format!("{lead}{tenant}.deleting"))
}

/// The public symlink of a tenant's public storage, `public/public-{key}`.
#[must_use]
pub fn storage_symlink_path(tenant: &CurrentTenant) -> PathBuf {
    laravel::config()
        .app
        .base_path
        .join("public")
        .join(format!("public-{}", tenant.id))
}

/// Link `public/public-{key}` to the tenant's public storage (`CreateStorageSymlinksAction`).
///
/// # Errors
/// Returns filesystem and listener errors, and an invalid-input error for a key that can't name
/// a file.
pub async fn create_storage_symlink(tenant: &CurrentTenant) -> laravel::Result<()> {
    check_path_key(&tenant.id)?;
    CreatingStorageSymlink {
        tenant: tenant.clone(),
    }
    .dispatch()
    .await?;
    let target = tenant_storage_path(tenant).join("app").join("public");
    let link = storage_symlink_path(tenant);
    std::fs::create_dir_all(&target)?;
    if let Some(parent) = link.parent() {
        std::fs::create_dir_all(parent)?;
    }
    #[cfg(unix)]
    std::os::unix::fs::symlink(&target, &link)?;
    #[cfg(windows)]
    std::os::windows::fs::symlink_dir(&target, &link)?;
    StorageSymlinkCreated {
        tenant: tenant.clone(),
    }
    .dispatch()
    .await
}

/// Remove the tenant's public storage symlink (`RemoveStorageSymlinksAction`).
///
/// # Errors
/// Returns filesystem and listener errors, and an invalid-input error for a key that can't name
/// a file.
pub async fn remove_storage_symlink(tenant: &CurrentTenant) -> laravel::Result<()> {
    check_path_key(&tenant.id)?;
    RemovingStorageSymlink {
        tenant: tenant.clone(),
    }
    .dispatch()
    .await?;
    let link = storage_symlink_path(tenant);
    if link.symlink_metadata().is_ok() {
        std::fs::remove_file(link)?;
    }
    StorageSymlinkRemoved {
        tenant: tenant.clone(),
    }
    .dispatch()
    .await
}

/// Serve a file of the current tenant's `public` disk, as `TenantAssetController`. Register it on
/// a tenant route with a `path` parameter, such as `/tenancy/assets/{*path}`.
///
/// # Errors
/// Returns `404` for missing files and paths that leave the disk.
#[expect(clippy::unused_async, reason = "route handlers are async")]
pub async fn tenant_asset(request: Request) -> laravel::Result<FileResponse> {
    crate::tenant_id().ok_or(Error::NotInitialized)?;
    let path = request
        .route("path")
        .ok_or_else(|| laravel::abort(404))?
        .to_owned();
    if path.split('/').any(|segment| segment == "..") {
        return Err(laravel::abort(404));
    }
    disk("public")?.response(&path)
}

#[cfg(test)]
mod tests {
    use super::{check_path_key, tombstone};
    use crate::TenantId;
    use std::path::Path;

    #[test]
    fn the_tombstone_is_never_a_tenant_directory() {
        let tenant: TenantId = "0193a4c4-7d0e-7b4c-9d0a-2f1e3c4b5a69".to_owned();
        for suffix in ["tenant", "", ".", ".deleting-", "nested/", "nested/."] {
            let live = Path::new("storage").join(format!("{suffix}{tenant}"));
            let tombstone = tombstone(&live, &tenant);
            assert_ne!(tombstone, live);
            assert_eq!(tombstone.parent(), live.parent());
            // Every tenant directory next to it starts with the suffix's last segment, or with a
            // key, which never starts with a dot.
            let tail = suffix.rsplit('/').next().unwrap();
            let name = tombstone.file_name().unwrap().to_str().unwrap();
            if tail.is_empty() {
                assert!(name.starts_with('.'), "{name}");
            } else {
                assert!(!name.starts_with(tail), "{name}");
            }
        }
    }

    #[test]
    fn another_tenants_key_can_not_name_this_tombstone() {
        // With suffix `.`, the tenant `acme.deleting` lives in `.acme.deleting`.
        let live = Path::new("storage").join(".acme");
        assert_ne!(
            tombstone(&live, "acme"),
            Path::new("storage").join(".acme.deleting")
        );
    }

    #[test]
    fn keys_that_can_not_name_a_directory_are_refused() {
        for key in ["", ".", "..", ".hidden", "../up", "a/b", "a\\b", "a\0b"] {
            assert!(check_path_key(key).is_err(), "{key:?}");
        }
        for key in [
            "acme",
            "0193a4c4-7d0e-7b4c-9d0a-2f1e3c4b5a69",
            "a.b",
            "-a",
            "a b",
        ] {
            assert!(check_path_key(key).is_ok(), "{key:?}");
        }
        // A drive prefix replaces the whole path in `Path::join` on Windows.
        for key in ["C:", "C:x", "a:b"] {
            assert_eq!(check_path_key(key).is_err(), cfg!(windows), "{key:?}");
        }
    }
}

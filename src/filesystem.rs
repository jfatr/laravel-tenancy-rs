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
    crate::state::get(SUFFIX)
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
    let scoped_disks: Vec<String> = crate::state::get(DISKS).unwrap_or_default();
    match suffix() {
        Some(suffix) if scoped_disks.iter().any(|disk| disk == name) => {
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
    format!(
        "{}{}",
        crate::TenancyConfig::current().storage_suffix_base,
        tenant.id
    )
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
/// (`suffix_storage_path`).
#[must_use]
pub fn tenant_storage_path(tenant: &CurrentTenant) -> PathBuf {
    storage_root().join(tenant_directory_name(tenant))
}

/// Create the tenant's storage directory (`CreateTenantStorage`).
///
/// # Errors
/// Returns filesystem errors.
pub fn create_tenant_storage(tenant: &CurrentTenant) -> laravel::Result<()> {
    std::fs::create_dir_all(tenant_storage_path(tenant).join("app").join("public"))?;
    Ok(())
}

/// Delete the tenant's storage directory (`DeleteTenantStorage`).
///
/// Tenant log files kept there ([`TenantLogs::in_tenant_storage`](crate::logs::TenantLogs::in_tenant_storage))
/// are closed first, and the log writers wait while the directory is renamed to
/// `.{tenant id}.deleting` next to it, which is then removed; lines logged meanwhile go to new
/// files. That name stays short, and differs from every tenant's directory, whatever the storage
/// suffix. One left by a failed deletion is
/// removed first, and a call running while another one removes it returns once it is gone. It blocks, so async code calls it through
/// `laravel::task::spawn_blocking`.
///
/// # Errors
/// Returns filesystem errors other than a missing directory, also when `.{tenant id}.deleting`
/// can't be removed.
pub fn delete_tenant_storage(tenant: &CurrentTenant) -> laravel::Result<()> {
    fn remove(path: &Path) -> std::io::Result<()> {
        match std::fs::remove_dir_all(path) {
            Err(error) if error.kind() != std::io::ErrorKind::NotFound => Err(error),
            _ => Ok(()),
        }
    }

    let path = tenant_storage_path(tenant);
    let tombstone = tombstone(&path, tenant.id);
    remove(&tombstone)?;
    // Only the rename runs while the writers wait; it stays on the same filesystem. A missing
    // directory may have been renamed by a concurrent call: either way the tombstone must go.
    match crate::logs::while_closed(tenant.id, || std::fs::rename(&path, &tombstone)) {
        Err(error) if error.kind() != std::io::ErrorKind::NotFound => return Err(error.into()),
        _ => {}
    }
    remove(&tombstone)?;
    Ok(())
}

/// Where [`delete_tenant_storage`] moves the tenant's directory `path` before removing it: next to
/// it, so the rename stays on one filesystem. Tenant directories end with their id, a UUID, and
/// this name ends with `.deleting`, so it is never one of them whatever the suffix; it stays 46
/// bytes long.
fn tombstone(path: &Path, tenant: crate::TenantId) -> PathBuf {
    path.with_file_name(format!(".{tenant}.deleting"))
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
/// Returns filesystem and listener errors.
pub async fn create_storage_symlink(tenant: &CurrentTenant) -> laravel::Result<()> {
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
/// Returns filesystem and listener errors.
pub async fn remove_storage_symlink(tenant: &CurrentTenant) -> laravel::Result<()> {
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
    use super::tombstone;
    use crate::TenantId;
    use std::path::Path;

    #[test]
    fn the_tombstone_is_never_a_tenant_directory() {
        let tenant: TenantId = "0193a4c4-7d0e-7b4c-9d0a-2f1e3c4b5a69".parse().unwrap();
        for suffix in ["tenant", "", ".", ".deleting-", "nested/"] {
            let live = Path::new("storage").join(format!("{suffix}{tenant}"));
            let tombstone = tombstone(&live, tenant);
            assert_ne!(tombstone, live);
            assert_eq!(tombstone.parent(), live.parent());
            assert_eq!(tombstone.file_name().unwrap().len(), 46);
        }
    }
}

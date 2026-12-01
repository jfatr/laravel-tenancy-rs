//! Tenant storage, as stancl/tenancy's `FilesystemTenancyBootstrapper`, `CreateTenantStorage`,
//! `DeleteTenantStorage`, storage symlinks and `TenantAssetController`.
//!
//! laravel-rust builds its disks once, so `storage::disk("local")` can't be re-rooted per
//! tenant. Use [`disk`] instead: with the bootstrapper active it returns the disk rooted in the
//! tenant's directory (`{root}/{suffix_base}{tenant}`), otherwise the configured disk.

use crate::{BoxFuture, CurrentTenant, Error, TenancyBootstrapper, events::tenant_event};
use laravel::{
    config::filesystems::{DiskConfig, LocalDisk},
    context,
    http::Request,
    storage::{Disk, FileResponse},
};
use std::path::PathBuf;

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
    /// Disks to scope; others keep their root.
    pub disks: Vec<String>,
    /// Prefix of the tenant directory name (`suffix_base`).
    pub suffix_base: String,
}

impl Default for FilesystemTenancyBootstrapper {
    fn default() -> Self {
        Self {
            disks: vec!["local".into(), "public".into()],
            suffix_base: "tenant".into(),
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
            context::add_hidden(SUFFIX, format!("{}{}", self.suffix_base, tenant.id));
            context::add_hidden(DISKS, &self.disks);
            Ok(())
        })
    }

    fn revert(&self) -> BoxFuture<'_, laravel::Result<()>> {
        Box::pin(async {
            context::forget_hidden(SUFFIX);
            context::forget_hidden(DISKS);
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
    context::get_hidden(SUFFIX)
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
    let scoped_disks: Vec<String> = context::get_hidden(DISKS).unwrap_or_default();
    match suffix() {
        Some(suffix) if scoped_disks.iter().any(|disk| disk == name) => {
            match laravel::config().filesystems.disks.get(name) {
                Some(DiskConfig::Local(local)) => {
                    let mut scoped = LocalDisk::new(local.root.join(&suffix));
                    scoped.public = local.public;
                    laravel::storage::build(DiskConfig::Local(scoped))
                }
                _ => laravel::storage::disk(name),
            }
        }
        _ => laravel::storage::disk(name),
    }
}

/// The tenant's storage directory, `{base_path}/storage/tenant{key}` (`suffix_storage_path`).
#[must_use]
pub fn tenant_storage_path(tenant: &CurrentTenant) -> PathBuf {
    laravel::config()
        .app
        .base_path
        .join("storage")
        .join(format!("tenant{}", tenant.id))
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
/// # Errors
/// Returns filesystem errors other than a missing directory.
pub fn delete_tenant_storage(tenant: &CurrentTenant) -> laravel::Result<()> {
    match std::fs::remove_dir_all(tenant_storage_path(tenant)) {
        Err(error) if error.kind() != std::io::ErrorKind::NotFound => Err(error.into()),
        _ => Ok(()),
    }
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

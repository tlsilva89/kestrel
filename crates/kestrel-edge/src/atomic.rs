use std::fs::{self, File};
use std::io::Write;
use std::path::Path;

use kestrel_core::new_uuid_v7;

/// Atomically writes bytes to `target` via temp file + fsync + rename.
/// Prevents half-written files on power loss or sudden USB drive removal.
pub fn write_atomic(target: &Path, bytes: &[u8]) -> std::io::Result<()> {
    let parent = target
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));

    fs::create_dir_all(parent)?;

    let base_name = target
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("kestrel");
    let tmp_path = parent.join(format!(".{base_name}.tmp.{}", new_uuid_v7()));

    {
        let mut file = File::create(&tmp_path)?;
        file.write_all(bytes)?;
        file.sync_all()?;
    }

    fs::rename(&tmp_path, target)?;
    Ok(())
}

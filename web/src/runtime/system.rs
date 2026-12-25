//! Process and disk metrics collection via `sysinfo`.

use std::path::Path;

use log::{debug, warn};
use sysinfo::{Disks, Pid, ProcessRefreshKind, ProcessesToUpdate, System};
use tokio::sync::RwLock;

use crate::dto::{DiskInfo, ProcessInfo};

pub(crate) async fn collect_process(system: &RwLock<Option<System>>) -> ProcessInfo {
    let pid = Pid::from_u32(std::process::id());
    let mut guard = system.write().await;
    if let Some(sys) = guard.as_mut() {
        sys.refresh_processes_specifics(
            ProcessesToUpdate::Some(&[pid]),
            false,
            ProcessRefreshKind::nothing().with_cpu().with_memory(),
        );
        sys.refresh_memory();
    }
    let sys = guard.as_ref();
    let (cpu, mem_used) = sys
        .and_then(|s| s.process(pid))
        .map_or((0.0_f32, 0_u64), |p| ((p.cpu_usage() * 10.0).round() / 10.0, p.memory()));
    let mem_free = cgroup_free_memory().unwrap_or_else(|| {
        sys.map_or(0, |s| match s.available_memory() {
            0 => s.free_memory(),
            available => available,
        })
    });
    ProcessInfo {
        cpu_used_percent: cpu,
        memory_used_bytes: mem_used,
        memory_used_pretty: bytesize::ByteSize(mem_used).to_string(),
        memory_free_bytes: mem_free,
        memory_free_pretty: bytesize::ByteSize(mem_free).to_string(),
    }
}

#[cfg(target_os = "linux")]
fn cgroup_free_memory() -> Option<u64> {
    let max = std::fs::read_to_string("/sys/fs/cgroup/memory.max")
        .ok()?
        .trim()
        .parse::<u64>()
        .ok()?;
    let current = std::fs::read_to_string("/sys/fs/cgroup/memory.current")
        .ok()?
        .trim()
        .parse::<u64>()
        .ok()?;
    Some(max.saturating_sub(current))
}

#[cfg(not(target_os = "linux"))]
const fn cgroup_free_memory() -> Option<u64> {
    None
}

pub(crate) fn collect_disk(db_path: &Path) -> DiskInfo {
    let db_size_bytes = std::fs::metadata(db_path).map_or(0, |m| m.len());
    let disks = Disks::new_with_refreshed_list()
        .inspect_err(|err| warn!("web: disk metrics unavailable: {err}"))
        .ok();
    let canonical = std::fs::canonicalize(db_path).unwrap_or_else(|err| {
        debug!(
            "web: collect_disk: canonicalize({}) failed: {err}; falling back to raw path",
            db_path.display()
        );
        db_path.to_path_buf()
    });
    let best = disks
        .iter()
        .flat_map(|disks| disks.iter())
        .filter(|d| canonical.starts_with(d.mount_point()))
        .max_by_key(|d| d.mount_point().as_os_str().len());
    let (free_bytes, total_bytes, mount) = best.map_or((0, 0, String::new()), |d| {
        (d.available_space(), d.total_space(), d.mount_point().display().to_string())
    });
    DiskInfo {
        db_path: db_path.display().to_string(),
        db_size_bytes,
        db_size_pretty: bytesize::ByteSize(db_size_bytes).to_string(),
        mount_point: mount,
        total_bytes,
        total_pretty: bytesize::ByteSize(total_bytes).to_string(),
        free_bytes,
        free_pretty: bytesize::ByteSize(free_bytes).to_string(),
    }
}

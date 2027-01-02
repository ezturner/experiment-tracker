//! Pluggable, off-GIL hardware telemetry (`HardwareProbe`), container-aware cgroup v2 + `/proc`
//! host probing, and safe `nvidia-smi` GPU utilization/memory/power/thermal probing.

use std::{
    path::{Path, PathBuf},
    sync::{
        Arc, Condvar, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    thread::JoinHandle,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

/// Thermal & clock state for the local accelerator, auto-attached onto `RankTrace` uploads when
/// those fields are missing.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct DeviceThermals {
    pub temp_c: Option<f32>,
    pub clock_mhz: Option<f32>,
    pub throttled: bool,
}

/// Pluggable hardware telemetry probe (host cgroup/proc, NVIDIA NVML, or custom TPU/ROCm/Trainium).
pub trait HardwareProbe: Send + Sync {
    fn name(&self) -> &'static str;
    /// Collects one snapshot of `(metric_name, value)` samples. Called on the dedicated sampler thread.
    fn sample(&mut self) -> Vec<(String, f64)>;
    /// Optional latest local-device thermal/throttle state for attaching to profiler traces.
    fn device_thermals(&self) -> Option<DeviceThermals> {
        None
    }
}

// ------------------------------------------------------------------------------- HostProbe (cgroup v2 + /proc)

/// Container-aware Linux host probe: prefers cgroup v2 (`/sys/fs/cgroup`) for CPU & RAM inside
/// Kubernetes/SLURM pods, falling back to `/proc/stat` and `/proc/meminfo`, plus `/proc/diskstats`
/// and `/proc/net/dev` for storage & network/interconnect throughput.
pub struct HostProbe {
    cgroup_root: PathBuf,
    proc_root: PathBuf,
    prev_at: Option<Instant>,
    prev_cg_cpu_usec: Option<u64>,
    prev_proc_cpu: Option<(u64, u64)>,
    prev_disk_sectors: Option<(u64, u64)>,
    prev_net_bytes: Option<(u64, u64)>,
}

impl Default for HostProbe {
    fn default() -> Self {
        Self::new(detect_cgroup_v2_dir(Path::new("/proc/self/cgroup"), Path::new("/sys/fs/cgroup")), "/proc")
    }
}

/// Resolves the process's actual cgroup v2 directory from `/proc/self/cgroup` (`0::<rel_path>`),
/// falling back to `cgroup_root` when running at root or without cgroup v2.
pub fn detect_cgroup_v2_dir(proc_self_cgroup: &Path, cgroup_root: &Path) -> PathBuf {
    if let Ok(text) = std::fs::read_to_string(proc_self_cgroup) {
        for line in text.lines() {
            if let Some(rel) = line.strip_prefix("0::") {
                let rel = rel.trim().trim_start_matches('/');
                if !rel.is_empty() {
                    let cand = cgroup_root.join(rel);
                    if cand.is_dir() {
                        return cand;
                    }
                }
            }
        }
    }
    cgroup_root.to_path_buf()
}

/// Walks `cgroup_dir` up through ancestor cgroup directories (up to 16 levels, skipping leaves
/// where the cpu controller is not enabled and `cpu.max` is absent) and returns the tightest
/// finite CPU core limit.
fn effective_cgroup_cpu_max(cgroup_dir: &Path) -> Option<f64> {
    let mut best: Option<f64> = None;
    let mut cur = Some(cgroup_dir);
    for _ in 0..16 {
        let Some(dir) = cur else { break };
        if let Ok(text) = std::fs::read_to_string(dir.join("cpu.max"))
            && let Some(cores) = parse_cgroup_v2_cpu_max(&text)
        {
            best = Some(best.map_or(cores, |b| b.min(cores)));
        }
        cur = dir.parent();
    }
    best
}

/// Walks `cgroup_dir` up through ancestor cgroup directories and returns the tightest finite memory limit.
fn effective_cgroup_mem_max(cgroup_dir: &Path) -> Option<u64> {
    let mut best: Option<u64> = None;
    let mut cur = Some(cgroup_dir);
    for _ in 0..16 {
        let Some(dir) = cur else { break };
        if let Ok(text) = std::fs::read_to_string(dir.join("memory.max")) {
            let t = text.trim();
            if t != "max"
                && let Ok(bytes) = t.parse::<u64>()
            {
                best = Some(best.map_or(bytes, |b| b.min(bytes)));
            }
        }
        cur = dir.parent();
    }
    best
}

impl HostProbe {
    pub fn new(cgroup_root: impl Into<PathBuf>, proc_root: impl Into<PathBuf>) -> Self {
        Self {
            cgroup_root: cgroup_root.into(),
            proc_root: proc_root.into(),
            prev_at: None,
            prev_cg_cpu_usec: None,
            prev_proc_cpu: None,
            prev_disk_sectors: None,
            prev_net_bytes: None,
        }
    }

    fn host_cores(&self) -> f64 {
        std::thread::available_parallelism().map_or(1, |n| n.get()) as f64
    }

    /// Samples host metrics with an explicit `elapsed_secs` (used by unit tests for deterministic rates).
    pub fn sample_with_elapsed(&mut self, elapsed_secs: Option<f64>) -> Vec<(String, f64)> {
        let mut out = Vec::with_capacity(8);

        // 1) CPU utilization: prefer cgroup v2 `cpu.stat` + min ancestor `cpu.max`, fallback to `/proc/stat`.
        let cg_cpu_stat = std::fs::read_to_string(self.cgroup_root.join("cpu.stat")).ok();
        if let Some(usage_usec) = cg_cpu_stat.as_deref().and_then(parse_cgroup_v2_cpu_stat) {
            if let (Some(prev), Some(dt)) = (self.prev_cg_cpu_usec, elapsed_secs)
                && dt > 1e-6
                && usage_usec >= prev
            {
                let cores = effective_cgroup_cpu_max(&self.cgroup_root).unwrap_or_else(|| self.host_cores()).max(1e-6);
                let delta_secs = (usage_usec - prev) as f64 / 1_000_000.0;
                let pct = ((delta_secs / (dt * cores)) * 100.0).clamp(0.0, 100.0);
                out.push(("sys/cpu_util_pct".into(), pct));
            }
            self.prev_cg_cpu_usec = Some(usage_usec);
        } else if let Ok(stat) = std::fs::read_to_string(self.proc_root.join("stat"))
            && let Some((busy, total)) = parse_proc_stat_cpu(&stat)
        {
            if let Some((pb, pt)) = self.prev_proc_cpu
                && total > pt
                && busy >= pb
            {
                let pct = ((busy - pb) as f64 / (total - pt) as f64) * 100.0;
                out.push(("sys/cpu_util_pct".into(), pct.clamp(0.0, 100.0)));
            }
            self.prev_proc_cpu = Some((busy, total));
        }

        // 2) Memory usage: prefer cgroup v2 `memory.current` + min ancestor `memory.max`, fallback to `/proc/meminfo`.
        let cg_mem_cur = std::fs::read_to_string(self.cgroup_root.join("memory.current")).ok();
        let proc_mem = std::fs::read_to_string(self.proc_root.join("meminfo")).ok();
        let proc_total = proc_mem.as_deref().and_then(parse_proc_meminfo).map(|(_, t)| t);

        if let Some(cur_s) = cg_mem_cur.as_deref()
            && let Some((used, _)) = parse_cgroup_v2_memory(cur_s, None)
        {
            let limit = effective_cgroup_mem_max(&self.cgroup_root);
            let gib = used as f64 / (1024.0 * 1024.0 * 1024.0);
            out.push(("sys/ram_used_gib".into(), gib));
            if let Some(cap) = limit.or(proc_total)
                && cap > 0
            {
                out.push(("sys/ram_util_pct".into(), ((used as f64 / cap as f64) * 100.0).clamp(0.0, 100.0)));
            }
        } else if let Some((used, total)) = proc_mem.as_deref().and_then(parse_proc_meminfo) {
            out.push(("sys/ram_used_gib".into(), used as f64 / (1024.0 * 1024.0 * 1024.0)));
            if total > 0 {
                out.push(("sys/ram_util_pct".into(), ((used as f64 / total as f64) * 100.0).clamp(0.0, 100.0)));
            }
        }

        // 3) Disk I/O (`/proc/diskstats`): 512-byte sectors read/written -> MB/s.
        if let Ok(ds) = std::fs::read_to_string(self.proc_root.join("diskstats"))
            && let Some((r_sec, w_sec)) = parse_proc_diskstats(&ds)
        {
            if let (Some((pr, pw)), Some(dt)) = (self.prev_disk_sectors, elapsed_secs)
                && dt > 1e-6
            {
                let r_mb_s = (r_sec.saturating_sub(pr) as f64 * 512.0) / (dt * 1_048_576.0);
                let w_mb_s = (w_sec.saturating_sub(pw) as f64 * 512.0) / (dt * 1_048_576.0);
                out.push(("sys/disk_read_mb_s".into(), r_mb_s));
                out.push(("sys/disk_write_mb_s".into(), w_mb_s));
            }
            self.prev_disk_sectors = Some((r_sec, w_sec));
        }

        // 4) Network / interconnect I/O (`/proc/net/dev`, excluding loopback) -> MB/s.
        if let Ok(nd) = std::fs::read_to_string(self.proc_root.join("net/dev"))
            && let Some((rx, tx)) = parse_proc_net_dev(&nd)
        {
            if let (Some((prx, ptx)), Some(dt)) = (self.prev_net_bytes, elapsed_secs)
                && dt > 1e-6
            {
                let rx_mb_s = rx.saturating_sub(prx) as f64 / (dt * 1_048_576.0);
                let tx_mb_s = tx.saturating_sub(ptx) as f64 / (dt * 1_048_576.0);
                out.push(("sys/net_rx_mb_s".into(), rx_mb_s));
                out.push(("sys/net_tx_mb_s".into(), tx_mb_s));
            }
            self.prev_net_bytes = Some((rx, tx));
        }

        out
    }
}

impl HardwareProbe for HostProbe {
    fn name(&self) -> &'static str {
        "host_cgroup_proc"
    }

    fn sample(&mut self) -> Vec<(String, f64)> {
        let now = Instant::now();
        let dt = self.prev_at.map(|p| now.saturating_duration_since(p).as_secs_f64());
        self.prev_at = Some(now);
        self.sample_with_elapsed(dt)
    }
}

/// Parses `usage_usec <N>` from Linux cgroup v2 `cpu.stat`.
pub fn parse_cgroup_v2_cpu_stat(text: &str) -> Option<u64> {
    for line in text.lines() {
        let mut parts = line.split_whitespace();
        if parts.next() == Some("usage_usec") {
            return parts.next()?.parse::<u64>().ok();
        }
    }
    None
}

/// Parses `<quota> <period>` from Linux cgroup v2 `cpu.max` into effective core count.
pub fn parse_cgroup_v2_cpu_max(text: &str) -> Option<f64> {
    let mut parts = text.split_whitespace();
    let quota_s = parts.next()?;
    if quota_s == "max" {
        return None;
    }
    let quota: f64 = quota_s.parse().ok()?;
    let period: f64 = parts.next()?.parse().ok()?;
    if quota > 0.0 && period > 0.0 { Some(quota / period) } else { None }
}

/// Parses cgroup v2 `memory.current` and optional `memory.max` (`"max"` -> `None`).
pub fn parse_cgroup_v2_memory(current_text: &str, max_text: Option<&str>) -> Option<(u64, Option<u64>)> {
    let cur = current_text.trim().parse::<u64>().ok()?;
    let max = max_text.and_then(|s| {
        let t = s.trim();
        if t == "max" { None } else { t.parse::<u64>().ok() }
    });
    Some((cur, max))
}

/// Parses the aggregate `cpu ...` line of `/proc/stat` into `(busy_jiffies, total_jiffies)`.
pub fn parse_proc_stat_cpu(text: &str) -> Option<(u64, u64)> {
    let line = text.lines().find(|l| l.starts_with("cpu "))?;
    let vals: Vec<u64> = line.split_whitespace().skip(1).filter_map(|s| s.parse::<u64>().ok()).collect();
    if vals.len() < 4 {
        return None;
    }
    let idle = vals[3].saturating_add(vals.get(4).copied().unwrap_or(0));
    let total: u64 = vals.iter().copied().sum();
    Some((total.saturating_sub(idle), total))
}

/// Parses `/proc/meminfo` into `(used_bytes, total_bytes)`.
pub fn parse_proc_meminfo(text: &str) -> Option<(u64, u64)> {
    let mut total_kb: Option<u64> = None;
    let mut avail_kb: Option<u64> = None;
    let mut free_kb: Option<u64> = None;
    for line in text.lines() {
        let mut parts = line.split_whitespace();
        let Some(k) = parts.next() else { continue };
        let Some(v) = parts.next().and_then(|s| s.parse::<u64>().ok()) else { continue };
        match k {
            "MemTotal:" => total_kb = Some(v),
            "MemAvailable:" => avail_kb = Some(v),
            "MemFree:" => free_kb = Some(v),
            _ => {}
        }
    }
    let total = total_kb?;
    let avail = avail_kb.or(free_kb).unwrap_or(0);
    let used = total.saturating_sub(avail);
    Some((used.saturating_mul(1024), total.saturating_mul(1024)))
}

/// Parses `/proc/diskstats` summing whole-device read & write sectors (512 bytes each).
pub fn parse_proc_diskstats(text: &str) -> Option<(u64, u64)> {
    let mut read_sectors = 0u64;
    let mut write_sectors = 0u64;
    let mut found = false;
    for line in text.lines() {
        let cols: Vec<&str> = line.split_whitespace().collect();
        if cols.len() < 14 {
            continue;
        }
        let dev = cols[2];
        // Skip loop/ram devices and numbered partitions (e.g. `sda1`, `nvme0n1p1`) to avoid double counting.
        if dev.starts_with("loop") || dev.starts_with("ram") || is_partition_name(dev) {
            continue;
        }
        if let (Ok(rs), Ok(ws)) = (cols[5].parse::<u64>(), cols[9].parse::<u64>()) {
            read_sectors = read_sectors.saturating_add(rs);
            write_sectors = write_sectors.saturating_add(ws);
            found = true;
        }
    }
    found.then_some((read_sectors, write_sectors))
}

fn is_partition_name(dev: &str) -> bool {
    if let Some((_, tail)) = dev.rsplit_once('p')
        && dev.starts_with("nvme")
        && !tail.is_empty()
        && tail.bytes().all(|b| b.is_ascii_digit())
    {
        return true;
    }
    (dev.starts_with("sd") || dev.starts_with("vd") || dev.starts_with("xvd"))
        && dev.as_bytes().last().is_some_and(u8::is_ascii_digit)
}

/// Parses `/proc/net/dev` summing RX & TX bytes across all non-loopback interfaces.
pub fn parse_proc_net_dev(text: &str) -> Option<(u64, u64)> {
    let mut rx_total = 0u64;
    let mut tx_total = 0u64;
    let mut found = false;
    for line in text.lines().skip(2) {
        let Some((iface, rest)) = line.split_once(':') else { continue };
        let iface = iface.trim();
        if iface == "lo" || iface.is_empty() {
            continue;
        }
        let cols: Vec<&str> = rest.split_whitespace().collect();
        if cols.len() < 10 {
            continue;
        }
        if let (Ok(rx), Ok(tx)) = (cols[0].parse::<u64>(), cols[8].parse::<u64>()) {
            rx_total = rx_total.saturating_add(rx);
            tx_total = tx_total.saturating_add(tx);
            found = true;
        }
    }
    found.then_some((rx_total, tx_total))
}

// ------------------------------------------------------------------------------- NVIDIA GPU (safe nvidia-smi probe)

/// NVML throttle-reason bitmask flags (NVIDIA NVML C API, also reported by `nvidia-smi`).
pub const NVML_THROTTLE_SW_THERMAL_SLOWDOWN: u64 = 0x0000_0000_0000_0020;
pub const NVML_THROTTLE_HW_THERMAL_SLOWDOWN: u64 = 0x0000_0000_0000_0040;
pub const NVML_THROTTLE_HW_POWER_BRAKE_SLOWDOWN: u64 = 0x0000_0000_0000_0080;

/// Returns `true` if the NVML throttle bitmask indicates thermal or power-brake throttling.
pub fn is_nvml_throttled(reasons: u64) -> bool {
    reasons
        & (NVML_THROTTLE_SW_THERMAL_SLOWDOWN
            | NVML_THROTTLE_HW_THERMAL_SLOWDOWN
            | NVML_THROTTLE_HW_POWER_BRAKE_SLOWDOWN)
        != 0
}

mod nvidia_smi {
    use super::*;
    use std::{
        io::Read,
        process::{Command, Stdio},
        sync::mpsc,
    };

    const MAX_SMI_STDOUT_BYTES: usize = 256 * 1024;
    const SMI_TIMEOUT: Duration = Duration::from_secs(2);

    const QUERY_VARIANTS: &[&str] = &[
        "index,utilization.gpu,memory.used,memory.total,power.draw,temperature.gpu,clocks.current.sm,clocks_event_reasons.active",
        "index,utilization.gpu,memory.used,memory.total,power.draw,temperature.gpu,clocks.current.sm,clocks_throttle_reasons.active",
        "index,utilization.gpu,memory.used,memory.total,power.draw,temperature.gpu,clocks.current.sm",
    ];

    enum SmiError {
        /// `nvidia-smi` is unavailable, timed out, or failed to spawn: do not retry other variants.
        Abort,
        /// `nvidia-smi` exited non-zero (e.g. unsupported query field on an older driver): try fallback.
        NonZeroExit,
    }

    fn run_nvidia_smi(fields: &str) -> std::result::Result<String, SmiError> {
        let mut child = Command::new("nvidia-smi")
            .args([format!("--query-gpu={fields}"), "--format=csv,noheader,nounits".to_owned()])
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .map_err(|_| SmiError::Abort)?;

        let Some(mut stdout) = child.stdout.take() else {
            let _ = child.kill();
            let _ = child.wait();
            return Err(SmiError::Abort);
        };
        let (tx, rx) = mpsc::sync_channel(1);
        let reader = std::thread::Builder::new().name("trk-smi-read".into()).spawn(move || {
            let mut buf = Vec::new();
            let mut limited = (&mut stdout).take((MAX_SMI_STDOUT_BYTES + 1) as u64);
            let _ = limited.read_to_end(&mut buf);
            let _ = tx.send(buf);
        });
        let Ok(reader) = reader else {
            let _ = child.kill();
            let _ = child.wait();
            return Err(SmiError::Abort);
        };

        let deadline = Instant::now() + SMI_TIMEOUT;
        let status = loop {
            match child.try_wait() {
                Ok(Some(st)) => break Some(st),
                Ok(None) if Instant::now() >= deadline => {
                    let _ = child.kill();
                    let _ = child.wait();
                    break None;
                }
                Ok(None) => std::thread::sleep(Duration::from_millis(10)),
                Err(_) => {
                    let _ = child.kill();
                    let _ = child.wait();
                    break None;
                }
            }
        };
        let Some(st) = status else {
            drop(reader);
            return Err(SmiError::Abort);
        };
        if !st.success() {
            drop(reader);
            return Err(SmiError::NonZeroExit);
        }
        let buf = rx.recv_timeout(Duration::from_millis(200)).map_err(|_| SmiError::Abort)?;
        let _ = reader.join();
        if buf.len() > MAX_SMI_STDOUT_BYTES {
            return Err(SmiError::Abort);
        }
        Ok(String::from_utf8_lossy(&buf).into_owned())
    }

    fn parse_f64_cell(cell: &str) -> Option<f64> {
        let t = cell.trim();
        if t.is_empty() || t.starts_with('[') {
            return None;
        }
        let v = t.parse::<f64>().ok()?;
        v.is_finite().then_some(v)
    }

    fn parse_u64_cell(cell: &str) -> Option<u64> {
        let t = cell.trim();
        if t.is_empty() || t.starts_with('[') {
            return None;
        }
        if let Some(hex) = t.strip_prefix("0x").or_else(|| t.strip_prefix("0X")) {
            u64::from_str_radix(hex, 16).ok()
        } else {
            t.parse::<u64>().ok()
        }
    }

    /// Parses `nvidia-smi --query-gpu=... --format=csv,noheader,nounits` output into `(metrics, thermals)`.
    pub fn parse_nvidia_smi_csv(csv: &str, local_gpu_idx: u32) -> (Vec<(String, f64)>, Option<DeviceThermals>) {
        let mut out = Vec::new();
        let mut latest_thermals = None;
        for line in csv.lines() {
            let line = line.trim();
            if line.is_empty() {
                continue;
            }
            let cols: Vec<&str> = line.split(',').collect();
            if cols.len() < 7 {
                continue;
            }
            let Ok(idx) = cols[0].trim().parse::<u32>() else {
                continue;
            };
            let prefix = format!("sys/gpu.{idx}");
            if let Some(util) = parse_f64_cell(cols[1]) {
                out.push((format!("{prefix}.util_pct"), util));
            }
            let mem_used = parse_f64_cell(cols[2]);
            let mem_total = parse_f64_cell(cols[3]);
            if let Some(used_mib) = mem_used {
                out.push((format!("{prefix}.mem_used_gib"), used_mib / 1024.0));
                if let Some(total_mib) = mem_total
                    && total_mib > 0.0
                {
                    out.push((format!("{prefix}.mem_util_pct"), (used_mib / total_mib) * 100.0));
                }
            }
            if let Some(power_w) = parse_f64_cell(cols[4]) {
                out.push((format!("{prefix}.power_w"), power_w));
            }
            let temp_c = parse_f64_cell(cols[5]).map(|v| {
                out.push((format!("{prefix}.temp_c"), v));
                v as f32
            });
            let clock_mhz = parse_f64_cell(cols[6]).map(|v| {
                out.push((format!("{prefix}.sm_clock_mhz"), v));
                v as f32
            });
            let mut throttled = false;
            if let Some(cell) = cols.get(7)
                && let Some(reasons) = parse_u64_cell(cell)
            {
                throttled = is_nvml_throttled(reasons);
                out.push((format!("{prefix}.throttled"), if throttled { 1.0 } else { 0.0 }));
            }
            if idx == local_gpu_idx || (idx == 0 && latest_thermals.is_none()) {
                latest_thermals = Some(DeviceThermals { temp_c, clock_mhz, throttled });
            }
        }
        (out, latest_thermals)
    }

    /// Safe, zero-`unsafe` NVIDIA GPU probe backed by bounded `nvidia-smi` CSV queries.
    pub struct NvidiaSmiProbe {
        query_fields: &'static str,
        local_gpu_idx: u32,
        latest_thermals: Option<DeviceThermals>,
    }

    impl NvidiaSmiProbe {
        /// Probes whether `nvidia-smi` is available and reports at least one GPU.
        pub fn try_open(local_gpu_idx: u32) -> Option<Self> {
            for &fields in QUERY_VARIANTS {
                match run_nvidia_smi(fields) {
                    Ok(csv) => {
                        let (metrics, thermals) = parse_nvidia_smi_csv(&csv, local_gpu_idx);
                        if !metrics.is_empty() {
                            return Some(Self { query_fields: fields, local_gpu_idx, latest_thermals: thermals });
                        }
                    }
                    Err(SmiError::NonZeroExit) => continue,
                    Err(SmiError::Abort) => return None,
                }
            }
            None
        }
    }

    impl HardwareProbe for NvidiaSmiProbe {
        fn name(&self) -> &'static str {
            "nvidia_smi"
        }

        fn sample(&mut self) -> Vec<(String, f64)> {
            let Ok(csv) = run_nvidia_smi(self.query_fields) else {
                return Vec::new();
            };
            let (metrics, thermals) = parse_nvidia_smi_csv(&csv, self.local_gpu_idx);
            if thermals.is_some() {
                self.latest_thermals = thermals;
            }
            metrics
        }

        fn device_thermals(&self) -> Option<DeviceThermals> {
            self.latest_thermals
        }
    }
}

pub use nvidia_smi::{NvidiaSmiProbe, parse_nvidia_smi_csv};
/// Backwards-compatible alias for [`NvidiaSmiProbe`].
pub type NvmlProbe = NvidiaSmiProbe;

/// Builds the default platform probes: container-aware `HostProbe` + safe `NvidiaSmiProbe` (when available).
pub fn default_probes(local_gpu_idx: u32) -> Vec<Box<dyn HardwareProbe>> {
    let mut probes: Vec<Box<dyn HardwareProbe>> = vec![Box::new(HostProbe::default())];
    if let Some(gpu) = NvidiaSmiProbe::try_open(local_gpu_idx) {
        probes.push(Box::new(gpu));
    }
    probes
}

// ------------------------------------------------------------------------------- Dedicated off-GIL sampler

pub(crate) struct HardwareSampler {
    stop: Arc<(Mutex<bool>, Condvar)>,
    running: Arc<AtomicBool>,
    join: Option<JoinHandle<()>>,
    thermals: Arc<Mutex<Option<DeviceThermals>>>,
}

pub(crate) type HardwareSampleEmitter = Box<dyn Fn(i64, Vec<(String, f64)>) + Send + 'static>;

impl HardwareSampler {
    pub(crate) fn spawn(
        interval: Duration,
        local_gpu_idx: u32,
        custom: Vec<Arc<Mutex<dyn HardwareProbe>>>,
        emit: HardwareSampleEmitter,
    ) -> std::io::Result<Self> {
        let stop = Arc::new((Mutex::new(false), Condvar::new()));
        let running = Arc::new(AtomicBool::new(true));
        let thermals = Arc::new(Mutex::new(None));

        let stop_c = Arc::clone(&stop);
        let running_c = Arc::clone(&running);
        let thermals_c = Arc::clone(&thermals);

        let join = std::thread::Builder::new().name("trk-hw-sampler".into()).spawn(move || {
            let mut probes = default_probes(local_gpu_idx);
            let interval = interval.max(Duration::from_millis(50));
            loop {
                let mut points = Vec::new();
                let mut latest_therm = None;
                for probe in &mut probes {
                    points.extend(probe.sample());
                    if let Some(t) = probe.device_thermals() {
                        latest_therm = Some(t);
                    }
                }
                for probe in &custom {
                    let mut guard = probe.lock().unwrap_or_else(|e| e.into_inner());
                    points.extend(guard.sample());
                    if let Some(t) = guard.device_thermals() {
                        latest_therm = Some(t);
                    }
                }
                if let Some(t) = latest_therm {
                    *thermals_c.lock().unwrap_or_else(|e| e.into_inner()) = Some(t);
                }
                if !points.is_empty() {
                    let ts = SystemTime::now()
                        .duration_since(UNIX_EPOCH)
                        .map_or(0, |d| d.as_millis().min(i64::MAX as u128) as i64);
                    emit(ts, points);
                }

                let (lock, cvar) = &*stop_c;
                let mut stopped = lock.lock().unwrap_or_else(|e| e.into_inner());
                if *stopped {
                    break;
                }
                let (guard, _) = cvar.wait_timeout(stopped, interval).unwrap_or_else(|e| e.into_inner());
                stopped = guard;
                if *stopped {
                    break;
                }
            }
            running_c.store(false, Ordering::Release);
        })?;

        Ok(Self { stop, running, join: Some(join), thermals })
    }

    pub(crate) fn latest_thermals(&self) -> Option<DeviceThermals> {
        *self.thermals.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub(crate) fn stop(&mut self) {
        {
            let (lock, cvar) = &*self.stop;
            let mut stopped = lock.lock().unwrap_or_else(|e| e.into_inner());
            *stopped = true;
            cvar.notify_all();
        }
        if let Some(join) = self.join.take() {
            let _ = join.join();
        }
        self.running.store(false, Ordering::Release);
    }
}

impl Drop for HardwareSampler {
    fn drop(&mut self) {
        self.stop();
    }
}

/// Checks whether a cgroup v2 mount exists at `root`.
pub fn has_cgroup_v2(root: &Path) -> bool {
    root.join("cpu.stat").is_file() || root.join("memory.current").is_file()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_cgroup_v2_and_proc_fixtures_deterministically() {
        let dir = tempfile::tempdir().unwrap();
        let cg = dir.path().join("cgroup");
        let proc = dir.path().join("proc");
        std::fs::create_dir_all(proc.join("net")).unwrap();
        std::fs::create_dir_all(&cg).unwrap();

        // cgroup v2: 2.0 core quota, 1 GiB / 4 GiB memory.
        std::fs::write(cg.join("cpu.max"), "200000 100000\n").unwrap();
        std::fs::write(cg.join("cpu.stat"), "usage_usec 1000000\nuser_usec 800000\n").unwrap();
        std::fs::write(cg.join("memory.current"), format!("{}\n", 1u64 << 30)).unwrap();
        std::fs::write(cg.join("memory.max"), format!("{}\n", 4u64 << 30)).unwrap();
        std::fs::write(
            proc.join("diskstats"),
            "   8       0 sda 10 0 2048 0 20 0 4096 0 0 0 0 0 0 0\n\
             8       1 sda1 10 0 2048 0 20 0 4096 0 0 0 0 0 0 0\n",
        )
        .unwrap();
        std::fs::write(
            proc.join("net/dev"),
            "Inter-|   Receive                                                |  Transmit\n\
              face |bytes    packets errs drop fifo frame compressed multicast|bytes    packets\n\
                lo: 9999999 0 0 0 0 0 0 0 9999999 0\n\
              eth0: 1048576 10 0 0 0 0 0 0 2097152 20\n",
        )
        .unwrap();

        let mut probe = HostProbe::new(&cg, &proc);
        let first = probe.sample_with_elapsed(None);
        assert!(first.iter().any(|(k, v)| k == "sys/ram_used_gib" && (*v - 1.0).abs() < 1e-6));
        assert!(first.iter().any(|(k, v)| k == "sys/ram_util_pct" && (*v - 25.0).abs() < 1e-6));

        // Advance 1.0s: 1.0s of CPU across 2.0 cores => 50% util; +2048 read sectors (+1 MiB); +2 MiB net rx.
        std::fs::write(cg.join("cpu.stat"), "usage_usec 2000000\n").unwrap();
        std::fs::write(proc.join("diskstats"), "   8       0 sda 10 0 4096 0 20 0 8192 0 0 0 0 0 0 0\n").unwrap();
        std::fs::write(
            proc.join("net/dev"),
            "Inter-|   Receive                                                |  Transmit\n\
              face |bytes    packets errs drop fifo frame compressed multicast|bytes    packets\n\
              eth0: 3145728 10 0 0 0 0 0 0 6291456 20\n",
        )
        .unwrap();

        let second = probe.sample_with_elapsed(Some(1.0));
        let find = |k: &str| second.iter().find(|(n, _)| n == k).map(|(_, v)| *v).unwrap();
        assert!((find("sys/cpu_util_pct") - 50.0).abs() < 1e-6);
        assert!((find("sys/disk_read_mb_s") - 1.0).abs() < 1e-6);
        assert!((find("sys/disk_write_mb_s") - 2.0).abs() < 1e-6);
        assert!((find("sys/net_rx_mb_s") - 2.0).abs() < 1e-6);
        assert!((find("sys/net_tx_mb_s") - 4.0).abs() < 1e-6);

        // Fallback to `/proc/stat` and `/proc/meminfo` when cgroup v2 is absent.
        let empty_cg = dir.path().join("no_cgroup");
        std::fs::write(proc.join("stat"), "cpu  100 0 50 850 0 0 0 0 0 0\n").unwrap();
        std::fs::write(proc.join("meminfo"), "MemTotal:       8388608 kB\nMemAvailable:   6291456 kB\n").unwrap();
        let mut fallback = HostProbe::new(&empty_cg, &proc);
        let f1 = fallback.sample_with_elapsed(None);
        assert!(f1.iter().any(|(k, v)| k == "sys/ram_used_gib" && (*v - 2.0).abs() < 1e-6));
        assert!(f1.iter().any(|(k, v)| k == "sys/ram_util_pct" && (*v - 25.0).abs() < 1e-6));
        std::fs::write(proc.join("stat"), "cpu  175 0 75 950 0 0 0 0 0 0\n").unwrap();
        let f2 = fallback.sample_with_elapsed(Some(1.0));
        let cpu = f2.iter().find(|(k, _)| k == "sys/cpu_util_pct").unwrap().1;
        // +100 busy / +200 total = 50%
        assert!((cpu - 50.0).abs() < 1e-6, "got {cpu}");
    }

    #[test]
    fn decodes_nvml_throttle_bitmask() {
        assert!(!is_nvml_throttled(0));
        assert!(!is_nvml_throttled(0x01)); // GpuIdle is NOT thermal slowdown
        assert!(is_nvml_throttled(NVML_THROTTLE_HW_THERMAL_SLOWDOWN));
        assert!(is_nvml_throttled(NVML_THROTTLE_SW_THERMAL_SLOWDOWN));
        assert!(is_nvml_throttled(NVML_THROTTLE_HW_POWER_BRAKE_SLOWDOWN));
    }

    #[test]
    fn parses_nvidia_smi_csv_deterministically() {
        let csv = "\
0, 88, 20480, 81920, 350.5, 67, 1980, 0x0000000000000001
1, 95, 40960, 81920, [N/A], 84, 1650, 0x0000000000000040
";
        let (metrics, thermals) = parse_nvidia_smi_csv(csv, 1);
        let find = |k: &str| metrics.iter().find(|(n, _)| n == k).map(|(_, v)| *v).unwrap();
        assert!((find("sys/gpu.0.util_pct") - 88.0).abs() < 1e-6);
        assert!((find("sys/gpu.0.mem_used_gib") - 20.0).abs() < 1e-6);
        assert!((find("sys/gpu.0.mem_util_pct") - 25.0).abs() < 1e-6);
        assert!((find("sys/gpu.0.power_w") - 350.5).abs() < 1e-6);
        assert!((find("sys/gpu.0.throttled") - 0.0).abs() < 1e-6);

        assert!((find("sys/gpu.1.util_pct") - 95.0).abs() < 1e-6);
        assert!((find("sys/gpu.1.mem_used_gib") - 40.0).abs() < 1e-6);
        assert!((find("sys/gpu.1.mem_util_pct") - 50.0).abs() < 1e-6);
        assert!(!metrics.iter().any(|(n, _)| n == "sys/gpu.1.power_w"));
        assert!((find("sys/gpu.1.throttled") - 1.0).abs() < 1e-6);

        let t = thermals.expect("local_gpu_idx=1 thermals");
        assert_eq!(t.temp_c, Some(84.0));
        assert_eq!(t.clock_mhz, Some(1650.0));
        assert!(t.throttled);
    }

    #[test]
    fn cgroup_walk_finds_parent_cpu_quota_when_leaf_lacks_cpu_max() {
        let dir = tempfile::tempdir().unwrap();
        let parent = dir.path().join("user.slice");
        let leaf = parent.join("session-1.scope");
        let proc = dir.path().join("proc");
        std::fs::create_dir_all(&leaf).unwrap();
        std::fs::create_dir_all(&proc).unwrap();
        // Parent sets a 4-core CPU quota; leaf only has cpu.stat (no cpu.max).
        std::fs::write(parent.join("cpu.max"), "400000 100000\n").unwrap();
        std::fs::write(leaf.join("cpu.stat"), "usage_usec 1000000\n").unwrap();
        let mut probe = HostProbe::new(&leaf, &proc);
        let _ = probe.sample_with_elapsed(None);
        // 2.0 CPU-seconds over 1.0s on a 4-core parent quota => 50% util.
        std::fs::write(leaf.join("cpu.stat"), "usage_usec 3000000\n").unwrap();
        let s = probe.sample_with_elapsed(Some(1.0));
        let cpu = s.iter().find(|(k, _)| k == "sys/cpu_util_pct").unwrap().1;
        assert!((cpu - 50.0).abs() < 1e-6, "got {cpu}");
    }
}

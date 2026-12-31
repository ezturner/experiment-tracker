//! The desktop's side of downloads and links.

use std::{
    fs::File as Disk,
    io::{ErrorKind, Write as _},
    path::{Path, PathBuf},
    process::{Command, Stdio},
};
use trk_viz_data::File;

/// Where the desktop keeps downloads; the current directory where it has no such place.
fn downloads() -> PathBuf {
    if let Some(d) = std::env::var_os("XDG_DOWNLOAD_DIR").map(PathBuf::from).filter(|d| d.is_dir()) {
        return d;
    }
    let home = std::env::var_os(if cfg!(windows) { "USERPROFILE" } else { "HOME" }).map(PathBuf::from);
    home.map(|h| h.join("Downloads")).filter(|d| d.is_dir()).unwrap_or_else(|| ".".into())
}

/// Writes the file under a name that is still free: `a.json`, `a (1).json`, …
fn save_in(dir: &Path, f: &File) -> std::io::Result<PathBuf> {
    let (stem, end) = f.name.split_once('.').map_or((f.name.as_str(), String::new()), |(a, b)| (a, format!(".{b}")));
    for n in 0..1000 {
        let path = dir.join(if n == 0 { f.name.clone() } else { format!("{stem} ({n}){end}") });
        match Disk::create_new(&path) {
            Ok(mut file) => return file.write_all(&f.bytes).map(|()| path),
            Err(e) if e.kind() == ErrorKind::AlreadyExists => {}
            Err(e) => return Err(e),
        }
    }
    Err(ErrorKind::AlreadyExists.into())
}

pub fn save(f: &File) -> Result<String, String> {
    let dir = downloads();
    let path = save_in(&dir, f).map_err(|e| format!("{}: {e}", dir.display()))?;
    Ok(format!("saved {}", path.display()))
}

/// Opens a link in the default browser.
pub fn browse(url: &str) -> bool {
    let mut command = if cfg!(target_os = "macos") {
        Command::new("open")
    } else if cfg!(windows) {
        // Not through `cmd`, which would take the `&` of the link for its own.
        let mut c = Command::new("rundll32");
        c.arg("url.dll,FileProtocolHandler");
        c
    } else {
        Command::new("xdg-open")
    };
    let child = command.arg(url).stdin(Stdio::null()).stdout(Stdio::null()).stderr(Stdio::null()).spawn();
    child.is_ok_and(|mut c| std::thread::Builder::new().spawn(move || c.wait()).is_ok())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn saving_never_replaces_a_file() {
        let dir = std::env::temp_dir().join(format!("trk-ui-save-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let file = |text: &str| File {
            name: "gpu_07.trace.json".into(),
            mime: "application/json",
            bytes: text.as_bytes().to_vec(),
        };
        let paths = ["a", "b", "c"].map(|t| save_in(&dir, &file(t)).unwrap());
        let names = paths.each_ref().map(|p| p.file_name().unwrap().to_str().unwrap());
        assert_eq!(names, ["gpu_07.trace.json", "gpu_07 (1).trace.json", "gpu_07 (2).trace.json"]);
        assert_eq!(paths.each_ref().map(|p| std::fs::read_to_string(p).unwrap()), ["a", "b", "c"]);
        assert!(save_in(&dir.join("none"), &file("d")).is_err());
        std::fs::remove_dir_all(&dir).unwrap();
    }
}

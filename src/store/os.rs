//! Minimal POSIX process-signaling and kernel-backed directory event watcher (`inotify` / `kqueue`).
//!
//! Keeps all `unsafe` OS calls encapsulated in one audited module so the rest of the crate
//! remains 100% safe Rust with zero external runtime dependencies.

use std::os::unix::ffi::OsStrExt;
use std::path::Path;
use std::time::Duration;

/// Check whether `pid` currently refers to a live process (`kill(pid, 0)`).
#[must_use]
pub fn is_pid_alive(pid: u32) -> bool {
    let Ok(raw) = i32::try_from(pid) else {
        return false;
    };
    if raw <= 0 {
        return false;
    }
    // SAFETY: `kill(pid, 0)` sends no signal; it only checks process existence and permissions.
    let rc = unsafe { libc::kill(raw, 0) };
    if rc == 0 {
        return true;
    }
    std::io::Error::last_os_error().raw_os_error() == Some(libc::EPERM)
}

/// Send POSIX signal `sig` directly to process `pid`. Returns `true` if delivered.
pub fn signal_pid(pid: u32, sig: i32) -> bool {
    let Ok(raw) = i32::try_from(pid) else {
        return false;
    };
    if raw <= 0 {
        return false;
    }
    // SAFETY: `raw > 0` targets a single process with a standard POSIX signal number.
    unsafe { libc::kill(raw, sig) == 0 }
}

/// Send POSIX signal `sig` directly to process group `-pgid`. Returns `true` if delivered.
pub fn signal_pgid(pgid: u32, sig: i32) -> bool {
    let Ok(raw) = i32::try_from(pgid) else {
        return false;
    };
    if raw <= 0 {
        return false;
    }
    // SAFETY: `-raw < 0` targets the specific process group `pgid` (never `-1` broadcast).
    unsafe { libc::kill(-raw, sig) == 0 }
}

/// Return the machine's current hostname via POSIX `gethostname` (never spawns a subprocess).
#[must_use]
pub fn host_name() -> String {
    let mut buf = [0u8; 256];
    // SAFETY: `buf` is valid writable storage of length `buf.len()`; we force NUL termination below.
    let rc = unsafe { libc::gethostname(buf.as_mut_ptr().cast::<libc::c_char>(), buf.len()) };
    if rc != 0 {
        return "unknown".to_string();
    }
    let len = buf.iter().position(|&b| b == 0).unwrap_or(buf.len());
    let name = String::from_utf8_lossy(&buf[..len]).trim().to_string();
    if name.is_empty() {
        "unknown".to_string()
    } else {
        name
    }
}

/// Kernel-backed directory watcher (`inotify` on Linux, `kqueue` on macOS/BSD, polling fallback elsewhere).
///
/// Allows `run_kernel` to sleep with 0.00% idle CPU while waking in <1 ms on new inbox/reload files.
#[derive(Debug)]
pub struct DirWatcher {
    #[cfg(target_os = "linux")]
    fd: i32,
    #[cfg(any(
        target_os = "macos",
        target_os = "freebsd",
        target_os = "openbsd",
        target_os = "netbsd"
    ))]
    kq: i32,
    #[cfg(any(
        target_os = "macos",
        target_os = "freebsd",
        target_os = "openbsd",
        target_os = "netbsd"
    ))]
    dir_fds: Vec<i32>,
    active: bool,
}

impl DirWatcher {
    /// Open a new directory watcher. Falls back gracefully to polling if OS watch setup fails.
    #[must_use]
    pub fn new() -> Self {
        #[cfg(target_os = "linux")]
        {
            // SAFETY: `inotify_init1` with `IN_NONBLOCK | IN_CLOEXEC` creates a private fd or returns -1.
            let fd = unsafe { libc::inotify_init1(libc::IN_NONBLOCK | libc::IN_CLOEXEC) };
            Self {
                fd,
                active: fd >= 0,
            }
        }
        #[cfg(any(
            target_os = "macos",
            target_os = "freebsd",
            target_os = "openbsd",
            target_os = "netbsd"
        ))]
        {
            // SAFETY: `kqueue()` allocates a new kernel event queue fd or returns -1.
            let kq = unsafe { libc::kqueue() };
            if kq >= 0 {
                // SAFETY: Set FD_CLOEXEC on our newly allocated kqueue descriptor.
                unsafe {
                    let _ = libc::fcntl(kq, libc::F_SETFD, libc::FD_CLOEXEC);
                }
            }
            Self {
                kq,
                dir_fds: Vec::new(),
                active: kq >= 0,
            }
        }
        #[cfg(not(any(
            target_os = "linux",
            target_os = "macos",
            target_os = "freebsd",
            target_os = "openbsd",
            target_os = "netbsd"
        )))]
        {
            Self { active: false }
        }
    }

    /// Whether OS-backed directory notifications are active.
    #[must_use]
    pub const fn is_active(&self) -> bool {
        self.active
    }

    /// Register a directory path for create/move/write notifications.
    pub fn watch(&mut self, dir: &Path) -> bool {
        if !self.active {
            return false;
        }
        let Ok(cpath) = std::ffi::CString::new(dir.as_os_str().as_bytes()) else {
            return false;
        };
        #[cfg(target_os = "linux")]
        {
            let mask = libc::IN_MOVED_TO
                | libc::IN_CREATE
                | libc::IN_CLOSE_WRITE
                | libc::IN_DELETE
                | libc::IN_MODIFY;
            // SAFETY: `self.fd` is a valid inotify fd and `cpath` is a NUL-terminated path string.
            let wd = unsafe { libc::inotify_add_watch(self.fd, cpath.as_ptr(), mask) };
            wd >= 0
        }
        #[cfg(any(
            target_os = "macos",
            target_os = "freebsd",
            target_os = "openbsd",
            target_os = "netbsd"
        ))]
        {
            #[cfg(target_os = "macos")]
            let flags = libc::O_EVTONLY | libc::O_CLOEXEC;
            #[cfg(not(target_os = "macos"))]
            let flags = libc::O_RDONLY | libc::O_CLOEXEC;
            // SAFETY: `cpath` is a NUL-terminated path string; returned fd is owned by `self.dir_fds`.
            let dfd = unsafe { libc::open(cpath.as_ptr(), flags) };
            if dfd < 0 {
                return false;
            }
            let kev = libc::kevent {
                ident: dfd as usize,
                filter: libc::EVFILT_VNODE,
                flags: libc::EV_ADD | libc::EV_CLEAR,
                fflags: libc::NOTE_WRITE | libc::NOTE_EXTEND | libc::NOTE_RENAME | libc::NOTE_LINK,
                data: 0,
                udata: std::ptr::null_mut(),
            };
            // SAFETY: `self.kq` is a valid kqueue fd and `kev` points to 1 initialized kevent struct.
            let rc = unsafe {
                libc::kevent(self.kq, &kev, 1, std::ptr::null_mut(), 0, std::ptr::null())
            };
            if rc < 0 {
                // SAFETY: Closing freshly opened `dfd` on registration failure.
                unsafe {
                    libc::close(dfd);
                }
                return false;
            }
            self.dir_fds.push(dfd);
            true
        }
        #[cfg(not(any(
            target_os = "linux",
            target_os = "macos",
            target_os = "freebsd",
            target_os = "openbsd",
            target_os = "netbsd"
        )))]
        {
            let _ = cpath;
            false
        }
    }

    /// Block until any watched directory changes, a signal interrupts (`EINTR`), or `timeout` elapses.
    /// Returns `true` if a filesystem event arrived.
    pub fn wait(&self, timeout: Duration) -> bool {
        if !self.active {
            std::thread::sleep(timeout);
            return false;
        }
        #[cfg(target_os = "linux")]
        {
            let ms = i32::try_from(timeout.as_millis()).unwrap_or(i32::MAX);
            let mut pfd = libc::pollfd {
                fd: self.fd,
                events: libc::POLLIN,
                revents: 0,
            };
            // SAFETY: `pfd` is a valid 1-element `pollfd` slice for our owned `self.fd`.
            let rc = unsafe { libc::poll(&mut pfd, 1, ms) };
            if rc > 0 && (pfd.revents & libc::POLLIN) != 0 {
                let mut drain = [0u8; 4_096];
                loop {
                    // SAFETY: `self.fd` is non-blocking; drain all queued inotify structs.
                    let n = unsafe {
                        libc::read(
                            self.fd,
                            drain.as_mut_ptr().cast::<libc::c_void>(),
                            drain.len(),
                        )
                    };
                    if n <= 0 {
                        break;
                    }
                }
                return true;
            }
            false
        }
        #[cfg(any(
            target_os = "macos",
            target_os = "freebsd",
            target_os = "openbsd",
            target_os = "netbsd"
        ))]
        {
            let ts = libc::timespec {
                tv_sec: timeout.as_secs() as libc::time_t,
                tv_nsec: i64::from(timeout.subsec_nanos()) as libc::c_long,
            };
            let mut out = [libc::kevent {
                ident: 0,
                filter: 0,
                flags: 0,
                fflags: 0,
                data: 0,
                udata: std::ptr::null_mut(),
            }; 8];
            // SAFETY: `self.kq` is a valid kqueue fd, `out` is a writable 8-element buffer, `ts` is initialized.
            let n = unsafe {
                libc::kevent(
                    self.kq,
                    std::ptr::null(),
                    0,
                    out.as_mut_ptr(),
                    out.len() as i32,
                    &ts,
                )
            };
            n > 0
        }
        #[cfg(not(any(
            target_os = "linux",
            target_os = "macos",
            target_os = "freebsd",
            target_os = "openbsd",
            target_os = "netbsd"
        )))]
        {
            std::thread::sleep(timeout);
            false
        }
    }
}

impl Default for DirWatcher {
    fn default() -> Self {
        Self::new()
    }
}

impl Drop for DirWatcher {
    fn drop(&mut self) {
        #[cfg(target_os = "linux")]
        if self.fd >= 0 {
            // SAFETY: `self.fd` is uniquely owned by `self`.
            unsafe {
                libc::close(self.fd);
            }
            self.fd = -1;
        }
        #[cfg(any(
            target_os = "macos",
            target_os = "freebsd",
            target_os = "openbsd",
            target_os = "netbsd"
        ))]
        {
            for dfd in self.dir_fds.drain(..) {
                // SAFETY: Each `dfd` in `self.dir_fds` is uniquely owned by `self`.
                unsafe {
                    libc::close(dfd);
                }
            }
            if self.kq >= 0 {
                // SAFETY: `self.kq` is uniquely owned by `self`.
                unsafe {
                    libc::close(self.kq);
                }
                self.kq = -1;
            }
        }
    }
}

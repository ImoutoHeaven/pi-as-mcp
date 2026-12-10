//! `pi-mcp` binary entry point.

fn main() {
    #[cfg(unix)]
    // Keep child exit statuses waitable before spawning any tokio threads.
    unsafe {
        let mut action: libc::sigaction = std::mem::zeroed();
        action.sa_sigaction = libc::SIG_DFL;
        libc::sigemptyset(&mut action.sa_mask);
        if libc::sigaction(libc::SIGCHLD, &action, std::ptr::null_mut()) == -1 {
            eprintln!(
                "pi-mcp: failed to reset SIGCHLD handler: {}",
                std::io::Error::last_os_error()
            );
            std::process::exit(1);
        }
    }

    if let Err(err) = pi_mcp::mcp::run_cli() {
        eprintln!("pi-mcp: {err}");
        std::process::exit(1);
    }
}

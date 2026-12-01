//! `muse-acp`: Muse Code as an Agent Client Protocol agent.
//!
//! An ACP client (Zed, Hotline, anything that speaks ACP) starts this binary
//! and talks to it on stdin and stdout. It starts `muse serve` behind itself
//! and translates between the two protocols, so the person's own Muse login,
//! settings, sandbox and session history are the ones in use.

use std::process::ExitCode;

fn main() -> ExitCode {
    match muse_acp::parse(std::env::args_os().skip(1)) {
        Ok(command) => muse_acp::run(command),
        Err(message) => {
            eprintln!("muse-acp: {message}\n\n{}", muse_acp::USAGE);
            ExitCode::from(2)
        }
    }
}

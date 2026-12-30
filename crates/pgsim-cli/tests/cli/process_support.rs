//! Shared subprocess guards, bounded waits, and stdout/stderr collectors for CLI integration
//! tests.

use std::{
    io::{BufRead, BufReader},
    net::SocketAddr,
    path::PathBuf,
    process::{Child, ChildStderr, ChildStdout, Command, ExitStatus, Stdio},
    sync::mpsc,
    thread,
    time::{Duration, Instant},
};

/// Maximum time allowed for `pgsim` server subcommands to bind and announce addresses.
pub(crate) const STARTUP_TIMEOUT: Duration = Duration::from_secs(15);

/// Maximum time allowed for a `pgsim` child process to exit during shutdown or one-shot runs.
pub(crate) const COMMAND_TIMEOUT: Duration = Duration::from_secs(60);

/// Polling interval while waiting for a spawned child process to exit.
pub(crate) const WAIT_POLL_INTERVAL: Duration = Duration::from_millis(10);

/// Collected result from a completed CLI subprocess.
pub(crate) struct CliOutput {
    pub(crate) status: ExitStatus,
    pub(crate) stdout: String,
    pub(crate) stderr: String,
}

/// RAII guard killing and reaping a spawned child process if dropped before exit.
pub(crate) struct ChildGuard(Option<Child>);

impl ChildGuard {
    pub(crate) fn new(child: Child) -> Self {
        Self(Some(child))
    }

    pub(crate) fn id(&self) -> u32 {
        self.0.as_ref().expect("child already taken").id()
    }

    pub(crate) fn take_stdout(&mut self) -> Option<ChildStdout> {
        self.0.as_mut().and_then(|child| child.stdout.take())
    }

    pub(crate) fn take_stderr(&mut self) -> Option<ChildStderr> {
        self.0.as_mut().and_then(|child| child.stderr.take())
    }

    pub(crate) fn try_wait(&mut self) -> std::io::Result<Option<ExitStatus>> {
        self.0.as_mut().expect("child already taken").try_wait()
    }

    pub(crate) fn wait_with_output(mut self) -> std::io::Result<std::process::Output> {
        self.0
            .take()
            .expect("child already taken")
            .wait_with_output()
    }

    pub(crate) fn mark_exited(&mut self) {
        self.0 = None;
    }

    pub(crate) fn kill_and_wait(&mut self) {
        if let Some(mut child) = self.0.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

impl Drop for ChildGuard {
    fn drop(&mut self) {
        self.kill_and_wait();
    }
}

/// Running `pgsim proxy` or `pgsim replay` child with joined stdout/stderr reader threads.
pub(crate) struct SpawnedServer {
    guard: ChildGuard,
    pub(crate) proxy_addr: SocketAddr,
    pub(crate) rpc_addr: SocketAddr,
    stdout_task: Option<thread::JoinHandle<String>>,
    stderr_task: Option<thread::JoinHandle<String>>,
}

impl SpawnedServer {
    #[cfg(unix)]
    pub(crate) fn pid(&self) -> u32 {
        self.guard.id()
    }

    pub(crate) async fn wait_and_collect(mut self) -> (ExitStatus, String, String) {
        let deadline = Instant::now() + COMMAND_TIMEOUT;
        let status = loop {
            match self.guard.try_wait().unwrap() {
                Some(status) => {
                    self.guard.mark_exited();
                    break status;
                }
                None if Instant::now() >= deadline => {
                    self.guard.kill_and_wait();
                    let stdout = self
                        .stdout_task
                        .take()
                        .and_then(|task| task.join().ok())
                        .unwrap_or_default();
                    let stderr = self
                        .stderr_task
                        .take()
                        .and_then(|task| task.join().ok())
                        .unwrap_or_default();
                    panic!(
                        "timed out waiting for pgsim server exit\nstdout:\n{stdout}\nstderr:\n{stderr}"
                    );
                }
                None => tokio::time::sleep(WAIT_POLL_INTERVAL).await,
            }
        };

        let stdout = self.stdout_task.take().unwrap().join().unwrap();
        let stderr = self.stderr_task.take().unwrap().join().unwrap();

        (status, stdout, stderr)
    }
}

impl Drop for SpawnedServer {
    fn drop(&mut self) {
        self.guard.kill_and_wait();
        if let Some(task) = self.stdout_task.take() {
            let _ = task.join();
        }
        if let Some(task) = self.stderr_task.take() {
            let _ = task.join();
        }
    }
}

fn spawn_pipe_readers(
    stdout: ChildStdout,
    stderr: ChildStderr,
) -> (
    mpsc::Receiver<String>,
    thread::JoinHandle<String>,
    thread::JoinHandle<String>,
) {
    let stderr_task = thread::spawn(move || {
        let reader = BufReader::new(stderr);
        let mut captured = String::new();
        for line in reader.lines().map_while(Result::ok) {
            captured.push_str(&line);
            captured.push('\n');
        }

        captured
    });

    let (line_tx, line_rx) = mpsc::channel::<String>();
    let stdout_task = thread::spawn(move || {
        let reader = BufReader::new(stdout);
        let mut captured = String::new();
        let mut send_open = true;

        for line in reader.lines().map_while(Result::ok) {
            captured.push_str(&line);
            captured.push('\n');
            if send_open && line_tx.send(line).is_err() {
                send_open = false;
            }
        }

        captured
    });

    (line_rx, stdout_task, stderr_task)
}

fn abort_and_collect(
    guard: ChildGuard,
    line_rx: mpsc::Receiver<String>,
    stdout_task: thread::JoinHandle<String>,
    stderr_task: thread::JoinHandle<String>,
) -> String {
    drop(guard);
    drop(line_rx);
    let _ = stdout_task.join();
    stderr_task.join().unwrap_or_default()
}

use crate::output;

/// Spawns a `pgsim proxy` or `pgsim replay` server and waits for its NDJSON `ready` event within
/// [`STARTUP_TIMEOUT`].
pub(crate) fn spawn_and_read_addrs(cmd: Command) -> SpawnedServer {
    let (server, _ready) = spawn_json_and_read_ready(cmd);

    server
}

/// Spawns a `pgsim proxy` or `pgsim replay` server and parses its NDJSON `ready` event envelope
/// within [`STARTUP_TIMEOUT`].
pub(crate) fn spawn_json_and_read_ready(
    mut cmd: Command,
) -> (SpawnedServer, output::ServerEventEnvelopeJson) {
    let mut guard = ChildGuard::new(
        cmd.stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap(),
    );
    let stdout = guard.take_stdout().expect("stdout must be piped");
    let stderr = guard.take_stderr().expect("stderr must be piped");
    let (line_rx, stdout_task, stderr_task) = spawn_pipe_readers(stdout, stderr);

    let ready_line = match line_rx.recv_timeout(STARTUP_TIMEOUT) {
        Ok(line) => line,
        Err(err) => {
            let stderr_out = abort_and_collect(guard, line_rx, stdout_task, stderr_task);
            panic!("failed waiting for ready NDJSON event ({err})\nstderr:\n{stderr_out}");
        }
    };
    let ready: output::ServerEventEnvelopeJson = serde_json::from_str(&ready_line).unwrap();
    let (proxy_addr, rpc_addr) = match &ready.body {
        output::ServerEventJson::Ready {
            proxy_listen,
            rpc_listen,
            ..
        } => (*proxy_listen, *rpc_listen),
        other => panic!("expected ready NDJSON event, got {other:?}"),
    };

    let server = SpawnedServer {
        guard,
        proxy_addr,
        rpc_addr,
        stdout_task: Some(stdout_task),
        stderr_task: Some(stderr_task),
    };

    (server, ready)
}

/// Runs a one-shot CLI subprocess with a [`ChildGuard`] and bounded timeout so deadlocks fail
/// fast and never orphan child processes.
pub(crate) async fn run_cli_with_timeout(mut cmd: Command, timeout: Duration) -> CliOutput {
    let mut guard = ChildGuard::new(
        cmd.stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap(),
    );
    let stdout = guard.take_stdout().expect("stdout must be piped");
    let stderr = guard.take_stderr().expect("stderr must be piped");
    let (_line_rx, stdout_task, stderr_task) = spawn_pipe_readers(stdout, stderr);

    let deadline = Instant::now() + timeout;
    let status = loop {
        match guard.try_wait().unwrap() {
            Some(status) => {
                guard.mark_exited();
                break status;
            }
            None if Instant::now() >= deadline => {
                guard.kill_and_wait();
                let stdout = stdout_task.join().unwrap_or_default();
                let stderr = stderr_task.join().unwrap_or_default();
                panic!("timed out waiting for pgsim command\nstdout:\n{stdout}\nstderr:\n{stderr}");
            }
            None => tokio::time::sleep(WAIT_POLL_INTERVAL).await,
        }
    };

    let stdout = stdout_task.join().unwrap();
    let stderr = stderr_task.join().unwrap();

    CliOutput {
        status,
        stdout,
        stderr,
    }
}

/// Returns the absolute path to the reusable Python SDK CLI test fixture.
pub(crate) fn harness_fixture_path() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests")
        .join("cli")
        .join("harness_fixture.py")
}

/// Configures `cmd` with `PYTHONPATH` pointing at `sdks/python` so `harness_fixture.py` imports
/// the workspace Python SDK without requiring installation.
pub(crate) fn configure_python_sdk(cmd: &mut Command) {
    let sdk_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("..")
        .join("..")
        .join("sdks")
        .join("python");

    cmd.env("PYTHONPATH", sdk_dir);
}

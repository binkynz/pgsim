//! Child process RAII guard and bounded async stdout/stderr tail readers.

use std::{
    collections::VecDeque,
    process::Stdio,
    sync::{Arc, Mutex},
    time::Duration,
};

use tokio::{
    io::{AsyncRead, AsyncReadExt},
    process::{Child, ChildStderr, ChildStdout, Command},
    task::JoinHandle,
    time,
};

/// Maximum trailing bytes retained from each child process stream (stdout or stderr).
const MAX_CAPTURED_TAIL_BYTES: usize = 8 * 1024;

/// Buffer size used for each read from a child process's stdout/stderr pipe.
const STREAM_READ_CHUNK_BYTES: usize = 4 * 1024;

/// Bounded wait for a child's stdout/stderr pipe to reach EOF after process exit or termination.
const STREAM_JOIN_TIMEOUT: Duration = Duration::from_millis(500);

/// Places `cmd` into its own Unix process group (`pgid == pid`) so teardown can signal the
/// child and any descendants together.
pub(super) fn configure_process_group(cmd: &mut Command) {
    #[cfg(unix)]
    cmd.process_group(0);
    #[cfg(not(unix))]
    let _ = cmd;
}

#[cfg(unix)]
async fn signal_process_group_async(pgid: u32, signal: &str) -> bool {
    let target = format!("-{pgid}");

    Command::new("kill")
        .args([signal, "--", &target])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .await
        .is_ok_and(|status| status.success())
}

#[cfg(unix)]
fn signal_process_group_sync(pgid: u32, signal: &str) -> bool {
    let target = format!("-{pgid}");

    std::process::Command::new("kill")
        .args([signal, "--", &target])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .is_ok_and(|status| status.success())
}

/// RAII guard holding a live spawned [`Child`] directly so callers never re-check `Option<Child>`.
pub(super) struct RunningChild {
    child: Child,
    process_group: Option<u32>,
    exited: bool,
}

impl RunningChild {
    #[cfg(test)]
    pub(super) const fn new(child: Child) -> Self {
        Self {
            child,
            process_group: None,
            exited: false,
        }
    }

    pub(super) fn new_in_process_group(child: Child) -> Self {
        let process_group = child.id();

        Self {
            child,
            process_group,
            exited: false,
        }
    }

    pub(super) fn take_stdout(&mut self) -> Option<ChildStdout> {
        self.child.stdout.take()
    }

    pub(super) fn take_stderr(&mut self) -> Option<ChildStderr> {
        self.child.stderr.take()
    }

    pub(super) const fn child_mut(&mut self) -> &mut Child {
        &mut self.child
    }

    pub(super) const fn mark_exited(&mut self) {
        self.exited = true;
    }

    pub(super) async fn kill_and_wait(&mut self) {
        if self.exited {
            return;
        }

        let killed_group = match self.process_group {
            #[cfg(unix)]
            Some(pgid) => signal_process_group_async(pgid, "-KILL").await,
            #[cfg(not(unix))]
            Some(_) => false,
            None => false,
        };

        if !killed_group {
            let _ = self.child.kill().await;
        }

        let _ = self.child.wait().await;
        self.exited = true;
    }
}

impl Drop for RunningChild {
    fn drop(&mut self) {
        if self.exited {
            return;
        }

        let killed_group = match self.process_group {
            #[cfg(unix)]
            Some(pgid) => signal_process_group_sync(pgid, "-KILL"),
            #[cfg(not(unix))]
            Some(_) => false,
            None => false,
        };

        if !killed_group {
            let _ = self.child.start_kill();
        }
    }
}

/// Bounded asynchronous pipe tail reader preventing >64 KiB pipe deadlocks.
pub(super) struct TailReader {
    handle: JoinHandle<()>,
    buffer: Arc<Mutex<VecDeque<u8>>>,
}

impl Drop for TailReader {
    fn drop(&mut self) {
        self.handle.abort();
    }
}

impl TailReader {
    pub(super) fn spawn<R>(reader: R) -> Self
    where
        R: AsyncRead + Unpin + Send + 'static,
    {
        let buffer = Arc::new(Mutex::new(VecDeque::new()));
        let writer = Arc::clone(&buffer);
        let handle = tokio::spawn(async move { Self::read_tail(reader, writer).await });

        Self { handle, buffer }
    }

    async fn read_tail<R>(mut reader: R, buffer: Arc<Mutex<VecDeque<u8>>>)
    where
        R: AsyncRead + Unpin,
    {
        let mut chunk = [0u8; STREAM_READ_CHUNK_BYTES];

        loop {
            match reader.read(&mut chunk).await {
                Ok(0) | Err(_) => break,
                Ok(read_len) => {
                    if let Ok(mut ring) = buffer.lock() {
                        for &byte in &chunk[..read_len] {
                            if ring.len() == MAX_CAPTURED_TAIL_BYTES {
                                ring.pop_front();
                            }

                            ring.push_back(byte);
                        }
                    }
                }
            }
        }
    }

    fn snapshot_tail(buffer: &Arc<Mutex<VecDeque<u8>>>) -> String {
        let Ok(mut ring) = buffer.lock() else {
            return String::new();
        };

        while ring.front().is_some_and(|&byte| (byte & 0xC0) == 0x80) {
            ring.pop_front();
        }

        let bytes: Vec<u8> = ring.iter().copied().collect();

        String::from_utf8_lossy(&bytes).into_owned()
    }

    pub(super) async fn finish(task: Option<Self>) -> String {
        let Some(mut reader) = task else {
            return String::new();
        };

        if time::timeout(STREAM_JOIN_TIMEOUT, &mut reader.handle)
            .await
            .is_err()
        {
            reader.handle.abort();
            let _ = (&mut reader.handle).await;
        }

        Self::snapshot_tail(&reader.buffer)
    }
}

#[cfg(test)]
mod tests {
    use std::process::Stdio;

    use tokio::process::Command;

    use super::*;

    #[tokio::test]
    async fn tail_reader_drains_large_stdout_and_stderr_and_keeps_tail() {
        let mut cmd = Command::new("python3");
        cmd.args([
            "-c",
            "import sys; sys.stdout.write('o' * (80 * 1024) + 'OUT_TAIL\\n'); sys.stdout.flush(); sys.stderr.write('x' * (80 * 1024) + 'TAIL_MARKER\\n'); sys.stderr.flush()",
        ])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());

        let mut guard = RunningChild::new(cmd.spawn().unwrap());
        let stdout_task = guard.take_stdout().map(TailReader::spawn);
        let stderr_task = guard.take_stderr().map(TailReader::spawn);
        let status = time::timeout(Duration::from_secs(5), guard.child_mut().wait())
            .await
            .expect("child emitting >64 KiB stdout/stderr should not deadlock")
            .unwrap();
        guard.mark_exited();
        let (out_tail, err_tail) = tokio::join!(
            TailReader::finish(stdout_task),
            TailReader::finish(stderr_task)
        );

        assert!(status.success());
        assert_eq!(out_tail.len(), MAX_CAPTURED_TAIL_BYTES);
        assert!(out_tail.ends_with("OUT_TAIL\n"));
        assert_eq!(err_tail.len(), MAX_CAPTURED_TAIL_BYTES);
        assert!(err_tail.ends_with("TAIL_MARKER\n"));
    }

    #[tokio::test]
    async fn tail_reader_times_out_when_grandchild_inherits_pipe() {
        let mut cmd = Command::new("python3");
        cmd.args([
            "-c",
            "import subprocess, sys; sys.stderr.write('PARENT_ERR\\n'); sys.stderr.flush(); subprocess.Popen(['sleep', '2'], stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=None, start_new_session=True)",
        ])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());

        let mut guard = RunningChild::new(cmd.spawn().unwrap());
        let stderr_task = guard.take_stderr().map(TailReader::spawn);
        let status = time::timeout(Duration::from_secs(5), guard.child_mut().wait())
            .await
            .expect("parent should exit promptly")
            .unwrap();
        guard.mark_exited();

        let tail = time::timeout(Duration::from_secs(2), TailReader::finish(stderr_task))
            .await
            .expect("TailReader::finish must bound leaked grandchild fd wait");

        assert!(status.success());
        assert!(tail.contains("PARENT_ERR"));
    }

    #[cfg(unix)]
    async fn wait_for_pid_exit(pid: u32) {
        let deadline = time::Instant::now() + Duration::from_secs(3);

        loop {
            let alive = Command::new("kill")
                .args(["-0", &pid.to_string()])
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .status()
                .await
                .unwrap()
                .success();

            if !alive {
                return;
            }

            assert!(
                time::Instant::now() < deadline,
                "grandchild PID {pid} remained alive after process-group termination"
            );
            time::sleep(Duration::from_millis(20)).await;
        }
    }

    #[cfg(unix)]
    async fn spawn_parent_with_grandchild() -> (RunningChild, u32) {
        let mut cmd = Command::new("python3");
        cmd.args([
            "-c",
            "import subprocess, sys, time; gc = subprocess.Popen(['sleep', '30'], stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL); print(gc.pid, flush=True); time.sleep(30)",
        ])
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null());
        configure_process_group(&mut cmd);

        let mut guard = RunningChild::new_in_process_group(cmd.spawn().unwrap());
        let mut stdout = guard.take_stdout().unwrap();
        let mut buf = [0u8; 64];
        let mut raw = Vec::new();
        let grandchild_pid = time::timeout(Duration::from_secs(5), async {
            loop {
                let n = stdout.read(&mut buf).await.unwrap();
                assert!(n > 0, "parent exited before printing grandchild pid");
                raw.extend_from_slice(&buf[..n]);
                if let Some(pos) = raw.iter().position(|&b| b == b'\n') {
                    let line = String::from_utf8_lossy(&raw[..pos]);
                    return line.trim().parse::<u32>().unwrap();
                }
            }
        })
        .await
        .expect("timed out waiting for grandchild pid");

        (guard, grandchild_pid)
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn kill_and_wait_terminates_grandchild_in_process_group() {
        let (mut guard, grandchild_pid) = spawn_parent_with_grandchild().await;

        guard.kill_and_wait().await;
        wait_for_pid_exit(grandchild_pid).await;
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn drop_terminates_grandchild_in_process_group() {
        let (guard, grandchild_pid) = spawn_parent_with_grandchild().await;

        drop(guard);
        wait_for_pid_exit(grandchild_pid).await;
    }
}

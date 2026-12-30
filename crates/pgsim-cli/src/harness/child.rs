//! Child process RAII guard and bounded async stdout/stderr tail readers.

use std::{
    collections::VecDeque,
    sync::{Arc, Mutex},
    time::Duration,
};

use tokio::{
    io::{AsyncRead, AsyncReadExt},
    process::{Child, ChildStderr, ChildStdout},
    task::JoinHandle,
    time,
};

/// Maximum trailing bytes retained from each child process stream (stdout or stderr).
const MAX_CAPTURED_TAIL_BYTES: usize = 8 * 1024;

/// Buffer size used for each read from a child process's stdout/stderr pipe.
const STREAM_READ_CHUNK_BYTES: usize = 4 * 1024;

/// Bounded wait for a child's stdout/stderr pipe to reach EOF after process exit or termination.
const STREAM_JOIN_TIMEOUT: Duration = Duration::from_millis(500);

/// RAII guard holding a live spawned [`Child`] directly so callers never re-check `Option<Child>`.
pub(super) struct RunningChild {
    child: Child,
    exited: bool,
}

impl RunningChild {
    pub(super) const fn new(child: Child) -> Self {
        Self {
            child,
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
        if !self.exited {
            let _ = self.child.kill().await;
            let _ = self.child.wait().await;
            self.exited = true;
        }
    }
}

impl Drop for RunningChild {
    fn drop(&mut self) {
        if !self.exited {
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
}

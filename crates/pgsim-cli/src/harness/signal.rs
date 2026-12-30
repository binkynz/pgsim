//! Process-level `SIGINT` / `SIGTERM` monitoring shared across a CLI harness run.

use std::future;

use tokio::{sync::watch, task::JoinHandle};

use crate::error;

/// Shared signal status observed across all runs in a single CLI command.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum TerminationState {
    Running,
    Signalled(error::TerminationSignal),
}

/// Process-level `SIGINT`/`SIGTERM` watcher installed once per [`super::ExternalHarness`].
#[derive(Debug)]
pub(crate) struct TerminationMonitor {
    rx: watch::Receiver<TerminationState>,
    task: Option<JoinHandle<()>>,
}

impl TerminationMonitor {
    /// Spawns the OS signal listener task and returns a shareable monitor handle.
    pub(crate) fn spawn() -> Self {
        let (tx, rx) = watch::channel(TerminationState::Running);
        let task = Self::spawn_listener(tx);

        Self {
            rx,
            task: Some(task),
        }
    }

    #[cfg(unix)]
    fn spawn_listener(tx: watch::Sender<TerminationState>) -> JoinHandle<()> {
        let mut sigterm =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()).ok();
        let mut sigint =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::interrupt()).ok();

        tokio::spawn(async move {
            let signal = tokio::select! {
                () = Self::recv_optional(sigterm.as_mut()) => error::TerminationSignal::Sigterm,
                () = Self::recv_interrupt(sigint.as_mut()) => error::TerminationSignal::Sigint,
            };

            let _ = tx.send(TerminationState::Signalled(signal));
        })
    }

    #[cfg(not(unix))]
    fn spawn_listener(tx: watch::Sender<TerminationState>) -> JoinHandle<()> {
        tokio::spawn(async move {
            let _ = tokio::signal::ctrl_c().await;
            let _ = tx.send(TerminationState::Signalled(
                error::TerminationSignal::Sigint,
            ));
        })
    }

    #[cfg(unix)]
    async fn recv_optional(stream: Option<&mut tokio::signal::unix::Signal>) {
        match stream {
            Some(signal) => {
                let _ = signal.recv().await;
            }
            None => future::pending::<()>().await,
        }
    }

    #[cfg(unix)]
    async fn recv_interrupt(stream: Option<&mut tokio::signal::unix::Signal>) {
        match stream {
            Some(signal) => {
                let _ = signal.recv().await;
            }
            None => {
                let _ = tokio::signal::ctrl_c().await;
            }
        }
    }

    /// Returns the currently observed termination state without blocking.
    pub(super) fn state(&self) -> TerminationState {
        *self.rx.borrow()
    }

    /// Waits until a termination signal is received.
    pub(crate) async fn wait(&self) -> error::TerminationSignal {
        let mut rx = self.rx.clone();

        loop {
            if let TerminationState::Signalled(signal) = *rx.borrow() {
                return signal;
            }

            if rx.changed().await.is_err() {
                future::pending::<()>().await;
            }
        }
    }
}

impl Drop for TerminationMonitor {
    fn drop(&mut self) {
        if let Some(task) = self.task.take() {
            task.abort();
        }
    }
}

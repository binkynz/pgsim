//! Process-level `SIGINT` / `SIGTERM` monitoring shared across a CLI harness run.

use std::future;

use tokio::{sync::watch, task::JoinHandle};

use crate::error;

/// Shared signal status observed across all runs in a single CLI command.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum TerminationState {
    Running,
    Signalled {
        count: u64,
        signal: error::TerminationSignal,
    },
}

impl TerminationState {
    const fn signal_count(self) -> u64 {
        match self {
            Self::Running => 0,
            Self::Signalled { count, .. } => count,
        }
    }
}

/// Process-level `SIGINT`/`SIGTERM` watcher installed once per [`super::ExternalHarness`] or
/// server command.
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
            let mut count = 0u64;

            loop {
                let signal = tokio::select! {
                    () = Self::recv_optional(sigterm.as_mut()) => error::TerminationSignal::Sigterm,
                    () = Self::recv_interrupt(sigint.as_mut()) => error::TerminationSignal::Sigint,
                };

                count = count.saturating_add(1);

                if tx
                    .send(TerminationState::Signalled { count, signal })
                    .is_err()
                {
                    break;
                }
            }
        })
    }

    #[cfg(not(unix))]
    fn spawn_listener(tx: watch::Sender<TerminationState>) -> JoinHandle<()> {
        tokio::spawn(async move {
            let mut count = 0u64;

            loop {
                let _ = tokio::signal::ctrl_c().await;
                count = count.saturating_add(1);

                if tx
                    .send(TerminationState::Signalled {
                        count,
                        signal: error::TerminationSignal::Sigint,
                    })
                    .is_err()
                {
                    break;
                }
            }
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

    /// Returns the total number of termination signals observed so far.
    pub(crate) fn signal_count(&self) -> u64 {
        self.rx.borrow().signal_count()
    }

    /// Waits until a termination signal is received, returning `(signal, count)`.
    pub(crate) async fn wait(&self) -> (error::TerminationSignal, u64) {
        self.wait_next_with_count(0).await
    }

    /// Waits until a termination signal newer than `after_count` is observed.
    pub(crate) async fn wait_next(&self, after_count: u64) -> error::TerminationSignal {
        self.wait_next_with_count(after_count).await.0
    }

    async fn wait_next_with_count(&self, after_count: u64) -> (error::TerminationSignal, u64) {
        let mut rx = self.rx.clone();

        loop {
            if let TerminationState::Signalled { count, signal } = *rx.borrow()
                && count > after_count
            {
                return (signal, count);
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

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    #[tokio::test]
    async fn wait_next_waits_for_subsequent_signal() {
        let (tx, rx) = watch::channel(TerminationState::Signalled {
            count: 1,
            signal: error::TerminationSignal::Sigterm,
        });
        let monitor = TerminationMonitor { rx, task: None };

        assert_eq!(monitor.signal_count(), 1);
        assert_eq!(monitor.wait().await, (error::TerminationSignal::Sigterm, 1));

        let waiter = tokio::spawn(async move { monitor.wait_next(1).await });

        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(!waiter.is_finished());

        tx.send(TerminationState::Signalled {
            count: 2,
            signal: error::TerminationSignal::Sigint,
        })
        .unwrap();

        let second = tokio::time::timeout(Duration::from_secs(2), waiter)
            .await
            .expect("wait_next must wake on second signal")
            .unwrap();
        assert_eq!(second, error::TerminationSignal::Sigint);
    }
}

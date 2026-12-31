import type { ChildProcess } from "node:child_process";

export const DEFAULT_TERMINATE_GRACE_MS = 2_000;
export const DEFAULT_STDIO_JOIN_TIMEOUT_MS = 2_000;
const PROCESS_GROUP_POLL_INTERVAL_MS = 20;

const activeProcessGroups = new Set<number>();
let exitCleanupRegistered = false;

function cleanupActiveProcessGroups(): void {
  const pids = Array.from(activeProcessGroups);
  activeProcessGroups.clear();
  for (const pid of pids) {
    if (process.platform === "win32") {
      continue;
    }
    try {
      process.kill(-pid, "SIGKILL");
    } catch {
      // Process group already exited.
    }
  }
}

/**
 * Register a detached POSIX child process group for synchronous cleanup on parent process exit.
 */
export function registerProcessGroup(pid: number | undefined): void {
  if (process.platform === "win32" || pid === undefined || pid <= 0) {
    return;
  }
  if (!exitCleanupRegistered) {
    exitCleanupRegistered = true;
    process.once("exit", cleanupActiveProcessGroups);
  }
  activeProcessGroups.add(pid);
}

/**
 * Remove a child process group from the exit-cleanup registry once reaped.
 */
export function unregisterProcessGroup(pid: number | undefined): void {
  if (pid !== undefined) {
    activeProcessGroups.delete(pid);
  }
}

/**
 * Returns `true` when any process in the POSIX process group `-pid` is still alive.
 */
export function isProcessGroupAlive(pid: number | undefined): boolean {
  if (process.platform === "win32" || pid === undefined || pid <= 0) {
    return false;
  }
  try {
    process.kill(-pid, 0);
    return true;
  } catch (err) {
    const code = (err as NodeJS.ErrnoException).code;
    return code === "EPERM";
  }
}

/**
 * Wait for `promise` to settle up to `timeoutMs`, returning `true` if settled in time.
 */
export async function waitWithTimeout(
  promise: Promise<unknown>,
  timeoutMs: number,
): Promise<boolean> {
  if (timeoutMs <= 0) {
    return false;
  }

  let timer: ReturnType<typeof setTimeout> | undefined;
  const completed = await Promise.race([
    promise.then(() => true),
    new Promise<boolean>((resolve) => {
      timer = setTimeout(() => resolve(false), timeoutMs);
    }),
  ]);
  if (timer !== undefined) {
    clearTimeout(timer);
  }

  return completed;
}

/**
 * Wait briefly for child stdio streams to close, then destroy lingering pipes
 * (e.g. inherited by a detached grandchild) so shutdown never hangs.
 */
export async function joinStdio(
  proc: ChildProcess,
  stdioClosePromise: Promise<void>,
): Promise<void> {
  const closed = await waitWithTimeout(stdioClosePromise, DEFAULT_STDIO_JOIN_TIMEOUT_MS);
  if (!closed) {
    proc.stdout?.destroy();
    proc.stderr?.destroy();
  }
}

/**
 * Signal a child's entire POSIX process group on non-Windows platforms, falling back to the
 * direct child handle on Windows or when process-group signaling fails.
 */
export function killProcessGroup(proc: ChildProcess, signal: NodeJS.Signals): void {
  if (process.platform !== "win32" && proc.pid !== undefined) {
    try {
      process.kill(-proc.pid, signal);
      return;
    } catch {
      // Process group may have already exited.
    }
  }
  try {
    proc.kill(signal);
  } catch {
    // Process may have already exited.
  }
}

async function sleepMs(ms: number): Promise<void> {
  if (ms <= 0) {
    return;
  }
  await new Promise<void>((resolve) => {
    setTimeout(resolve, ms);
  });
}

/**
 * Ensure any surviving members of a detached child's process group are terminated
 * (`SIGTERM` -> poll grace -> `SIGKILL`), even after the group leader has exited.
 */
export async function reapProcessGroup(
  proc: ChildProcess,
  exitPromise: Promise<number | null>,
  graceMs: number = DEFAULT_TERMINATE_GRACE_MS,
): Promise<void> {
  const pid = proc.pid;
  try {
    if (process.platform === "win32") {
      if (proc.exitCode === null && proc.signalCode === null) {
        killProcessGroup(proc, "SIGTERM");
        if (!(await waitWithTimeout(exitPromise, graceMs))) {
          killProcessGroup(proc, "SIGKILL");
          await exitPromise;
        }
      }
      return;
    }

    if (isProcessGroupAlive(pid)) {
      killProcessGroup(proc, "SIGTERM");
      const deadline = Date.now() + Math.max(0, graceMs);
      while (isProcessGroupAlive(pid)) {
        const remaining = deadline - Date.now();
        if (remaining <= 0) {
          break;
        }
        await sleepMs(Math.min(PROCESS_GROUP_POLL_INTERVAL_MS, remaining));
      }
      if (isProcessGroupAlive(pid)) {
        killProcessGroup(proc, "SIGKILL");
      }
    }

    if (proc.exitCode === null && proc.signalCode === null) {
      await exitPromise;
    }
  } finally {
    unregisterProcessGroup(pid);
  }
}

/**
 * Terminate a child process cleanly (`gracefulMs` wait -> SIGTERM -> SIGKILL), reap any
 * surviving grandchildren in its process group, and drain stdio.
 */
export async function terminateAndWait(
  proc: ChildProcess,
  exitPromise: Promise<number | null>,
  stdioClosePromise: Promise<void>,
  gracefulMs: number,
): Promise<void> {
  if (proc.exitCode === null && proc.signalCode === null && gracefulMs > 0) {
    await waitWithTimeout(exitPromise, gracefulMs);
  }

  await reapProcessGroup(proc, exitPromise, DEFAULT_TERMINATE_GRACE_MS);
  await joinStdio(proc, stdioClosePromise);
}

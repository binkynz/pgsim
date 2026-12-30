import type { ChildProcess } from "node:child_process";

export const DEFAULT_TERMINATE_GRACE_MS = 2_000;
export const DEFAULT_STDIO_JOIN_TIMEOUT_MS = 2_000;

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
 * Terminate a child process cleanly (`gracefulMs` wait -> SIGTERM -> SIGKILL) and drain stdio.
 */
export async function terminateAndWait(
  proc: ChildProcess,
  exitPromise: Promise<number | null>,
  stdioClosePromise: Promise<void>,
  gracefulMs: number,
): Promise<void> {
  if (proc.exitCode !== null || proc.signalCode !== null) {
    await exitPromise;
    await joinStdio(proc, stdioClosePromise);
    return;
  }

  if (await waitWithTimeout(exitPromise, gracefulMs)) {
    await joinStdio(proc, stdioClosePromise);
    return;
  }

  try {
    proc.kill("SIGTERM");
  } catch {
    // Already exited.
  }

  if (await waitWithTimeout(exitPromise, DEFAULT_TERMINATE_GRACE_MS)) {
    await joinStdio(proc, stdioClosePromise);
    return;
  }

  try {
    proc.kill("SIGKILL");
  } catch {
    // Already exited.
  }

  await exitPromise;
  await joinStdio(proc, stdioClosePromise);
}

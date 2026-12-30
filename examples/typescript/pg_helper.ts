export interface QueryResultLike {
  readonly rows: ReadonlyArray<Record<string, unknown>>;
}

export interface PgClientLike {
  connect(): Promise<void>;
  query(text: string, values?: ReadonlyArray<unknown>): Promise<QueryResultLike>;
  end(): Promise<void>;
  on(event: string, listener: (...args: ReadonlyArray<unknown>) => void): unknown;
}

export interface PgModuleLike {
  Client: new (config: { readonly connectionString: string }) => PgClientLike;
}

export async function loadPg(): Promise<PgModuleLike> {
  try {
    const mod = (await import("pg")) as Record<string, unknown>;
    const candidate = (mod.default as Record<string, unknown> | undefined) ?? mod;
    if (typeof candidate.Client !== "function") {
      throw new Error("pg module does not export Client");
    }
    return candidate as unknown as PgModuleLike;
  } catch (err) {
    throw new Error(
      `pg driver is required to execute live scenarios (install with: npm install pg): ${String(err)}`,
    );
  }
}

export function sqlStateOf(err: unknown): string | undefined {
  if (typeof err === "object" && err !== null && "code" in err) {
    const code = (err as { code?: unknown }).code;
    return typeof code === "string" ? code : undefined;
  }
  return undefined;
}

export function isConnectionResetError(err: unknown): boolean {
  const code = sqlStateOf(err);
  if (
    code === "ECONNRESET" ||
    code === "EPIPE" ||
    code === "ETIMEDOUT" ||
    code === "ECONNREFUSED"
  ) {
    return true;
  }
  const message = err instanceof Error ? err.message : String(err);
  return /connection terminated|connection closed|reset by peer|unexpected eof/i.test(message);
}

export async function connectClient(
  pg: PgModuleLike,
  connectionString: string,
): Promise<PgClientLike> {
  const client = new pg.Client({ connectionString });
  // Prevent unhandled socket errors when pgsim drops a connection with SO_LINGER RST.
  client.on("error", () => {});
  await client.connect();
  return client;
}

export async function closeQuietly(client: PgClientLike | undefined): Promise<void> {
  if (client === undefined) {
    return;
  }
  try {
    await client.end();
  } catch {
    // Ignore close errors after RST or aborted connections.
  }
}

export async function rollbackQuietly(client: PgClientLike | undefined): Promise<void> {
  if (client === undefined) {
    return;
  }
  try {
    await client.query("ROLLBACK");
  } catch {
    // Ignore rollback errors if the connection is already closed.
  }
}

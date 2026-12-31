import { ParseError } from "./errors.ts";

const utf8Encoder = new TextEncoder();

/**
 * Incremental NDJSON line-frame decoder enforcing a strict UTF-8 byte ceiling
 * before buffering unboundedly. Supports both `\n` and `\r\n` delimiters.
 */
export class LineFrameDecoder {
  private readonly maxLineBytes: number;
  private readonly decoder = new TextDecoder("utf-8", { fatal: true });
  private chunks: Uint8Array[];
  private bufferedBytes: number;
  private pendingCrOverflow: boolean;

  constructor(maxLineBytes: number) {
    if (
      typeof maxLineBytes !== "number" ||
      !Number.isSafeInteger(maxLineBytes) ||
      maxLineBytes < 1
    ) {
      throw new ParseError(
        `maxLineBytes must be a safe integer >= 1, got ${String(maxLineBytes)}`,
        "maxLineBytes",
      );
    }

    this.maxLineBytes = maxLineBytes;
    this.chunks = [];
    this.bufferedBytes = 0;
    this.pendingCrOverflow = false;
  }

  /**
   * Feed a chunk of UTF-8 text or raw bytes and return all completed lines.
   *
   * Throws {@link ParseError} immediately when a line exceeds `maxLineBytes`
   * or contains invalid UTF-8 byte sequences.
   */
  push(chunk: string | Uint8Array): string[] {
    const bytes = typeof chunk === "string" ? utf8Encoder.encode(chunk) : chunk;
    if (bytes.byteLength === 0) {
      return [];
    }

    const lines: string[] = [];
    let start = 0;

    while (start < bytes.byteLength) {
      const nlIdx = bytes.indexOf(0x0a, start);
      if (nlIdx === -1) {
        const remaining = bytes.subarray(start);
        const newLength = this.bufferedBytes + remaining.byteLength;
        const trailingCr = remaining[remaining.byteLength - 1] === 0x0d;
        const limit = trailingCr ? this.maxLineBytes + 1 : this.maxLineBytes;
        if (newLength > limit) {
          this.reset();
          throw new ParseError(
            `line exceeded maximum size of ${this.maxLineBytes} bytes`,
            "line",
          );
        }
        this.chunks.push(remaining.slice());
        this.bufferedBytes = newLength;
        this.pendingCrOverflow = trailingCr && newLength === this.maxLineBytes + 1;
        return lines;
      }

      const segment = bytes.subarray(start, nlIdx);
      const lineLength = this.bufferedBytes + segment.byteLength;
      const prevChunk = this.chunks.length > 0 ? this.chunks[this.chunks.length - 1] : undefined;
      const endsWithCr =
        segment.byteLength > 0
          ? segment[segment.byteLength - 1] === 0x0d
          : prevChunk !== undefined &&
            prevChunk.byteLength > 0 &&
            prevChunk[prevChunk.byteLength - 1] === 0x0d;
      const effectiveLength = endsWithCr ? lineLength - 1 : lineLength;

      if (effectiveLength > this.maxLineBytes) {
        this.reset();
        throw new ParseError(
          `line exceeded maximum size of ${this.maxLineBytes} bytes`,
          "line",
        );
      }

      let rawLine: Uint8Array;
      if (this.bufferedBytes === 0) {
        rawLine = endsWithCr ? segment.subarray(0, segment.byteLength - 1) : segment;
      } else {
        rawLine = this.drainWith(segment);
        if (rawLine.byteLength > 0 && rawLine[rawLine.byteLength - 1] === 0x0d) {
          rawLine = rawLine.subarray(0, rawLine.byteLength - 1);
        }
      }

      lines.push(this.decodeUtf8(rawLine));
      start = nlIdx + 1;
    }

    return lines;
  }

  /**
   * Flush any trailing incomplete line buffered without a terminating newline.
   * Returns `null` when the buffer is empty.
   */
  flush(): string | null {
    if (this.bufferedBytes === 0) {
      return null;
    }
    if (this.pendingCrOverflow || this.bufferedBytes > this.maxLineBytes) {
      this.reset();
      throw new ParseError(
        `line exceeded maximum size of ${this.maxLineBytes} bytes`,
        "line",
      );
    }

    let rawLine = this.drainWith(null);
    if (rawLine.byteLength > 0 && rawLine[rawLine.byteLength - 1] === 0x0d) {
      rawLine = rawLine.subarray(0, rawLine.byteLength - 1);
    }

    return this.decodeUtf8(rawLine);
  }

  private drainWith(tail: Uint8Array | null): Uint8Array {
    const tailLen = tail === null ? 0 : tail.byteLength;
    const total = this.bufferedBytes + tailLen;
    const merged = new Uint8Array(total);
    let offset = 0;

    for (const part of this.chunks) {
      merged.set(part, offset);
      offset += part.byteLength;
    }
    if (tail !== null && tailLen > 0) {
      merged.set(tail, offset);
    }

    this.reset();
    return merged;
  }

  private decodeUtf8(bytes: Uint8Array): string {
    try {
      return this.decoder.decode(bytes);
    } catch (err) {
      const msg = err instanceof Error ? err.message : String(err);
      throw new ParseError(`invalid UTF-8 in framed line: ${msg}`, "line");
    }
  }

  private reset(): void {
    this.chunks = [];
    this.bufferedBytes = 0;
    this.pendingCrOverflow = false;
  }
}

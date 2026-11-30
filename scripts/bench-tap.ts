/** `--probe-split`'s tap between the edge and a candidate's sync port. */
import { type ChildProcess, fork } from "node:child_process";
import { createConnection, createServer } from "node:net";
import { resolve } from "node:path";
import { fileURLToPath } from "node:url";

import { fromHrtimeMs } from "./bench-host.ts";

type TapCommand = {
  readonly kind: "watch";
  readonly id: number;
  readonly markerHex: string;
};

type TapEvent =
  | { readonly kind: "listening"; readonly port: number }
  | { readonly kind: "watching"; readonly id: number }
  | { readonly kind: "seen"; readonly id: number; readonly hrtimeMs: number };

const EMPTY: Buffer = Buffer.alloc(0);

export class MarkerScan {
  readonly #markers = new Map<number, Buffer>();
  #longest = 0;

  watch(id: number, marker: Buffer): void {
    if (marker.length === 0)
      throw new Error("a marker needs at least one byte");
    this.#markers.set(id, Buffer.from(marker));
    this.#longest = Math.max(this.#longest, marker.length);
  }

  get watching(): boolean {
    return this.#markers.size > 0;
  }

  // A marker counts only when its last byte is in `chunk`, and only once.
  scan(
    carry: Buffer,
    chunk: Buffer,
  ): { readonly seen: readonly number[]; readonly carry: Buffer } {
    if (this.#markers.size === 0) return { seen: [], carry: EMPTY };
    const bytes = carry.length === 0 ? chunk : Buffer.concat([carry, chunk]);
    const seen: number[] = [];
    for (const [id, marker] of this.#markers)
      if (
        bytes.indexOf(marker, Math.max(0, carry.length - marker.length + 1)) !==
        -1
      ) {
        seen.push(id);
        this.#markers.delete(id);
      }
    if (this.#markers.size === 0) this.#longest = 0;
    const kept = Math.min(bytes.length, Math.max(0, this.#longest - 1));
    return {
      seen,
      carry:
        kept === 0 ? EMPTY : Buffer.from(bytes.subarray(bytes.length - kept)),
    };
  }
}

function serveTap(upstreamPort: number): void {
  const scan = new MarkerScan();
  const send = (event: TapEvent) => process.send?.(event);
  const server = createServer({ noDelay: true }, (downstream) => {
    const upstream = createConnection({
      host: "127.0.0.1",
      port: upstreamPort,
      noDelay: true,
    });
    let carry: Buffer = EMPTY;
    upstream.on("data", (chunk: Buffer) => {
      const at = Number(process.hrtime.bigint()) / 1_000_000;
      if (!downstream.write(chunk)) upstream.pause();
      if (!scan.watching) {
        carry = EMPTY;
        return;
      }
      const result = scan.scan(carry, chunk);
      carry = result.carry;
      for (const id of result.seen) send({ kind: "seen", id, hrtimeMs: at });
    });
    downstream.on("drain", () => upstream.resume());
    downstream.pipe(upstream);
    upstream.on("end", () => downstream.end());
    const close = () => {
      downstream.destroy();
      upstream.destroy();
    };
    for (const socket of [upstream, downstream]) {
      socket.on("error", close);
      socket.on("close", close);
    }
  });
  process.on("message", (command: TapCommand) => {
    scan.watch(command.id, Buffer.from(command.markerHex, "hex"));
    send({ kind: "watching", id: command.id });
  });
  process.on("disconnect", () => process.exit(0));
  server.listen(0, "127.0.0.1", () => {
    const address = server.address();
    if (address === null || typeof address === "string")
      throw new Error("the tap's server has no port");
    send({ kind: "listening", port: address.port });
  });
}

export class Tap {
  readonly #child: ChildProcess;
  readonly #seen = new Map<number, number>();
  readonly #watching = new Map<number, () => void>();
  #exit: string | null = null;

  private constructor(
    child: ChildProcess,
    readonly port: number,
  ) {
    this.#child = child;
    child.on("message", (event: TapEvent) => {
      if (event.kind === "seen")
        this.#seen.set(event.id, fromHrtimeMs(event.hrtimeMs));
      if (event.kind === "watching") {
        this.#watching.get(event.id)?.();
        this.#watching.delete(event.id);
      }
    });
    child.once("exit", (code, signal) => {
      this.#exit = `the tap exited (${String(code ?? signal)})`;
    });
  }

  static async start(upstreamPort: number): Promise<Tap> {
    const child = fork(fileURLToPath(import.meta.url), [
      "serve-tap",
      String(upstreamPort),
    ]);
    const port = await new Promise<number>((resolveListening, reject) => {
      const exited = (code: number | null, signal: string | null) =>
        reject(
          new Error(
            `the tap exited before it listened (${String(code ?? signal)})`,
          ),
        );
      child.once("error", reject);
      child.once("exit", exited);
      child.on("message", function listening(event: TapEvent) {
        if (event.kind !== "listening") return;
        child.off("message", listening);
        child.off("exit", exited);
        child.off("error", reject);
        resolveListening(event.port);
      });
    });
    return new Tap(child, port);
  }

  watch(id: number, marker: Buffer): Promise<void> {
    if (this.#exit !== null) return Promise.reject(new Error(this.#exit));
    return new Promise((resolveWatching) => {
      this.#watching.set(id, resolveWatching);
      this.#child.send({
        kind: "watch",
        id,
        markerHex: marker.toString("hex"),
      } satisfies TapCommand);
    });
  }

  // On hrtimeMs's clock.
  seen(id: number): number | null {
    return this.#seen.get(id) ?? null;
  }

  async close(): Promise<void> {
    if (this.#exit !== null) return;
    const exited = new Promise<void>((resolveExit) =>
      this.#child.once("exit", () => resolveExit()),
    );
    this.#child.kill("SIGTERM");
    await exited;
  }
}

if (
  process.argv[2] === "serve-tap" &&
  resolve(process.argv[1] ?? "") === fileURLToPath(import.meta.url)
)
  serveTap(Number(process.argv[3]));

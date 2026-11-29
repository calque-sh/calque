/**
 * The network traffic of a page's shared workers. Chrome reports a shared
 * worker's requests on the worker's own target, which neither the page's CDP
 * session nor Playwright attaches to, and browser-level auto-attach needs
 * flat sessions that Playwright's CDP sessions do not route. So the bench
 * opens Chrome's remote debugging port beside Playwright's pipe and holds a
 * socket of its own on it, which attaches to each shared worker before the
 * worker runs and passes its `Network` events on.
 */
import { EventEmitter } from "node:events";
import { createServer } from "node:net";
import type { CDPSession } from "playwright";

/** A port nothing listens on now, for Chrome's `--remote-debugging-port`. */
export async function freePort(): Promise<number> {
  const server = createServer();
  await new Promise<void>((resolve, reject) => {
    server.once("error", reject);
    server.listen(0, "127.0.0.1", resolve);
  });
  const address = server.address();
  await new Promise((resolve) => server.close(resolve));
  if (address === null || typeof address === "string")
    throw new Error("the free port's server has no port");
  return address.port;
}

interface Message {
  readonly id?: number;
  readonly method?: string;
  readonly sessionId?: string;
  readonly params?: Record<string, unknown>;
  readonly result?: unknown;
  readonly error?: { readonly message: string };
}

export class SharedWorkerTraffic {
  readonly #socket: WebSocket;
  readonly #events = new EventEmitter();
  readonly #workers = new Set<string>();
  readonly #pending = new Map<
    number,
    { resolve: (result: unknown) => void; reject: (error: Error) => void }
  >();
  #nextId = 0;
  /** Each shared worker attached, by its script's URL. */
  readonly workers: string[] = [];
  /** A command a worker's session refused, which leaves its traffic uncounted. */
  failure: string | null = null;

  private constructor(socket: WebSocket) {
    this.#socket = socket;
    socket.addEventListener("message", (event) => {
      this.#receive(JSON.parse(String(event.data)) as Message);
    });
  }

  /**
   * Attaches to every shared worker of the browser listening on `port`, now
   * and later, each paused until its `Network` domain is on.
   */
  static async open(port: number): Promise<SharedWorkerTraffic> {
    const response = await fetch(
      `http://127.0.0.1:${String(port)}/json/version`,
    );
    const { webSocketDebuggerUrl } = (await response.json()) as {
      webSocketDebuggerUrl: string;
    };
    const socket = new WebSocket(webSocketDebuggerUrl);
    await new Promise((resolve, reject) => {
      socket.addEventListener("open", resolve, { once: true });
      socket.addEventListener("error", reject, { once: true });
    });
    const traffic = new SharedWorkerTraffic(socket);
    await traffic.#send("Target.setAutoAttach", {
      autoAttach: true,
      waitForDebuggerOnStart: true,
      flatten: true,
      filter: [{ type: "shared_worker", exclude: false }, { exclude: true }],
    });
    return traffic;
  }

  /**
   * The workers' `Network` events, as a source for `NetworkLedger`. Chrome
   * numbers requests across a renderer's targets alike, and a worker's script
   * request starts on the page's session and ends on the worker's, so the
   * ledger keeps both sources' events in one table.
   */
  get network(): Pick<CDPSession, "on"> {
    return this.#events as unknown as Pick<CDPSession, "on">;
  }

  close(): void {
    this.#socket.close();
  }

  #send(
    method: string,
    params: Record<string, unknown> = {},
    sessionId?: string,
  ): Promise<unknown> {
    const id = ++this.#nextId;
    this.#socket.send(
      JSON.stringify({
        id,
        method,
        params,
        ...(sessionId ? { sessionId } : {}),
      }),
    );
    return new Promise((resolve, reject) => {
      this.#pending.set(id, { resolve, reject });
    });
  }

  #receive(message: Message): void {
    if (message.id !== undefined) {
      const pending = this.#pending.get(message.id);
      this.#pending.delete(message.id);
      if (message.error) pending?.reject(new Error(message.error.message));
      else pending?.resolve(message.result);
      return;
    }
    if (message.method === "Target.attachedToTarget" && !message.sessionId) {
      const params = message.params as {
        sessionId: string;
        targetInfo: { type: string; url: string };
      };
      this.#workers.add(params.sessionId);
      this.workers.push(params.targetInfo.url);
      void this.#start(params.sessionId);
      return;
    }
    if (message.method === "Target.detachedFromTarget" && !message.sessionId) {
      this.#workers.delete(String(message.params?.sessionId));
      return;
    }
    if (
      message.sessionId !== undefined &&
      this.#workers.has(message.sessionId) &&
      message.method?.startsWith("Network.")
    )
      this.#events.emit(message.method, message.params);
  }

  async #start(sessionId: string): Promise<void> {
    try {
      await this.#send("Network.enable", {}, sessionId);
    } catch (error) {
      this.failure ??= `a shared worker refused Network.enable: ${String(error)}`;
    }
    await this.#send("Runtime.runIfWaitingForDebugger", {}, sessionId).catch(
      () => undefined,
    );
  }
}

import * as sdk from "@jakubsokolowski/savescum";
import {
  checkConvergence,
  noKeepAliveRetryHeaders,
  QueueOracle,
} from "@jakubsokolowski/savescum/oracles";
import amqplib from "amqplib";
import {
  type CanonicalKhepriSnapshot,
  canonicalizeKhepriSnapshot,
  CORE_EXCHANGES,
  CORE_QUEUES,
  isQuorumQueueHealthyAndQuiescent,
  type QueueName,
  RabbitMqOracle,
  type RawBindingSummary,
  type RawExchangeSummary,
  type RawQueueSummary,
} from "./oracle.ts";

const RMQ_NODES = (process.env.RMQ_NODES ?? "rmq1,rmq2,rmq3")
  .split(",")
  .map((s) => s.trim())
  .filter((s) => s.length > 0);
const RMQ_AMQP_PORT = Number(process.env.RMQ_AMQP_PORT ?? "5672");
const RMQ_HTTP_PORT = Number(process.env.RMQ_HTTP_PORT ?? "15672");
const RMQ_USER = process.env.RMQ_USER ?? "guest";
const RMQ_PASS = process.env.RMQ_PASS ?? "guest";
const AUTH_HEADER = `Basic ${Buffer.from(`${RMQ_USER}:${RMQ_PASS}`).toString("base64")}`;

const MAIN_EXCHANGE = "ex.main";
const DLX_EXCHANGE = "dlx.main";
const MAIN_QUEUE: QueueName = "qq.main";
const DLQ_QUEUE: QueueName = "qq.dlq";
const MAIN_RK = "main";
const DLX_RK = "dead";

const TRANSIENT_EXCHANGES = Array.from({ length: 6 }, (_, i) => ({
  name: `x.sim.${i}`,
  type: i % 2 === 0 ? "direct" : "topic",
}));
const TRANSIENT_QUEUES = Array.from({ length: 4 }, (_, i) => `qq.meta.${i}`);
const TRANSIENT_RKS = ["rk.0", "rk.1", "rk.2"] as const;

interface AmqpGetMessage {
  content: Buffer;
  fields: {
    deliveryTag: number;
    redelivered: boolean;
    exchange: string;
    routingKey: string;
    messageCount: number;
  };
  properties: Record<string, unknown>;
}

interface AmqpConfirmChannel {
  on(event: string, listener: (...args: unknown[]) => void): this;
  once(event: string, listener: (...args: unknown[]) => void): this;
  removeListener(event: string, listener: (...args: unknown[]) => void): this;
  assertExchange(
    exchange: string,
    type: string,
    options?: Record<string, unknown>
  ): Promise<unknown>;
  assertQueue(queue: string, options?: Record<string, unknown>): Promise<unknown>;
  bindQueue(queue: string, source: string, pattern: string): Promise<unknown>;
  publish(
    exchange: string,
    routingKey: string,
    content: Buffer,
    options?: Record<string, unknown>,
    callback?: (err: unknown, ok?: unknown) => void
  ): boolean;
  get(queue: string, options?: { noAck?: boolean }): Promise<AmqpGetMessage | false>;
  ack(message: AmqpGetMessage, allUpTo?: boolean): void;
  nack(message: AmqpGetMessage, allUpTo?: boolean, requeue?: boolean): void;
  close(): Promise<void>;
}

interface AmqpConnection {
  on(event: string, listener: (...args: unknown[]) => void): this;
  once(event: string, listener: (...args: unknown[]) => void): this;
  createConfirmChannel(): Promise<AmqpConfirmChannel>;
  close(): Promise<void>;
}

interface PooledNodeClient {
  node: string;
  conn: AmqpConnection;
  ch: AmqpConfirmChannel;
  closed: boolean;
}

interface SimState {
  seq: number;
  opCount: number;
  confirmedPublishes: number;
  ackedConsumes: number;
  requeuedConsumes: number;
  dlxRejects: number;
  dlxConsumes: number;
  metaOps: number;
  auditsCompleted: number;
  faultsObserved: boolean;
  oracle: RabbitMqOracle;
  queueOracle: QueueOracle;
  pool: Map<string, PooledNodeClient>;
}

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

async function withTimeout<T>(promise: Promise<T>, timeoutMs: number, label: string): Promise<T> {
  let timer: ReturnType<typeof setTimeout> | undefined;
  try {
    return await Promise.race([
      promise,
      new Promise<never>((_, reject) => {
        timer = setTimeout(() => reject(new Error(`timeout:${label}:${timeoutMs}ms`)), timeoutMs);
      }),
    ]);
  } finally {
    if (timer !== undefined) {
      clearTimeout(timer);
    }
  }
}

function httpUrl(node: string, path: string): string {
  return `http://${node}:${RMQ_HTTP_PORT}${path}`;
}

function amqpUrl(node: string): string {
  return `amqp://${encodeURIComponent(RMQ_USER)}:${encodeURIComponent(RMQ_PASS)}@${node}:${RMQ_AMQP_PORT}/?heartbeat=5&frameMax=131072`;
}

async function mgmtRequest(
  node: string,
  method: "GET" | "PUT" | "POST" | "DELETE",
  path: string,
  body?: unknown,
  timeoutMs = 3500
): Promise<{ status: number; json: unknown; text: string } | null> {
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), timeoutMs);
  try {
    const baseHeaders: Record<string, string> = {
      authorization: AUTH_HEADER,
      accept: "application/json",
    };
    if (body !== undefined) {
      baseHeaders["content-type"] = "application/json";
    }
    const headers =
      method === "DELETE" || method === "PUT" || method === "POST"
        ? noKeepAliveRetryHeaders(baseHeaders)
        : baseHeaders;

    const resp = await fetch(httpUrl(node, path), {
      method,
      headers,
      body: body !== undefined ? JSON.stringify(body) : undefined,
      signal: controller.signal,
    });
    const text = await resp.text();
    let json: unknown = null;
    if (text.length > 0) {
      try {
        json = JSON.parse(text);
      } catch {
        json = null;
      }
    }
    return { status: resp.status, json, text };
  } catch {
    return null;
  } finally {
    clearTimeout(timer);
  }
}

async function fetchClusterNodes(
  node: string
): Promise<Array<{ name: string; running: boolean }> | null> {
  const res = await mgmtRequest(node, "GET", "/api/nodes?disable_stats=true", undefined, 3000);
  if (!res || res.status !== 200 || !Array.isArray(res.json)) {
    return null;
  }
  const out: Array<{ name: string; running: boolean }> = [];
  for (const item of res.json) {
    if (typeof item === "object" && item !== null) {
      const obj = item as Record<string, unknown>;
      if (typeof obj.name === "string") {
        out.push({ name: obj.name, running: Boolean(obj.running) });
      }
    }
  }
  return out;
}

async function fetchQueueSummary(node: string, queue: string): Promise<RawQueueSummary | null> {
  const res = await mgmtRequest(
    node,
    "GET",
    `/api/queues/%2F/${encodeURIComponent(queue)}`,
    undefined,
    3000
  );
  if (!res || res.status !== 200 || typeof res.json !== "object" || res.json === null) {
    return null;
  }
  return res.json as RawQueueSummary;
}

async function fetchKhepriSnapshot(node: string): Promise<CanonicalKhepriSnapshot | null> {
  const [exRes, qRes, bRes] = await Promise.all([
    mgmtRequest(node, "GET", "/api/exchanges/%2F?disable_stats=true", undefined, 3000),
    mgmtRequest(node, "GET", "/api/queues/%2F?disable_stats=true", undefined, 3000),
    mgmtRequest(node, "GET", "/api/bindings/%2F", undefined, 3000),
  ]);
  if (
    !exRes ||
    exRes.status !== 200 ||
    !Array.isArray(exRes.json) ||
    !qRes ||
    qRes.status !== 200 ||
    !Array.isArray(qRes.json) ||
    !bRes ||
    bRes.status !== 200 ||
    !Array.isArray(bRes.json)
  ) {
    return null;
  }
  return canonicalizeKhepriSnapshot({
    exchanges: exRes.json as RawExchangeSummary[],
    queues: qRes.json as RawQueueSummary[],
    bindings: bRes.json as RawBindingSummary[],
  });
}

async function openNodeClient(node: string): Promise<PooledNodeClient> {
  const conn = (await withTimeout(
    amqplib.connect(amqpUrl(node), { timeout: 2500 }) as Promise<AmqpConnection>,
    3000,
    `connect_${node}`
  )) as AmqpConnection;

  const client: PooledNodeClient = {
    node,
    conn,
    ch: undefined as unknown as AmqpConfirmChannel,
    closed: false,
  };

  conn.on("error", () => {
    client.closed = true;
  });
  conn.on("close", () => {
    client.closed = true;
  });

  try {
    const ch = await withTimeout(conn.createConfirmChannel(), 3000, `channel_${node}`);
    ch.on("error", () => {
      client.closed = true;
    });
    ch.on("close", () => {
      client.closed = true;
    });
    client.ch = ch;
    return client;
  } catch (err) {
    client.closed = true;
    await conn.close().catch(() => {});
    throw err;
  }
}

async function closeClient(client: PooledNodeClient | undefined): Promise<void> {
  if (!client) {
    return;
  }
  client.closed = true;
  try {
    if (client.ch) {
      await withTimeout(client.ch.close(), 1000, `close_ch_${client.node}`).catch(() => {});
    }
  } catch {
    // Ignore close errors under fault injection.
  }
  try {
    await withTimeout(client.conn.close(), 1000, `close_conn_${client.node}`).catch(() => {});
  } catch {
    // Ignore close errors under fault injection.
  }
}

async function getNodeClient(state: SimState, node: string): Promise<PooledNodeClient> {
  const existing = state.pool.get(node);
  if (existing && !existing.closed) {
    return existing;
  }
  if (existing) {
    state.pool.delete(node);
    await closeClient(existing);
  }
  const fresh = await openNodeClient(node);
  state.pool.set(node, fresh);
  return fresh;
}

async function dropNodeClient(state: SimState, node: string): Promise<void> {
  const existing = state.pool.get(node);
  state.pool.delete(node);
  await closeClient(existing);
}

async function closeAllPoolClients(state: SimState): Promise<void> {
  const clients = Array.from(state.pool.values());
  state.pool.clear();
  await Promise.all(clients.map((c) => closeClient(c)));
}

async function publishWithConfirm(
  client: PooledNodeClient,
  exchange: string,
  routingKey: string,
  id: string,
  payloadJson: string,
  timeoutMs = 4000
): Promise<"confirmed" | "nacked" | "indeterminate"> {
  if (client.closed) {
    return "indeterminate";
  }
  return await new Promise<"confirmed" | "nacked" | "indeterminate">((resolve) => {
    let settled = false;
    const finish = (outcome: "confirmed" | "nacked" | "indeterminate"): void => {
      if (settled) {
        return;
      }
      settled = true;
      clearTimeout(timer);
      client.ch.removeListener("error", onBreak);
      client.ch.removeListener("close", onBreak);
      resolve(outcome);
    };
    const onBreak = (): void => {
      client.closed = true;
      finish("indeterminate");
    };
    const timer = setTimeout(() => {
      client.closed = true;
      finish("indeterminate");
    }, timeoutMs);

    client.ch.once("error", onBreak);
    client.ch.once("close", onBreak);

    try {
      client.ch.publish(
        exchange,
        routingKey,
        Buffer.from(payloadJson, "utf8"),
        {
          persistent: true,
          contentType: "application/json",
          messageId: id,
        },
        (err: unknown) => {
          if (!err) {
            finish("confirmed");
            return;
          }
          const msg = err instanceof Error ? err.message : String(err);
          if (msg.toLowerCase().includes("nack")) {
            finish("nacked");
            return;
          }
          client.closed = true;
          finish("indeterminate");
        }
      );
    } catch {
      client.closed = true;
      finish("indeterminate");
    }
  });
}

async function bootstrapCluster(): Promise<void> {
  const expectedNames = new Set(RMQ_NODES.map((n) => `rabbit@${n}`));

  // 1. Wait for all 3 nodes to be reachable AND report all 3 nodes running in the same cluster.
  const clusterReady = await sdk.eventuallyWithin(
    "rmq_bootstrap_cluster_formed",
    60_000,
    async () => {
      for (const node of RMQ_NODES) {
        const nodes = await fetchClusterNodes(node);
        if (!nodes) {
          return false;
        }
        const runningNames = new Set(nodes.filter((n) => n.running).map((n) => n.name));
        for (const expected of expectedNames) {
          if (!runningNames.has(expected)) {
            return false;
          }
        }
      }
      return true;
    },
    { pollIntervalMs: 300, signature: "bootstrap_cluster_timeout" }
  );
  if (!clusterReady) {
    throw new Error("RabbitMQ 3-node cluster failed to form during bootstrap");
  }

  // 2. Ensure `khepri_db` feature flag is enabled across the cluster (already default in 4.4,
  //    enabled via HTTP API if running on an earlier 4.x where it starts disabled).
  const checkKhepriEnabled = async (): Promise<boolean> => {
    const res = await mgmtRequest(RMQ_NODES[0]!, "GET", "/api/feature-flags", undefined, 3000);
    if (!res || res.status !== 200 || !Array.isArray(res.json)) {
      return false;
    }
    const flag = (res.json as Array<Record<string, unknown>>).find((f) => f.name === "khepri_db");
    return flag?.state === "enabled";
  };

  if (!(await checkKhepriEnabled())) {
    await mgmtRequest(RMQ_NODES[0]!, "PUT", "/api/feature-flags/khepri_db/enable", {}, 10_000);
  }
  const khepriReady = await sdk.eventuallyWithin(
    "rmq_bootstrap_khepri_enabled",
    20_000,
    checkKhepriEnabled,
    { pollIntervalMs: 250, signature: "bootstrap_khepri_timeout" }
  );
  if (!khepriReady) {
    throw new Error("RabbitMQ khepri_db feature flag did not reach enabled state");
  }
  sdk.reachable("khepri_enabled");

  // 3. Declare exchanges & 3-member Quorum Queues (`qq.main` with at-least-once DLX + `qq.dlq`).
  //    NOTE: RabbitMQ requires `x-overflow: "reject-publish"` for `x-dead-letter-strategy: "at-least-once"`
  //    on Quorum Queues (`reject-publish-dlx` is rejected by `rabbit_quorum_queue:overflow/3`).
  const client = await openNodeClient(RMQ_NODES[0]!);
  try {
    await withTimeout(
      client.ch.assertExchange(MAIN_EXCHANGE, "direct", { durable: true }),
      5000,
      "assert_ex_main"
    );
    await withTimeout(
      client.ch.assertExchange(DLX_EXCHANGE, "direct", { durable: true }),
      5000,
      "assert_dlx_main"
    );
    await withTimeout(
      client.ch.assertQueue(DLQ_QUEUE, {
        durable: true,
        arguments: {
          "x-queue-type": "quorum",
          "x-quorum-initial-group-size": RMQ_NODES.length,
        },
      }),
      5000,
      "assert_qq_dlq"
    );
    await withTimeout(
      client.ch.bindQueue(DLQ_QUEUE, DLX_EXCHANGE, DLX_RK),
      5000,
      "bind_qq_dlq"
    );
    await withTimeout(
      client.ch.assertQueue(MAIN_QUEUE, {
        durable: true,
        arguments: {
          "x-queue-type": "quorum",
          "x-quorum-initial-group-size": RMQ_NODES.length,
          "x-dead-letter-exchange": DLX_EXCHANGE,
          "x-dead-letter-routing-key": DLX_RK,
          "x-dead-letter-strategy": "at-least-once",
          "x-overflow": "reject-publish",
        },
      }),
      5000,
      "assert_qq_main"
    );
    await withTimeout(
      client.ch.bindQueue(MAIN_QUEUE, MAIN_EXCHANGE, MAIN_RK),
      5000,
      "bind_qq_main"
    );
  } finally {
    await closeClient(client);
  }

  // 4. Confirm both Quorum Queues have elected leaders & full 3-node online quorum before snapshot.
  const queuesReady = await sdk.eventuallyWithin(
    "rmq_bootstrap_quorum_queues_ready",
    20_000,
    async () => {
      const [mainQ, dlqQ] = await Promise.all([
        fetchQueueSummary(RMQ_NODES[0]!, MAIN_QUEUE),
        fetchQueueSummary(RMQ_NODES[0]!, DLQ_QUEUE),
      ]);
      return (
        isQuorumQueueHealthyAndQuiescent(mainQ, RMQ_NODES.length) &&
        isQuorumQueueHealthyAndQuiescent(dlqQ, RMQ_NODES.length)
      );
    },
    { pollIntervalMs: 250, signature: "bootstrap_quorum_queues_timeout" }
  );
  if (!queuesReady) {
    throw new Error("Quorum queues failed to elect leaders during bootstrap");
  }
}

async function refreshFaultsObserved(state: SimState): Promise<boolean> {
  if (state.faultsObserved) {
    return true;
  }
  const fs = await sdk.faultState();
  if (!fs.available) {
    return false;
  }
  const anyEver =
    fs.globalEverInjected.length > 0 ||
    Object.values(fs.everInjectedMap).some((kinds) => kinds.length > 0);
  if (anyEver) {
    state.faultsObserved = true;
  }
  return state.faultsObserved;
}

function reportDeliveryViolations(
  obs: ReturnType<RabbitMqOracle["observeDelivery"]>,
  queue: QueueName
): void {
  if (obs.ok) {
    sdk.always("rmq_payload_integrity", true);
    sdk.always("rmq_no_phantom_messages", true);
    if (queue === DLQ_QUEUE) {
      sdk.always("rmq_no_unexpected_dlx", true);
    }
    if (obs.isDuplicate) {
      sdk.sometimes("redelivery_observed", true);
    }
    if (obs.resolvedIndeterminatePublish) {
      sdk.reachable("indeterminate_publish_observed");
    }
    return;
  }
  for (const v of obs.violations) {
    sdk.always(v.id, false, v.detail, { signature: v.signature });
  }
}

async function runPublishConfirmed(
  ctx: { drawChoice<T>(items: readonly T[]): T; drawString(opts?: { minLength?: number; maxLength?: number }): string },
  state: SimState
): Promise<void> {
  const node = ctx.drawChoice(RMQ_NODES);
  state.seq += 1;
  const seq = state.seq;
  const id = `m-${seq}`;
  const body = ctx.drawString({ minLength: 4, maxLength: 64 }) || `msg-${seq}`;
  const { json } = state.oracle.beginPublish(id, seq, body);

  let client: PooledNodeClient;
  try {
    client = await getNodeClient(state, node);
  } catch {
    state.queueOracle.recordProduce({ partition: MAIN_QUEUE, id, outcome: "indeterminate" });
    return;
  }

  const outcome = await publishWithConfirm(client, MAIN_EXCHANGE, MAIN_RK, id, json);
  if (outcome === "confirmed") {
    state.oracle.confirmPublish(id);
    state.queueOracle.recordProduce({ partition: MAIN_QUEUE, id, outcome: "acked" });
    state.confirmedPublishes += 1;
    sdk.reachable("publish_confirmed");
    sdk.maximize("confirmed_publishes", state.confirmedPublishes);
    if (await refreshFaultsObserved(state)) {
      sdk.reachable("post_fault_publish");
    }
  } else if (outcome === "nacked") {
    state.oracle.markPublishNacked(id);
    state.queueOracle.recordProduce({ partition: MAIN_QUEUE, id, outcome: "failed" });
    sdk.explore("publish_outcome", "nacked");
  } else {
    state.queueOracle.recordProduce({ partition: MAIN_QUEUE, id, outcome: "indeterminate" });
    sdk.explore("publish_outcome", "indeterminate");
    await dropNodeClient(state, node);
  }
}

async function runConsumeOp(
  ctx: { drawChoice<T>(items: readonly T[]): T },
  state: SimState,
  mode: "ack" | "nack_requeue" | "reject_dlx" | "dlq_ack"
): Promise<void> {
  const node = ctx.drawChoice(RMQ_NODES);
  const targetQueue: QueueName = mode === "dlq_ack" ? DLQ_QUEUE : MAIN_QUEUE;

  let client: PooledNodeClient;
  try {
    client = await getNodeClient(state, node);
  } catch {
    return;
  }

  let msg: AmqpGetMessage | false;
  try {
    msg = await withTimeout(
      client.ch.get(targetQueue, { noAck: false }),
      3500,
      `get_${targetQueue}_${node}`
    );
  } catch {
    await dropNodeClient(state, node);
    return;
  }

  if (!msg) {
    return;
  }

  const rawBody = msg.content.toString("utf8");
  const obs = state.oracle.observeDelivery(targetQueue, rawBody);
  reportDeliveryViolations(obs, targetQueue);

  if (obs.id !== null) {
    state.queueOracle.recordConsume({ partition: targetQueue, id: obs.id });
    if (targetQueue === DLQ_QUEUE) {
      state.queueOracle.recordConsume({ partition: MAIN_QUEUE, id: obs.id });
    }
  }

  try {
    if (mode === "ack") {
      if (obs.id !== null) {
        state.oracle.beginAckMain(obs.id);
      }
      client.ch.ack(msg, false);
      state.ackedConsumes += 1;
      sdk.reachable("consume_acked");
      sdk.maximize("acked_consumes", state.ackedConsumes);
    } else if (mode === "nack_requeue") {
      client.ch.nack(msg, false, true);
      state.requeuedConsumes += 1;
      sdk.reachable("consume_requeued");
    } else if (mode === "reject_dlx") {
      if (obs.id !== null) {
        state.oracle.beginRejectToDlx(obs.id);
      }
      client.ch.nack(msg, false, false);
      state.dlxRejects += 1;
      sdk.reachable("consume_rejected_to_dlx");
    } else {
      if (obs.id !== null) {
        state.oracle.beginAckDlx(obs.id);
      }
      client.ch.ack(msg, false);
      state.dlxConsumes += 1;
      sdk.reachable("dlx_received");
      sdk.maximize("dlx_received_count", state.dlxConsumes);
    }
  } catch {
    await dropNodeClient(state, node);
  }
}

async function runKhepriMetaChurn(
  ctx: { drawChoice<T>(items: readonly T[]): T },
  state: SimState
): Promise<void> {
  const node = ctx.drawChoice(RMQ_NODES);
  const action = ctx.drawChoice([
    "put_exchange",
    "delete_exchange",
    "put_queue",
    "delete_queue",
    "bind_queue",
  ] as const);

  if (action === "put_exchange") {
    const ex = ctx.drawChoice(TRANSIENT_EXCHANGES);
    state.oracle.beginMetaCreate("exchange", ex.name);
    const res = await mgmtRequest(
      node,
      "PUT",
      `/api/exchanges/%2F/${encodeURIComponent(ex.name)}`,
      { type: ex.type, durable: true, auto_delete: false, internal: false, arguments: {} },
      4000
    );
    if (res && (res.status === 201 || res.status === 204)) {
      state.oracle.confirmMetaCreate("exchange", ex.name);
      state.metaOps += 1;
      sdk.reachable("khepri_meta_op");
      sdk.explore("khepri_meta_action", "put_exchange");
    }
    return;
  }

  if (action === "delete_exchange") {
    const ex = ctx.drawChoice(TRANSIENT_EXCHANGES);
    state.oracle.beginMetaDelete("exchange", ex.name);
    const res = await mgmtRequest(
      node,
      "DELETE",
      `/api/exchanges/%2F/${encodeURIComponent(ex.name)}`,
      undefined,
      4000
    );
    if (res && res.status === 204) {
      state.oracle.confirmMetaDelete("exchange", ex.name);
      state.metaOps += 1;
      sdk.reachable("khepri_meta_op");
      sdk.explore("khepri_meta_action", "delete_exchange");
    } else if (res && res.status === 404) {
      state.oracle.markMetaDelete404("exchange", ex.name);
    }
    return;
  }

  if (action === "put_queue") {
    const name = ctx.drawChoice(TRANSIENT_QUEUES);
    state.oracle.beginMetaCreate("queue", name);
    const res = await mgmtRequest(
      node,
      "PUT",
      `/api/queues/%2F/${encodeURIComponent(name)}`,
      {
        durable: true,
        auto_delete: false,
        arguments: {
          "x-queue-type": "quorum",
          "x-quorum-initial-group-size": RMQ_NODES.length,
        },
      },
      5000
    );
    if (res && (res.status === 201 || res.status === 204)) {
      state.oracle.confirmMetaCreate("queue", name);
      state.metaOps += 1;
      sdk.reachable("khepri_meta_op");
      sdk.explore("khepri_meta_action", "put_queue");
    }
    return;
  }

  if (action === "delete_queue") {
    const name = ctx.drawChoice(TRANSIENT_QUEUES);
    state.oracle.beginMetaDelete("queue", name);
    const res = await mgmtRequest(
      node,
      "DELETE",
      `/api/queues/%2F/${encodeURIComponent(name)}`,
      undefined,
      5000
    );
    if (res && res.status === 204) {
      state.oracle.confirmMetaDelete("queue", name);
      state.metaOps += 1;
      sdk.reachable("khepri_meta_op");
      sdk.explore("khepri_meta_action", "delete_queue");
    } else if (res && res.status === 404) {
      state.oracle.markMetaDelete404("queue", name);
    }
    return;
  }

  // bind_queue: bind an active transient exchange to an active transient queue (exercises Khepri binding tree).
  const ex = ctx.drawChoice(TRANSIENT_EXCHANGES);
  const qName = ctx.drawChoice(TRANSIENT_QUEUES);
  const rk = ctx.drawChoice(TRANSIENT_RKS);
  if (
    state.oracle.metaStateOf("exchange", ex.name) !== "active" ||
    state.oracle.metaStateOf("queue", qName) !== "active"
  ) {
    return;
  }
  const res = await mgmtRequest(
    node,
    "POST",
    `/api/bindings/%2F/e/${encodeURIComponent(ex.name)}/q/${encodeURIComponent(qName)}`,
    { routing_key: rk, arguments: {} },
    4000
  );
  if (res && (res.status === 201 || res.status === 204)) {
    state.metaOps += 1;
    sdk.reachable("khepri_meta_op");
    sdk.explore("khepri_meta_action", "bind_queue");
  }
}

async function waitForQuiescentCluster(
  timeoutMs: number
): Promise<{ reachableNodes: string[]; quorumReady: boolean }> {
  const deadline = performance.now() + timeoutMs;
  const expectedNames = new Set(RMQ_NODES.map((n) => `rabbit@${n}`));
  let lastReachable: string[] = [];

  while (performance.now() < deadline) {
    const reachableNodes: string[] = [];
    let allSeeCluster = true;

    for (const node of RMQ_NODES) {
      const nodes = await fetchClusterNodes(node);
      if (!nodes) {
        allSeeCluster = false;
        continue;
      }
      reachableNodes.push(node);
      const runningNames = new Set(nodes.filter((n) => n.running).map((n) => n.name));
      for (const expected of expectedNames) {
        if (!runningNames.has(expected)) {
          allSeeCluster = false;
        }
      }
    }
    lastReachable = reachableNodes;

    if (reachableNodes.length === RMQ_NODES.length && allSeeCluster) {
      const leaderCheck = await mgmtRequest(
        RMQ_NODES[0]!,
        "GET",
        "/api/health/checks/quorum-queues-without-elected-leaders/all-vhosts/",
        undefined,
        3000
      );
      const [mainQ, dlqQ] = await Promise.all([
        fetchQueueSummary(RMQ_NODES[0]!, MAIN_QUEUE),
        fetchQueueSummary(RMQ_NODES[0]!, DLQ_QUEUE),
      ]);
      if (
        leaderCheck?.status === 200 &&
        isQuorumQueueHealthyAndQuiescent(mainQ, 2) &&
        isQuorumQueueHealthyAndQuiescent(dlqQ, 2)
      ) {
        return { reachableNodes, quorumReady: true };
      }
    }
    await sleep(250);
  }

  return { reachableNodes: lastReachable, quorumReady: false };
}

async function drainQueueOnClient(
  client: PooledNodeClient,
  queue: QueueName,
  state: SimState,
  seenIds: Set<string>
): Promise<boolean> {
  // Bound per-audit drain iterations so pathological duplicate loops cannot hang forever.
  for (let i = 0; i < 2000; i += 1) {
    let msg: AmqpGetMessage | false;
    try {
      msg = await withTimeout(client.ch.get(queue, { noAck: false }), 3500, `drain_${queue}`);
    } catch {
      return false;
    }
    if (!msg) {
      return true;
    }
    const rawBody = msg.content.toString("utf8");
    const obs = state.oracle.observeDelivery(queue, rawBody);
    reportDeliveryViolations(obs, queue);
    if (obs.id !== null) {
      seenIds.add(obs.id);
      state.queueOracle.recordConsume({ partition: queue, id: obs.id });
      if (queue === DLQ_QUEUE) {
        state.queueOracle.recordConsume({ partition: MAIN_QUEUE, id: obs.id });
        state.oracle.beginAckDlx(obs.id);
      } else {
        state.oracle.beginAckMain(obs.id);
      }
    }
    try {
      client.ch.ack(msg, false);
    } catch {
      return false;
    }
  }
  return false;
}

async function runAuditAfterHeal(state: SimState): Promise<void> {
  const faultsSeen = await refreshFaultsObserved(state);

  await sdk.afterHealInvariant(
    "rmq_post_heal_audit",
    async () => {
      // Close all active workload AMQP channels so RabbitMQ immediately requeues any
      // lingering unacknowledged messages before we inspect quorum queues.
      await closeAllPoolClients(state);

      const { reachableNodes, quorumReady } = await waitForQuiescentCluster(12_000);

      // 1. Khepri metadata convergence across all 3 nodes (Queues + Exchanges + Bindings).
      const snapshotsByNode = new Map<string, CanonicalKhepriSnapshot>();
      const conv = await checkConvergence(
        RMQ_NODES.map((node) => ({
          replica: node,
          probe: async () => {
            const snap = await fetchKhepriSnapshot(node);
            if (snap) {
              snapshotsByNode.set(node, snap);
            }
            return snap;
          },
        })),
        { minAvailable: RMQ_NODES.length, timeoutMs: 8000, pollMs: 250 },
        sdk,
        "rmq_khepri_metadata_converged"
      );

      const convergedSnapshot =
        conv.converged && conv.respondedReplicas.length > 0
          ? (snapshotsByNode.get(conv.respondedReplicas[0]!) ?? null)
          : null;

      const metaVerdict = state.oracle.evaluateConvergedMetadata({
        reachableNodes: conv.respondedReplicas,
        expectedNodeCount: RMQ_NODES.length,
        converged: conv.converged,
        snapshot: convergedSnapshot,
        coreExchanges: CORE_EXCHANGES,
        coreQueues: CORE_QUEUES,
      });
      if (!metaVerdict.inconclusive) {
        if (metaVerdict.ok) {
          sdk.always("rmq_khepri_core_metadata", true);
          sdk.always("rmq_khepri_metadata_durable", true);
        } else {
          for (const v of metaVerdict.violations) {
            sdk.always(v.id, false, v.detail, { signature: v.signature });
          }
        }
      }

      // 2. Drain qq.main & qq.dlq and verify confirmed durability + at-least-once DLX completeness.
      const checkpoint = state.oracle.captureAuditCheckpoint();
      const drainedMainIds = new Set<string>();
      const drainedDlxIds = new Set<string>();
      let drainComplete = false;

      if (reachableNodes.length === RMQ_NODES.length && quorumReady) {
        let drainClient: PooledNodeClient | undefined;
        for (const node of RMQ_NODES) {
          try {
            drainClient = await openNodeClient(node);
            break;
          } catch {
            // Try next healthy cluster node.
          }
        }
        try {
          if (drainClient) {
            const mainOk = await drainQueueOnClient(drainClient, MAIN_QUEUE, state, drainedMainIds);
            const dlqOk = mainOk
              ? await drainQueueOnClient(drainClient, DLQ_QUEUE, state, drainedDlxIds)
              : false;
            drainComplete = mainOk && dlqOk;

            // If any rejected-to-DLX messages are still in flight inside `rabbit_fifo_dlx_worker`,
            // give the quiescent cluster a short grace window to flush them into `qq.dlq`.
            if (drainComplete && checkpoint.expectedDlxIds.length > 0) {
              const dlxDeadline = performance.now() + 4000;
              while (
                performance.now() < dlxDeadline &&
                checkpoint.expectedDlxIds.some(
                  (id) => !drainedMainIds.has(id) && !drainedDlxIds.has(id)
                )
              ) {
                await sleep(150);
                const retryMain = await drainQueueOnClient(
                  drainClient,
                  MAIN_QUEUE,
                  state,
                  drainedMainIds
                );
                const retryDlq = retryMain
                  ? await drainQueueOnClient(drainClient, DLQ_QUEUE, state, drainedDlxIds)
                  : false;
                if (!retryMain || !retryDlq) {
                  drainComplete = false;
                  break;
                }
              }
            }

            // Confirm queues report 0 ready & 0 unacked after drain before evaluating loss.
            if (drainComplete) {
              const [mainPost, dlqPost] = await Promise.all([
                fetchQueueSummary(RMQ_NODES[0]!, MAIN_QUEUE),
                fetchQueueSummary(RMQ_NODES[0]!, DLQ_QUEUE),
              ]);
              if (
                !mainPost ||
                !dlqPost ||
                (mainPost.messages_ready ?? 0) > 0 ||
                (mainPost.messages_unacknowledged ?? 0) > 0 ||
                (dlqPost.messages_ready ?? 0) > 0 ||
                (dlqPost.messages_unacknowledged ?? 0) > 0
              ) {
                const sweepMain = await drainQueueOnClient(
                  drainClient,
                  MAIN_QUEUE,
                  state,
                  drainedMainIds
                );
                const sweepDlq = sweepMain
                  ? await drainQueueOnClient(drainClient, DLQ_QUEUE, state, drainedDlxIds)
                  : false;
                drainComplete = sweepMain && sweepDlq;
              }
            }
          }
        } catch {
          drainComplete = false;
        } finally {
          await closeClient(drainClient);
        }
      }

      const drainVerdict = state.oracle.evaluateAfterHealDrain({
        reachableNodes,
        expectedNodeCount: RMQ_NODES.length,
        quorumReady,
        drainComplete,
        drainedMainIds,
        drainedDlxIds,
        checkpoint,
      });

      if (drainVerdict.inconclusive) {
        // Rule 2: postpone durability verdict when nodes/quorum/drain weren't complete.
        return true;
      }

      if (drainVerdict.ok) {
        sdk.always("rmq_confirmed_message_durable", true);
        sdk.always("rmq_dlx_at_least_once", true);
      } else {
        for (const v of drainVerdict.violations) {
          sdk.always(v.id, false, v.detail, { signature: v.signature });
        }
      }

      // Cross-check full produce/consume history with SDK QueueOracle completeness check.
      state.queueOracle.check(
        {
          deliveryMode: "at_least_once",
          checkCompleteness: true,
          checkFifo: false,
        },
        sdk
      );

      if (conv.converged && metaVerdict.ok && drainVerdict.ok) {
        state.auditsCompleted += 1;
        sdk.maximize("post_heal_audits", state.auditsCompleted);
        if (faultsSeen || (await refreshFaultsObserved(state))) {
          sdk.reachable("post_heal_verified");
        }
      }

      return true;
    },
    { heal: true, settleMs: 600 }
  );
}

async function main(): Promise<void> {
  // Warm up libhegel (if SAVESCUM_WORKLOAD_ENGINE=libhegel) before setup_complete snapshot.
  const prepared = await sdk.prepareWorkload({ defaultEngine: "swarm" });

  await bootstrapCluster();
  sdk.setupComplete();
  sdk.reachable("setup_complete");
  await sdk.flush();

  // Persist oracle, QueueOracle, sequence counter, and connection pool across episodes so
  // multi-episode `libhegel` runs never lose track of previously published message IDs.
  const sharedState: SimState = {
    seq: 0,
    opCount: 0,
    confirmedPublishes: 0,
    ackedConsumes: 0,
    requeuedConsumes: 0,
    dlxRejects: 0,
    dlxConsumes: 0,
    metaOps: 0,
    auditsCompleted: 0,
    faultsObserved: false,
    oracle: new RabbitMqOracle(),
    queueOracle: new QueueOracle(),
    pool: new Map(),
  };

  await sdk.runWorkload<SimState>({
    prepared,
    initialState: () => sharedState,
    rules: {
      publish_confirmed: {
        weight: 6,
        probability: 1.0,
        apply: async (ctx, state) => {
          state.opCount += 1;
          await runPublishConfirmed(ctx, state);
        },
      },
      consume_ack: {
        weight: 3,
        probability: 0.9,
        when: (state) => state.confirmedPublishes > 0,
        apply: async (ctx, state) => {
          state.opCount += 1;
          await runConsumeOp(ctx, state, "ack");
        },
      },
      consume_nack_requeue: {
        weight: 2,
        probability: 0.85,
        when: (state) => state.confirmedPublishes > 0,
        apply: async (ctx, state) => {
          state.opCount += 1;
          await runConsumeOp(ctx, state, "nack_requeue");
        },
      },
      consume_reject_dlx: {
        weight: 2,
        probability: 0.85,
        when: (state) => state.confirmedPublishes > 0,
        apply: async (ctx, state) => {
          state.opCount += 1;
          await runConsumeOp(ctx, state, "reject_dlx");
        },
      },
      consume_dlq_ack: {
        weight: 2,
        probability: 0.85,
        when: (state) => state.dlxRejects > 0,
        apply: async (ctx, state) => {
          state.opCount += 1;
          await runConsumeOp(ctx, state, "dlq_ack");
        },
      },
      khepri_meta_churn: {
        weight: 3,
        probability: 0.9,
        apply: async (ctx, state) => {
          state.opCount += 1;
          await runKhepriMetaChurn(ctx, state);
        },
      },
      audit_after_heal: {
        weight: 1,
        probability: 1.0,
        when: (state) => state.opCount >= 12,
        apply: async (_ctx, state) => {
          state.opCount = 0;
          await runAuditAfterHeal(state);
        },
      },
    },
  });
}

await main();

import { createHash } from "node:crypto";

export const CORE_EXCHANGES = ["ex.main", "dlx.main"] as const;
export const CORE_QUEUES = ["qq.main", "qq.dlq"] as const;

export type QueueName = (typeof CORE_QUEUES)[number];
export type PublishState = "indeterminate" | "confirmed" | "nacked";
export type AckState = "none" | "ack_sent";
export type DlxState = "none" | "reject_sent";
export type MetadataEntityKind = "exchange" | "queue";
export type MetadataLifecycleState =
  | "absent"
  | "active"
  | "indeterminate_create"
  | "indeterminate_delete"
  | "deleted";

export interface SimMessagePayload {
  id: string;
  seq: number;
  body: string;
  sha256: string;
}

export interface TrackedMessage {
  readonly id: string;
  readonly seq: number;
  readonly body: string;
  readonly sha256: string;
  publishState: PublishState;
  mainAckState: AckState;
  dlxState: DlxState;
  dlqAckState: AckState;
  mainDeliveryCount: number;
  dlqDeliveryCount: number;
  observedInDlx: boolean;
}

export interface OracleViolation {
  id: string;
  signature: string;
  detail: Record<string, unknown>;
}

export interface DeliveryObservation {
  ok: boolean;
  id: string | null;
  isDuplicate: boolean;
  resolvedIndeterminatePublish: boolean;
  violations: OracleViolation[];
}

export interface AuditCheckpoint {
  readonly expectedMainIds: readonly string[];
  readonly expectedDlxIds: readonly string[];
}

export interface AfterHealDrainInput {
  reachableNodes: readonly string[];
  expectedNodeCount: number;
  quorumReady: boolean;
  drainComplete: boolean;
  drainedMainIds: ReadonlySet<string>;
  drainedDlxIds: ReadonlySet<string>;
  /** Optional pre-drain snapshot captured before drain acks mutate oracle state. */
  checkpoint?: AuditCheckpoint;
}

export interface AfterHealDrainVerdict {
  ok: boolean;
  inconclusive: boolean;
  reason: string;
  checkedMainCount: number;
  checkedDlxCount: number;
  violations: OracleViolation[];
}

export interface RawExchangeSummary {
  name: string;
  vhost: string;
  type: string;
  durable: boolean;
  auto_delete: boolean;
  internal?: boolean;
  arguments?: Record<string, unknown>;
}

export interface RawQueueSummary {
  name: string;
  vhost: string;
  type?: string;
  durable: boolean;
  auto_delete: boolean;
  arguments?: Record<string, unknown>;
  state?: string;
  leader?: string;
  online?: readonly string[];
  members?: readonly string[];
  messages_ready?: number;
  messages_unacknowledged?: number;
}

export interface RawBindingSummary {
  source: string;
  vhost: string;
  destination: string;
  destination_type: string;
  routing_key: string;
  arguments?: Record<string, unknown>;
}

export interface RawKhepriSnapshot {
  exchanges: readonly RawExchangeSummary[];
  queues: readonly RawQueueSummary[];
  bindings: readonly RawBindingSummary[];
}

export interface CanonicalKhepriSnapshot {
  exchanges: ReadonlyArray<{
    name: string;
    vhost: string;
    type: string;
    durable: boolean;
    auto_delete: boolean;
    internal: boolean;
    arguments: Record<string, unknown>;
  }>;
  queues: ReadonlyArray<{
    name: string;
    vhost: string;
    type: string;
    durable: boolean;
    auto_delete: boolean;
    arguments: Record<string, unknown>;
  }>;
  bindings: ReadonlyArray<{
    source: string;
    vhost: string;
    destination: string;
    destination_type: string;
    routing_key: string;
    arguments: Record<string, unknown>;
  }>;
}

export interface ConvergedMetadataInput {
  reachableNodes: readonly string[];
  expectedNodeCount: number;
  converged: boolean;
  snapshot: CanonicalKhepriSnapshot | null;
  coreExchanges?: readonly string[];
  coreQueues?: readonly string[];
}

export interface MetadataAuditVerdict {
  ok: boolean;
  inconclusive: boolean;
  reason: string;
  checkedTrackedCount: number;
  resolvedIndeterminateCount: number;
  violations: OracleViolation[];
}

export function computePayloadSha256(id: string, seq: number, body: string): string {
  return createHash("sha256").update(`${id}:${seq}:${body}`).digest("hex");
}

export function encodeSimPayload(
  id: string,
  seq: number,
  body: string
): { json: string; sha256: string } {
  const sha256 = computePayloadSha256(id, seq, body);
  const payload: SimMessagePayload = { id, seq, body, sha256 };
  return { json: JSON.stringify(payload), sha256 };
}

export function parseSimPayload(
  raw: string
): { ok: true; payload: SimMessagePayload } | { ok: false; reason: string } {
  let parsed: unknown;
  try {
    parsed = JSON.parse(raw);
  } catch (err) {
    return {
      ok: false,
      reason: `invalid_json:${err instanceof Error ? err.message : String(err)}`,
    };
  }
  if (typeof parsed !== "object" || parsed === null || Array.isArray(parsed)) {
    return { ok: false, reason: "payload_not_object" };
  }
  const obj = parsed as Record<string, unknown>;
  if (
    typeof obj.id !== "string" ||
    obj.id.length === 0 ||
    typeof obj.seq !== "number" ||
    !Number.isInteger(obj.seq) ||
    typeof obj.body !== "string" ||
    typeof obj.sha256 !== "string"
  ) {
    return { ok: false, reason: "payload_schema_mismatch" };
  }
  const expected = computePayloadSha256(obj.id, obj.seq, obj.body);
  if (obj.sha256 !== expected) {
    return {
      ok: false,
      reason: `sha256_mismatch:expected=${expected.slice(0, 12)},actual=${obj.sha256.slice(0, 12)}`,
    };
  }
  return {
    ok: true,
    payload: {
      id: obj.id,
      seq: obj.seq,
      body: obj.body,
      sha256: obj.sha256,
    },
  };
}

function sortPlainRecord(rec: Record<string, unknown> | undefined): Record<string, unknown> {
  if (!rec || typeof rec !== "object" || Array.isArray(rec)) {
    return {};
  }
  const out: Record<string, unknown> = {};
  for (const key of Object.keys(rec).sort()) {
    const val = rec[key];
    if (val !== undefined) {
      out[key] =
        typeof val === "object" && val !== null && !Array.isArray(val)
          ? sortPlainRecord(val as Record<string, unknown>)
          : val;
    }
  }
  return out;
}

/**
 * Extracts deterministic Khepri metadata fields from RabbitMQ Management HTTP API payloads,
 * stripping volatile local counters (`messages`, `memory`, `leader`, `online`, `idle_since`)
 * so `checkConvergence` compares pure replicated cluster metadata across all 3 nodes.
 */
export function canonicalizeKhepriSnapshot(input: RawKhepriSnapshot): CanonicalKhepriSnapshot {
  const exchanges = input.exchanges
    .map((e) => ({
      name: e.name,
      vhost: e.vhost,
      type: e.type,
      durable: Boolean(e.durable),
      auto_delete: Boolean(e.auto_delete),
      internal: Boolean(e.internal),
      arguments: sortPlainRecord(e.arguments),
    }))
    .sort((a, b) =>
      a.vhost !== b.vhost ? (a.vhost < b.vhost ? -1 : 1) : a.name < b.name ? -1 : a.name > b.name ? 1 : 0
    );

  const queues = input.queues
    .map((q) => ({
      name: q.name,
      vhost: q.vhost,
      type: q.type ?? (typeof q.arguments?.["x-queue-type"] === "string" ? q.arguments["x-queue-type"] : "classic"),
      durable: Boolean(q.durable),
      auto_delete: Boolean(q.auto_delete),
      arguments: sortPlainRecord(q.arguments),
    }))
    .sort((a, b) =>
      a.vhost !== b.vhost ? (a.vhost < b.vhost ? -1 : 1) : a.name < b.name ? -1 : a.name > b.name ? 1 : 0
    );

  const bindings = input.bindings
    .map((b) => ({
      source: b.source,
      vhost: b.vhost,
      destination: b.destination,
      destination_type: b.destination_type,
      routing_key: b.routing_key,
      arguments: sortPlainRecord(b.arguments),
    }))
    .sort((a, b) => {
      const ak = `${a.vhost}\0${a.source}\0${a.destination_type}\0${a.destination}\0${a.routing_key}\0${JSON.stringify(a.arguments)}`;
      const bk = `${b.vhost}\0${b.source}\0${b.destination_type}\0${b.destination}\0${b.routing_key}\0${JSON.stringify(b.arguments)}`;
      return ak < bk ? -1 : ak > bk ? 1 : 0;
    });

  return { exchanges, queues, bindings };
}

export function isQuorumQueueHealthyAndQuiescent(
  summary: RawQueueSummary | null | undefined,
  minOnlineMembers = 2
): boolean {
  if (!summary) {
    return false;
  }
  const hasLeader = typeof summary.leader === "string" && summary.leader.length > 0;
  const onlineCount = Array.isArray(summary.online) ? summary.online.length : 0;
  const unacked = summary.messages_unacknowledged ?? 0;
  const stateOk = summary.state === undefined || summary.state === "running";
  return stateOk && hasLeader && onlineCount >= minOnlineMembers && unacked === 0;
}

export function metadataKey(kind: MetadataEntityKind, name: string): string {
  return `${kind}:${name}`;
}

/**
 * Pure simulation oracle for RabbitMQ 4.x Quorum Queues + at-least-once DLX + Khepri metadata.
 *
 * Follows `docs/driver-oracles.md`:
 * - Rule 1: Ambiguous publishes, async AMQP acks/rejects, and HTTP metadata mutations live in
 *   indeterminate states until resolved by a subsequent delivery or converged snapshot.
 * - Rule 2: Unreachable nodes, non-quorum queues, or incomplete drains return `inconclusive: true`.
 * - Rule 6: Local follower 404s during active faults stay indeterminate and are reconciled only
 *   after all 3 nodes converge on Khepri metadata.
 */
export class RabbitMqOracle {
  private readonly messages = new Map<string, TrackedMessage>();
  private readonly metadata = new Map<string, MetadataLifecycleState>();

  beginPublish(id: string, seq: number, body: string): { json: string; sha256: string } {
    const encoded = encodeSimPayload(id, seq, body);
    this.messages.set(id, {
      id,
      seq,
      body,
      sha256: encoded.sha256,
      publishState: "indeterminate",
      mainAckState: "none",
      dlxState: "none",
      dlqAckState: "none",
      mainDeliveryCount: 0,
      dlqDeliveryCount: 0,
      observedInDlx: false,
    });
    return encoded;
  }

  confirmPublish(id: string): void {
    const entry = this.messages.get(id);
    if (!entry) {
      return;
    }
    entry.publishState = "confirmed";
  }

  markPublishNacked(id: string): void {
    const entry = this.messages.get(id);
    if (!entry || entry.publishState === "confirmed") {
      return;
    }
    entry.publishState = "nacked";
  }

  observeDelivery(queue: QueueName, rawBody: string): DeliveryObservation {
    const violations: OracleViolation[] = [];
    const parsed = parseSimPayload(rawBody);
    if (!parsed.ok) {
      violations.push({
        id: "rmq_payload_integrity",
        signature: "payload_corrupted",
        detail: {
          queue,
          reason: parsed.reason,
          preview: rawBody.slice(0, 120),
        },
      });
      return {
        ok: false,
        id: null,
        isDuplicate: false,
        resolvedIndeterminatePublish: false,
        violations,
      };
    }

    const { payload } = parsed;
    const tracked = this.messages.get(payload.id);
    if (!tracked) {
      violations.push({
        id: "rmq_no_phantom_messages",
        signature: "phantom_message",
        detail: { queue, id: payload.id, seq: payload.seq },
      });
      return {
        ok: false,
        id: payload.id,
        isDuplicate: false,
        resolvedIndeterminatePublish: false,
        violations,
      };
    }

    if (
      tracked.seq !== payload.seq ||
      tracked.body !== payload.body ||
      tracked.sha256 !== payload.sha256
    ) {
      violations.push({
        id: "rmq_payload_integrity",
        signature: "payload_corrupted",
        detail: {
          queue,
          id: payload.id,
          expectedSeq: tracked.seq,
          actualSeq: payload.seq,
          expectedSha: tracked.sha256.slice(0, 12),
          actualSha: payload.sha256.slice(0, 12),
        },
      });
    }

    // Rule 1 resolution: observing an indeterminate publish delivered by a Quorum Queue
    // proves the broker committed it to Raft.
    let resolvedIndeterminatePublish = false;
    if (tracked.publishState === "indeterminate") {
      tracked.publishState = "confirmed";
      resolvedIndeterminatePublish = true;
    }

    let isDuplicate = false;
    if (queue === "qq.dlq") {
      if (tracked.dlxState === "none") {
        violations.push({
          id: "rmq_no_unexpected_dlx",
          signature: "unexpected_dlx_delivery",
          detail: { queue, id: payload.id, seq: payload.seq },
        });
      }
      tracked.dlqDeliveryCount += 1;
      tracked.observedInDlx = true;
      isDuplicate = tracked.dlqDeliveryCount > 1;
    } else {
      tracked.mainDeliveryCount += 1;
      isDuplicate = tracked.mainDeliveryCount > 1;
    }

    return {
      ok: violations.length === 0,
      id: payload.id,
      isDuplicate,
      resolvedIndeterminatePublish,
      violations,
    };
  }

  beginAckMain(id: string): void {
    const entry = this.messages.get(id);
    if (entry) {
      entry.mainAckState = "ack_sent";
    }
  }

  beginRejectToDlx(id: string): void {
    const entry = this.messages.get(id);
    if (entry) {
      entry.dlxState = "reject_sent";
    }
  }

  beginAckDlx(id: string): void {
    const entry = this.messages.get(id);
    if (entry) {
      entry.dlqAckState = "ack_sent";
    }
  }

  getMessage(id: string): Readonly<TrackedMessage> | undefined {
    return this.messages.get(id);
  }

  expectedMainIds(): string[] {
    const out: string[] = [];
    for (const msg of this.messages.values()) {
      if (
        msg.publishState === "confirmed" &&
        msg.mainAckState === "none" &&
        msg.dlxState === "none"
      ) {
        out.push(msg.id);
      }
    }
    return out;
  }

  expectedPendingDlxIds(): string[] {
    const out: string[] = [];
    for (const msg of this.messages.values()) {
      if (
        msg.publishState === "confirmed" &&
        msg.mainAckState === "none" &&
        msg.dlxState === "reject_sent" &&
        msg.dlqAckState === "none"
      ) {
        out.push(msg.id);
      }
    }
    return out;
  }

  counts(): {
    total: number;
    confirmed: number;
    indeterminate: number;
    nacked: number;
    expectedMain: number;
    expectedPendingDlx: number;
  } {
    let confirmed = 0;
    let indeterminate = 0;
    let nacked = 0;
    let expectedMain = 0;
    let expectedPendingDlx = 0;
    for (const msg of this.messages.values()) {
      if (msg.publishState === "confirmed") {
        confirmed += 1;
        if (msg.mainAckState === "none" && msg.dlxState === "none") {
          expectedMain += 1;
        } else if (
          msg.mainAckState === "none" &&
          msg.dlxState === "reject_sent" &&
          msg.dlqAckState === "none"
        ) {
          expectedPendingDlx += 1;
        }
      } else if (msg.publishState === "indeterminate") {
        indeterminate += 1;
      } else {
        nacked += 1;
      }
    }
    return {
      total: this.messages.size,
      confirmed,
      indeterminate,
      nacked,
      expectedMain,
      expectedPendingDlx,
    };
  }

  captureAuditCheckpoint(): AuditCheckpoint {
    return {
      expectedMainIds: this.expectedMainIds(),
      expectedDlxIds: this.expectedPendingDlxIds(),
    };
  }

  evaluateAfterHealDrain(input: AfterHealDrainInput): AfterHealDrainVerdict {
    if (input.reachableNodes.length < input.expectedNodeCount) {
      return {
        ok: true,
        inconclusive: true,
        reason: `only ${input.reachableNodes.length}/${input.expectedNodeCount} nodes reachable; postponing drain audit`,
        checkedMainCount: 0,
        checkedDlxCount: 0,
        violations: [],
      };
    }
    if (!input.quorumReady) {
      return {
        ok: true,
        inconclusive: true,
        reason: "quorum queues not yet healthy/quiescent; postponing drain audit",
        checkedMainCount: 0,
        checkedDlxCount: 0,
        violations: [],
      };
    }
    if (!input.drainComplete) {
      return {
        ok: true,
        inconclusive: true,
        reason: "drain interrupted before completion; postponing drain audit",
        checkedMainCount: 0,
        checkedDlxCount: 0,
        violations: [],
      };
    }

    const violations: OracleViolation[] = [];
    const expectedMain = input.checkpoint?.expectedMainIds ?? this.expectedMainIds();
    const expectedDlx = input.checkpoint?.expectedDlxIds ?? this.expectedPendingDlxIds();

    for (const id of expectedMain) {
      if (!input.drainedMainIds.has(id)) {
        const msg = this.messages.get(id)!;
        violations.push({
          id: "rmq_confirmed_message_durable",
          signature: "confirmed_message_lost",
          detail: {
            id,
            seq: msg.seq,
            mainDeliveryCount: msg.mainDeliveryCount,
            drainedMainCount: input.drainedMainIds.size,
            drainedDlxCount: input.drainedDlxIds.size,
          },
        });
      }
    }

    for (const id of expectedDlx) {
      if (!input.drainedMainIds.has(id) && !input.drainedDlxIds.has(id)) {
        const msg = this.messages.get(id)!;
        violations.push({
          id: "rmq_dlx_at_least_once",
          signature: "dlx_message_lost",
          detail: {
            id,
            seq: msg.seq,
            mainDeliveryCount: msg.mainDeliveryCount,
            dlqDeliveryCount: msg.dlqDeliveryCount,
            drainedMainCount: input.drainedMainIds.size,
            drainedDlxCount: input.drainedDlxIds.size,
          },
        });
      }
    }

    return {
      ok: violations.length === 0,
      inconclusive: false,
      reason:
        violations.length === 0
          ? `verified ${expectedMain.length} main + ${expectedDlx.length} dlx durable messages`
          : `${violations.length} durability violation(s) after healed drain`,
      checkedMainCount: expectedMain.length,
      checkedDlxCount: expectedDlx.length,
      violations,
    };
  }

  /* ---- Khepri metadata lifecycle tracking ---- */

  beginMetaCreate(kind: MetadataEntityKind, name: string): void {
    const key = metadataKey(kind, name);
    const cur = this.metadata.get(key) ?? "absent";
    if (cur !== "active") {
      this.metadata.set(key, "indeterminate_create");
    }
  }

  confirmMetaCreate(kind: MetadataEntityKind, name: string): void {
    this.metadata.set(metadataKey(kind, name), "active");
  }

  beginMetaDelete(kind: MetadataEntityKind, name: string): void {
    const key = metadataKey(kind, name);
    const cur = this.metadata.get(key) ?? "absent";
    if (cur === "active" || cur === "indeterminate_create") {
      this.metadata.set(key, "indeterminate_delete");
    }
  }

  confirmMetaDelete(kind: MetadataEntityKind, name: string): void {
    this.metadata.set(metadataKey(kind, name), "deleted");
  }

  markMetaDelete404(kind: MetadataEntityKind, name: string): void {
    const key = metadataKey(kind, name);
    const cur = this.metadata.get(key) ?? "absent";
    if (cur === "active" || cur === "indeterminate_create" || cur === "indeterminate_delete") {
      // Rule 6: beginMetaDelete transitions active/indeterminate_create -> indeterminate_delete
      // before the HTTP DELETE runs; a 404 from a lagging follower could be a stale local
      // Khepri read, so keep it indeterminate until the converged post-heal snapshot resolves it.
      this.metadata.set(key, "indeterminate_delete");
      return;
    }
    this.metadata.set(key, "deleted");
  }

  metaStateOf(kind: MetadataEntityKind, name: string): MetadataLifecycleState {
    return this.metadata.get(metadataKey(kind, name)) ?? "absent";
  }

  evaluateConvergedMetadata(input: ConvergedMetadataInput): MetadataAuditVerdict {
    if (
      !input.converged ||
      input.snapshot === null ||
      input.reachableNodes.length < input.expectedNodeCount
    ) {
      return {
        ok: true,
        inconclusive: true,
        reason: `khepri snapshot unavailable or not converged (${input.reachableNodes.length}/${input.expectedNodeCount} nodes)`,
        checkedTrackedCount: 0,
        resolvedIndeterminateCount: 0,
        violations: [],
      };
    }

    const exchangeNames = new Set(input.snapshot.exchanges.map((e) => e.name));
    const queueNames = new Set(input.snapshot.queues.map((q) => q.name));
    const violations: OracleViolation[] = [];

    for (const coreEx of input.coreExchanges ?? CORE_EXCHANGES) {
      if (!exchangeNames.has(coreEx)) {
        violations.push({
          id: "rmq_khepri_core_metadata",
          signature: "core_exchange_missing",
          detail: { exchange: coreEx },
        });
      }
    }
    for (const coreQ of input.coreQueues ?? CORE_QUEUES) {
      if (!queueNames.has(coreQ)) {
        violations.push({
          id: "rmq_khepri_core_metadata",
          signature: "core_queue_missing",
          detail: { queue: coreQ },
        });
      }
    }

    let checkedTrackedCount = 0;
    let resolvedIndeterminateCount = 0;

    for (const [key, state] of this.metadata.entries()) {
      const sep = key.indexOf(":");
      const kind = key.slice(0, sep) as MetadataEntityKind;
      const name = key.slice(sep + 1);
      const exists = kind === "exchange" ? exchangeNames.has(name) : queueNames.has(name);

      if (state === "active") {
        checkedTrackedCount += 1;
        if (!exists) {
          violations.push({
            id: "rmq_khepri_metadata_durable",
            signature: "khepri_metadata_lost",
            detail: { kind, name },
          });
        }
      } else if (state === "deleted") {
        checkedTrackedCount += 1;
        if (exists) {
          violations.push({
            id: "rmq_khepri_metadata_durable",
            signature: "khepri_metadata_resurrected",
            detail: { kind, name },
          });
        }
      } else if (state === "indeterminate_create" || state === "indeterminate_delete") {
        resolvedIndeterminateCount += 1;
        this.metadata.set(key, exists ? "active" : "deleted");
      }
    }

    return {
      ok: violations.length === 0,
      inconclusive: false,
      reason:
        violations.length === 0
          ? `verified ${checkedTrackedCount} tracked Khepri entries (${resolvedIndeterminateCount} indeterminate resolved)`
          : `${violations.length} Khepri metadata violation(s)`,
      checkedTrackedCount,
      resolvedIndeterminateCount,
      violations,
    };
  }
}

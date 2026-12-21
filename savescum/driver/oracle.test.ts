import { describe, expect, test } from "bun:test";
import {
  canonicalizeKhepriSnapshot,
  computePayloadSha256,
  encodeSimPayload,
  isQuorumQueueHealthyAndQuiescent,
  parseSimPayload,
  RabbitMqOracle,
} from "./oracle.ts";

describe("RabbitMqOracle payload integrity", () => {
  test("round-trips valid payloads and detects corruption", () => {
    const encoded = encodeSimPayload("m-1", 1, "hello-raft");
    const ok = parseSimPayload(encoded.json);
    expect(ok.ok).toBe(true);
    if (ok.ok) {
      expect(ok.payload.id).toBe("m-1");
      expect(ok.payload.seq).toBe(1);
      expect(ok.payload.sha256).toBe(computePayloadSha256("m-1", 1, "hello-raft"));
    }

    const tampered = JSON.stringify({
      id: "m-1",
      seq: 1,
      body: "hello-corrupt",
      sha256: encoded.sha256,
    });
    const bad = parseSimPayload(tampered);
    expect(bad.ok).toBe(false);

    const truncated = parseSimPayload('{"id":"m-1","seq":1');
    expect(truncated.ok).toBe(false);
  });

  test("flags corrupted payload and phantom messages on delivery", () => {
    const oracle = new RabbitMqOracle();
    const { json, sha256 } = oracle.beginPublish("m-1", 1, "payload-a");
    oracle.confirmPublish("m-1");

    // Valid delivery passes.
    const good = oracle.observeDelivery("qq.main", json);
    expect(good.ok).toBe(true);
    expect(good.isDuplicate).toBe(false);

    // Tampered body with valid sha256 for different body still fails against tracked body.
    const altered = encodeSimPayload("m-1", 1, "payload-b").json;
    const corrupted = oracle.observeDelivery("qq.main", altered);
    expect(corrupted.ok).toBe(false);
    expect(corrupted.violations[0]?.signature).toBe("payload_corrupted");

    // Corrupted sha256 fails.
    const badSha = JSON.stringify({ id: "m-1", seq: 1, body: "payload-a", sha256: "0".repeat(64) });
    expect(oracle.observeDelivery("qq.main", badSha).violations[0]?.signature).toBe(
      "payload_corrupted"
    );

    // Never-published message fails as phantom.
    const phantom = encodeSimPayload("m-999", 999, "ghost").json;
    const phantomObs = oracle.observeDelivery("qq.main", phantom);
    expect(phantomObs.ok).toBe(false);
    expect(phantomObs.violations[0]?.signature).toBe("phantom_message");
    expect(sha256.length).toBe(64);
  });
});

describe("RabbitMqOracle ambiguous outcomes & at-least-once semantics", () => {
  test("ambiguous publish accepts absence on drain and resolves to confirmed if delivered", () => {
    const oracle = new RabbitMqOracle();
    const m1 = oracle.beginPublish("m-1", 1, "ambig-absent");
    const m2 = oracle.beginPublish("m-2", 2, "ambig-present");
    expect(m1.json.length).toBeGreaterThan(0);

    // Neither confirmed; empty drain is valid (Rule 1).
    const drainEmpty = oracle.evaluateAfterHealDrain({
      reachableNodes: ["rmq1", "rmq2", "rmq3"],
      expectedNodeCount: 3,
      quorumReady: true,
      drainComplete: true,
      drainedMainIds: new Set(),
      drainedDlxIds: new Set(),
    });
    expect(drainEmpty.ok).toBe(true);
    expect(drainEmpty.inconclusive).toBe(false);

    // Observing m-2 delivered resolves it to confirmed (requeued, not acked).
    const obs = oracle.observeDelivery("qq.main", m2.json);
    expect(obs.ok).toBe(true);
    expect(obs.resolvedIndeterminatePublish).toBe(true);
    expect(oracle.getMessage("m-2")?.publishState).toBe("confirmed");

    // Now if a subsequent crash loses m-2 (which was requeued without ack), drain catches it!
    const drainLost = oracle.evaluateAfterHealDrain({
      reachableNodes: ["rmq1", "rmq2", "rmq3"],
      expectedNodeCount: 3,
      quorumReady: true,
      drainComplete: true,
      drainedMainIds: new Set(),
      drainedDlxIds: new Set(),
    });
    expect(drainLost.ok).toBe(false);
    expect(drainLost.violations[0]?.signature).toBe("confirmed_message_lost");
    expect(drainLost.violations[0]?.detail.id).toBe("m-2");
  });

  test("allows at-least-once duplicate redelivery even after ack_sent", () => {
    const oracle = new RabbitMqOracle();
    const { json } = oracle.beginPublish("m-1", 1, "dup-ok");
    oracle.confirmPublish("m-1");

    const first = oracle.observeDelivery("qq.main", json);
    expect(first.ok).toBe(true);
    expect(first.isDuplicate).toBe(false);

    oracle.beginAckMain("m-1");

    // Connection reset dropped the async basicAck -> redelivery is valid in at-least-once!
    const redelivered = oracle.observeDelivery("qq.main", json);
    expect(redelivered.ok).toBe(true);
    expect(redelivered.isDuplicate).toBe(true);

    // And absence on drain is also valid because basicAck was sent.
    const verdict = oracle.evaluateAfterHealDrain({
      reachableNodes: ["rmq1", "rmq2", "rmq3"],
      expectedNodeCount: 3,
      quorumReady: true,
      drainComplete: true,
      drainedMainIds: new Set(),
      drainedDlxIds: new Set(),
    });
    expect(verdict.ok).toBe(true);
  });

  test("nacked publish is not required to be durable", () => {
    const oracle = new RabbitMqOracle();
    oracle.beginPublish("m-nack", 1, "nacked");
    oracle.markPublishNacked("m-nack");

    const verdict = oracle.evaluateAfterHealDrain({
      reachableNodes: ["rmq1", "rmq2", "rmq3"],
      expectedNodeCount: 3,
      quorumReady: true,
      drainComplete: true,
      drainedMainIds: new Set(),
      drainedDlxIds: new Set(),
    });
    expect(verdict.ok).toBe(true);
    expect(verdict.checkedMainCount).toBe(0);
  });
});

describe("RabbitMqOracle durability & DLX tracking", () => {
  test("detects genuine confirmed message loss after complete healed drain", () => {
    const oracle = new RabbitMqOracle();
    oracle.beginPublish("m-1", 1, "keep-1");
    oracle.confirmPublish("m-1");
    oracle.beginPublish("m-2", 2, "keep-2");
    oracle.confirmPublish("m-2");

    const verdict = oracle.evaluateAfterHealDrain({
      reachableNodes: ["rmq1", "rmq2", "rmq3"],
      expectedNodeCount: 3,
      quorumReady: true,
      drainComplete: true,
      drainedMainIds: new Set(["m-1"]),
      drainedDlxIds: new Set(),
    });
    expect(verdict.ok).toBe(false);
    expect(verdict.inconclusive).toBe(false);
    expect(verdict.violations).toHaveLength(1);
    expect(verdict.violations[0]?.signature).toBe("confirmed_message_lost");
    expect(verdict.violations[0]?.detail.id).toBe("m-2");
  });

  test("tracks at-least-once DLX: accepts presence in main OR dlq, flags unexpected DLX and stranded loss", () => {
    const oracle = new RabbitMqOracle();
    const m1 = oracle.beginPublish("m-1", 1, "dlx-ok-in-dlq");
    oracle.confirmPublish("m-1");
    const m2 = oracle.beginPublish("m-2", 2, "dlx-ok-still-in-main");
    oracle.confirmPublish("m-2");
    const m3 = oracle.beginPublish("m-3", 3, "dlx-lost");
    oracle.confirmPublish("m-3");
    const m4 = oracle.beginPublish("m-4", 4, "never-rejected");
    oracle.confirmPublish("m-4");

    // Receiving a never-rejected message in qq.dlq is a violation.
    const unexpected = oracle.observeDelivery("qq.dlq", m4.json);
    expect(unexpected.ok).toBe(false);
    expect(unexpected.violations[0]?.signature).toBe("unexpected_dlx_delivery");

    // Reject m-1, m-2, m-3 without requeue.
    oracle.beginRejectToDlx("m-1");
    oracle.beginRejectToDlx("m-2");
    oracle.beginRejectToDlx("m-3");

    // Valid DLX delivery for m-1.
    const dlxObs = oracle.observeDelivery("qq.dlq", m1.json);
    expect(dlxObs.ok).toBe(true);
    expect(m2.json.length).toBeGreaterThan(0);

    // Drain sees m-1 in dlq, m-2 still in main (async reject dropped before Raft), m-4 in main, m-3 nowhere!
    const verdict = oracle.evaluateAfterHealDrain({
      reachableNodes: ["rmq1", "rmq2", "rmq3"],
      expectedNodeCount: 3,
      quorumReady: true,
      drainComplete: true,
      drainedMainIds: new Set(["m-2", "m-4"]),
      drainedDlxIds: new Set(["m-1"]),
    });
    expect(verdict.ok).toBe(false);
    expect(verdict.violations).toHaveLength(1);
    expect(verdict.violations[0]?.signature).toBe("dlx_message_lost");
    expect(verdict.violations[0]?.detail.id).toBe("m-3");
  });

  test("postpones verdict when nodes are unreachable, quorum not ready, or drain incomplete (Rule 2)", () => {
    const oracle = new RabbitMqOracle();
    oracle.beginPublish("m-1", 1, "must-survive");
    oracle.confirmPublish("m-1");

    const missingNode = oracle.evaluateAfterHealDrain({
      reachableNodes: ["rmq1", "rmq2"],
      expectedNodeCount: 3,
      quorumReady: true,
      drainComplete: true,
      drainedMainIds: new Set(),
      drainedDlxIds: new Set(),
    });
    expect(missingNode.inconclusive).toBe(true);
    expect(missingNode.violations).toHaveLength(0);

    const notQuiescent = oracle.evaluateAfterHealDrain({
      reachableNodes: ["rmq1", "rmq2", "rmq3"],
      expectedNodeCount: 3,
      quorumReady: false,
      drainComplete: true,
      drainedMainIds: new Set(),
      drainedDlxIds: new Set(),
    });
    expect(notQuiescent.inconclusive).toBe(true);
    expect(notQuiescent.violations).toHaveLength(0);

    const incompleteDrain = oracle.evaluateAfterHealDrain({
      reachableNodes: ["rmq1", "rmq2", "rmq3"],
      expectedNodeCount: 3,
      quorumReady: true,
      drainComplete: false,
      drainedMainIds: new Set(),
      drainedDlxIds: new Set(),
    });
    expect(incompleteDrain.inconclusive).toBe(true);
    expect(incompleteDrain.violations).toHaveLength(0);
  });

  test("checkpointed drain handles ack-during-drain and partial-drain recovery cleanly", () => {
    const oracle = new RabbitMqOracle();
    oracle.beginPublish("m-1", 1, "one");
    oracle.confirmPublish("m-1");
    oracle.beginPublish("m-2", 2, "two");
    oracle.confirmPublish("m-2");

    // Attempt 1: capture checkpoint, drain m-1 (marking ack_sent), then drain fails mid-way.
    const cp1 = oracle.captureAuditCheckpoint();
    expect(cp1.expectedMainIds).toEqual(["m-1", "m-2"]);
    oracle.beginAckMain("m-1");
    const aborted = oracle.evaluateAfterHealDrain({
      reachableNodes: ["rmq1", "rmq2", "rmq3"],
      expectedNodeCount: 3,
      quorumReady: true,
      drainComplete: false,
      drainedMainIds: new Set(["m-1"]),
      drainedDlxIds: new Set(),
      checkpoint: cp1,
    });
    expect(aborted.inconclusive).toBe(true);

    // Attempt 2: only m-2 remains expected; draining m-2 succeeds without expecting already-acked m-1.
    const cp2 = oracle.captureAuditCheckpoint();
    expect(cp2.expectedMainIds).toEqual(["m-2"]);
    oracle.beginAckMain("m-2");
    const passed = oracle.evaluateAfterHealDrain({
      reachableNodes: ["rmq1", "rmq2", "rmq3"],
      expectedNodeCount: 3,
      quorumReady: true,
      drainComplete: true,
      drainedMainIds: new Set(["m-2"]),
      drainedDlxIds: new Set(),
      checkpoint: cp2,
    });
    expect(passed.ok).toBe(true);
    expect(passed.inconclusive).toBe(false);
    expect(passed.checkedMainCount).toBe(1);
  });
});

describe("RabbitMqOracle Khepri metadata & canonicalization", () => {
  test("canonicalizeKhepriSnapshot strips volatile stats and sorts deterministically", () => {
    const snapA = canonicalizeKhepriSnapshot({
      exchanges: [
        { name: "ex.b", vhost: "/", type: "direct", durable: true, auto_delete: false },
        { name: "ex.a", vhost: "/", type: "topic", durable: true, auto_delete: false, arguments: { z: 1, a: 2 } },
      ],
      queues: [
        {
          name: "qq.main",
          vhost: "/",
          type: "quorum",
          durable: true,
          auto_delete: false,
          leader: "rabbit@rmq1",
          online: ["rabbit@rmq1", "rabbit@rmq2"],
          messages_ready: 5,
          arguments: { "x-queue-type": "quorum" },
        },
      ],
      bindings: [
        { source: "ex.main", vhost: "/", destination: "qq.main", destination_type: "queue", routing_key: "main" },
      ],
    });
    const snapB = canonicalizeKhepriSnapshot({
      exchanges: [
        { name: "ex.a", vhost: "/", type: "topic", durable: true, auto_delete: false, arguments: { a: 2, z: 1 } },
        { name: "ex.b", vhost: "/", type: "direct", durable: true, auto_delete: false },
      ],
      queues: [
        {
          name: "qq.main",
          vhost: "/",
          type: "quorum",
          durable: true,
          auto_delete: false,
          leader: "rabbit@rmq2",
          online: ["rabbit@rmq2", "rabbit@rmq3"],
          messages_ready: 12,
          arguments: { "x-queue-type": "quorum" },
        },
      ],
      bindings: [
        { source: "ex.main", vhost: "/", destination: "qq.main", destination_type: "queue", routing_key: "main" },
      ],
    });
    expect(JSON.stringify(snapA)).toBe(JSON.stringify(snapB));
  });

  test("tracks confirmed creates/deletes, resolves indeterminate ops, and catches lost/resurrected metadata", () => {
    const oracle = new RabbitMqOracle();
    oracle.beginMetaCreate("exchange", "x.sim.0");
    oracle.confirmMetaCreate("exchange", "x.sim.0");

    oracle.beginMetaCreate("exchange", "x.sim.1");
    oracle.confirmMetaCreate("exchange", "x.sim.1");
    oracle.beginMetaDelete("exchange", "x.sim.1");
    oracle.confirmMetaDelete("exchange", "x.sim.1");

    // Indeterminate create & stale-follower 404 after beginMetaDelete on active queue/exchange.
    oracle.beginMetaCreate("queue", "qq.meta.0");
    oracle.beginMetaCreate("queue", "qq.meta.1");
    oracle.confirmMetaCreate("queue", "qq.meta.1");
    oracle.beginMetaDelete("queue", "qq.meta.1");
    oracle.markMetaDelete404("queue", "qq.meta.1");
    expect(oracle.metaStateOf("queue", "qq.meta.1")).toBe("indeterminate_delete");

    // Stale-follower 404 on an active exchange that actually remains present after heal
    // must resolve back to "active" rather than falsely flagging khepri_metadata_resurrected.
    oracle.beginMetaCreate("exchange", "x.sim.4");
    oracle.confirmMetaCreate("exchange", "x.sim.4");
    oracle.beginMetaDelete("exchange", "x.sim.4");
    oracle.markMetaDelete404("exchange", "x.sim.4");
    expect(oracle.metaStateOf("exchange", "x.sim.4")).toBe("indeterminate_delete");

    // Postpone when not converged.
    const postponed = oracle.evaluateConvergedMetadata({
      reachableNodes: ["rmq1", "rmq2"],
      expectedNodeCount: 3,
      converged: false,
      snapshot: null,
    });
    expect(postponed.inconclusive).toBe(true);

    // Clean converged snapshot: x.sim.0 and x.sim.4 present, x.sim.1 absent, qq.meta.0 present (resolves active), qq.meta.1 absent (resolves deleted).
    const cleanSnap = canonicalizeKhepriSnapshot({
      exchanges: [
        { name: "ex.main", vhost: "/", type: "direct", durable: true, auto_delete: false },
        { name: "dlx.main", vhost: "/", type: "direct", durable: true, auto_delete: false },
        { name: "x.sim.0", vhost: "/", type: "direct", durable: true, auto_delete: false },
        { name: "x.sim.4", vhost: "/", type: "direct", durable: true, auto_delete: false },
      ],
      queues: [
        { name: "qq.main", vhost: "/", type: "quorum", durable: true, auto_delete: false },
        { name: "qq.dlq", vhost: "/", type: "quorum", durable: true, auto_delete: false },
        { name: "qq.meta.0", vhost: "/", type: "quorum", durable: true, auto_delete: false },
      ],
      bindings: [],
    });
    const okVerdict = oracle.evaluateConvergedMetadata({
      reachableNodes: ["rmq1", "rmq2", "rmq3"],
      expectedNodeCount: 3,
      converged: true,
      snapshot: cleanSnap,
    });
    expect(okVerdict.ok).toBe(true);
    expect(okVerdict.resolvedIndeterminateCount).toBe(3);
    expect(oracle.metaStateOf("queue", "qq.meta.0")).toBe("active");
    expect(oracle.metaStateOf("queue", "qq.meta.1")).toBe("deleted");
    expect(oracle.metaStateOf("exchange", "x.sim.4")).toBe("active");

    // Now simulate lost x.sim.0 AND resurrected x.sim.1 (while x.sim.4 stays intact)!
    const brokenSnap = canonicalizeKhepriSnapshot({
      exchanges: [
        { name: "ex.main", vhost: "/", type: "direct", durable: true, auto_delete: false },
        { name: "dlx.main", vhost: "/", type: "direct", durable: true, auto_delete: false },
        { name: "x.sim.1", vhost: "/", type: "direct", durable: true, auto_delete: false },
        { name: "x.sim.4", vhost: "/", type: "direct", durable: true, auto_delete: false },
      ],
      queues: [
        { name: "qq.main", vhost: "/", type: "quorum", durable: true, auto_delete: false },
        { name: "qq.dlq", vhost: "/", type: "quorum", durable: true, auto_delete: false },
        { name: "qq.meta.0", vhost: "/", type: "quorum", durable: true, auto_delete: false },
      ],
      bindings: [],
    });
    const badVerdict = oracle.evaluateConvergedMetadata({
      reachableNodes: ["rmq1", "rmq2", "rmq3"],
      expectedNodeCount: 3,
      converged: true,
      snapshot: brokenSnap,
    });
    expect(badVerdict.ok).toBe(false);
    const sigs = badVerdict.violations.map((v) => v.signature).sort();
    expect(sigs).toEqual(["khepri_metadata_lost", "khepri_metadata_resurrected"]);
  });

  test("isQuorumQueueHealthyAndQuiescent checks leader, online quorum, and 0 unacked", () => {
    expect(
      isQuorumQueueHealthyAndQuiescent({
        name: "qq.main",
        vhost: "/",
        durable: true,
        auto_delete: false,
        state: "running",
        leader: "rabbit@rmq1",
        online: ["rabbit@rmq1", "rabbit@rmq2", "rabbit@rmq3"],
        messages_unacknowledged: 0,
      })
    ).toBe(true);

    expect(
      isQuorumQueueHealthyAndQuiescent({
        name: "qq.main",
        vhost: "/",
        durable: true,
        auto_delete: false,
        state: "running",
        leader: "rabbit@rmq1",
        online: ["rabbit@rmq1", "rabbit@rmq2"],
        messages_unacknowledged: 1,
      })
    ).toBe(false);

    expect(
      isQuorumQueueHealthyAndQuiescent({
        name: "qq.main",
        vhost: "/",
        durable: true,
        auto_delete: false,
        state: "running",
        leader: "",
        online: ["rabbit@rmq1"],
        messages_unacknowledged: 0,
      })
    ).toBe(false);

    expect(isQuorumQueueHealthyAndQuiescent(null)).toBe(false);
  });
});

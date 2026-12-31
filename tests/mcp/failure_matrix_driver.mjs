// Runs the failure matrix page's script in a Node VM with mini_dom and answers
// its requests like an MCP Apps host would. Prints JSON scenario results.
// Usage: node failure_matrix_driver.mjs <failure_matrix.html>
import fs from "node:fs";
import vm from "node:vm";
import { createDocument } from "./mini_dom.mjs";

const html = fs.readFileSync(process.argv[2], "utf8");
const script = html.split("<script>", 2)[1].split("</script>", 1)[0];
const bodyMarkup = html.split("<body>", 2)[1].split("<script>", 1)[0];

function baseMatrix({ compare = false, empty = false } = {}) {
  const cells = empty
    ? []
    : [
        { from_state: "(start)", to_state: "lookup_order", count: 2, attempts: 48, error_count: 2, annotation_count: 0, ...(compare ? { compare_count: 2, compare_attempts: 48 } : {}) },
        { from_state: "lookup_order", to_state: "check_policy", count: 0, attempts: 46, error_count: 0, annotation_count: 0, ...(compare ? { compare_count: 0, compare_attempts: 46 } : {}) },
        { from_state: "check_policy", to_state: "verify_return", count: 11, attempts: 44, error_count: 3, annotation_count: 8, ...(compare ? { compare_count: 2, compare_attempts: 44 } : {}) },
        { from_state: "issue_refund", to_state: "send_reply", count: 1, attempts: 6, error_count: 0, annotation_count: 1, ...(compare ? { compare_count: 2, compare_attempts: 6 } : {}) },
      ];
  return {
    snapshot_id: "snap-1",
    state_by: "tool",
    rows: empty ? [] : ["(start)", "lookup_order", "check_policy", "issue_refund"],
    cols: empty ? [] : ["lookup_order", "check_policy", "verify_return", "send_reply"],
    cells,
    base: {
      label: "returns-agent",
      session_count: 50,
      failed_count: 27,
      located_count: empty ? 0 : 14,
      shown_count: empty ? 0 : 14,
      unlocated_count: 3,
      unlocated_evaluations: [{ name: "refund_accuracy", count: 3 }],
      truncated: false,
      records_capped: false,
    },
    compare: compare
      ? {
          label: "replay-v2",
          session_count: 50,
          failed_count: 9,
          located_count: 6,
          shown_count: 6,
          unlocated_count: 1,
          unlocated_evaluations: [{ name: "refund_accuracy", count: 1 }],
          truncated: false,
          records_capped: false,
        }
      : null,
  };
}

function cellPayload(from, to, side = "base") {
  const isCompare = side === "compare";
  return {
    total: isCompare ? 2 : 11,
    attempts: 44,
    patterns: [{ note: isCompare ? "EU policy mismatch" : "Missed 30-day return window", count: isCompare ? 2 : 6 }],
    sessions: [
      {
        session_id: isCompare ? "sess-cmp-1" : "sess-base-1",
        number: isCompare ? 2001 : 1042,
        name: `${from}-${to}-${side}`,
        source: isCompare ? "error" : "annotation",
        failing_node: to,
        path: ["(start)", from, to],
        path_truncated: false,
        note: isCompare ? "EU policy mismatch" : "Missed 30-day return window",
      },
    ],
  };
}

async function openPage({ toolName = "kitaru_failure_matrix", host = {}, textOnly = false, compare = false, empty = false, holdCells = false, onToolCall = null } = {}) {
  const sent = [];
  const held = [];
  const { document } = createDocument();
  document.body.innerHTML = bodyMarkup;
  const $ = (id) => document.getElementById(id);
  const app = $("app");
  let listener;
  const receive = (data) => listener({ source: parent, data: { jsonrpc: "2.0", ...data } });
  const parent = {
    postMessage(message) {
      sent.push(message);
      if (message.id == null) return;
      let result = {};
      if (message.method === "ui/initialize") {
        result = { hostContext: { theme: "dark", toolInfo: { tool: { name: toolName } }, availableDisplayModes: ["inline", "fullscreen"] } };
      } else if (message.method === "ui/request-display-mode") {
        result = { mode: message.params.mode };
      } else if (message.method === "tools/call") {
        if (onToolCall) {
          result = onToolCall(message.params);
        } else if (message.params.name.endsWith("kitaru_failure_matrix_cell")) {
          const req = message.params.arguments.request;
          result = { structuredContent: { ok: true, data: cellPayload(req.from_state, req.to_state, req.side) } };
        } else {
          result = { structuredContent: { ok: true, data: baseMatrix({ compare, empty }) } };
        }
      }
      const answer = () => receive({ id: message.id, result });
      if (holdCells && message.method === "tools/call" && message.params.name.endsWith("kitaru_failure_matrix_cell")) {
        held.push(answer);
      } else {
        queueMicrotask(answer);
      }
    },
  };
  const page = {
    document, console, URL, URLSearchParams,
    innerHeight: 900, innerWidth: 760,
    postMessage: parent.postMessage,
    addEventListener(name, callback) { if (name === "message") listener = callback; },
    removeEventListener() {},
    setTimeout: (callback, ms) => { if (ms < 1000) setImmediate(callback); return 0; },
    clearTimeout() {},
    requestAnimationFrame: (callback) => setImmediate(callback),
    matchMedia: () => ({ matches: false, addEventListener() {} }),
    getComputedStyle: () => ({ getPropertyValue: () => "" }),
    ResizeObserver: class { observe() {} disconnect() {} },
    CSS: { escape: (value) => String(value).replace(/["\\]/g, "\\$&") },
  };
  page.window = page;
  page.parent = parent;
  vm.runInNewContext(script, page);

  const settle = async (done) => {
    for (let turn = 0; turn < 200 && !done(); turn++) await new Promise((resolve) => setImmediate(resolve));
  };
  await settle(() => sent.some((m) => m.method === "ui/notifications/initialized"));

  const open = async (request = { label: "returns-agent" }, args = host) => {
    receive({ method: "ui/notifications/tool-input", params: { arguments: { ...args, request } } });
    receive({
      method: "ui/notifications/tool-result",
      params: textOnly
        ? { content: [{ type: "text", text: "Transition failure matrix summary." }] }
        : { structuredContent: { ok: true, data: baseMatrix({ compare, empty }) } },
    });
    await settle(() => !$("view").hidden);
  };
  const calls = () => sent.filter((m) => m.method === "tools/call").map((m) => m.params);
  const messages = () => sent.filter((m) => m.method === "ui/message").map((m) => m.params.content[0].text);
  const contexts = () => sent.filter((m) => m.method === "ui/update-model-context").map((m) => m.params.content[0].text);
  const links = () => sent.filter((m) => m.method === "ui/open-link").map((m) => m.params.url);
  return { sent, held, $, app, open, receive, settle, calls, messages, contexts, links };
}

async function runHosted() {
  const p = await openPage({ host: { workspace: "ops" } });
  await p.open();
  const handshake = p.sent.slice(0, 2).map((m) => m.method);
  const initialLabel = p.$("fullscreen").getAttribute("aria-label");
  p.$("fullscreen").click();
  await p.settle(() => p.$("fullscreen").getAttribute("aria-label") === "Exit fullscreen");
  const fullscreenLabel = p.$("fullscreen").getAttribute("aria-label");

  // Switch to Failure rate and verify small-n marking
  p.$("ctl-measure").querySelector('[data-v="rate"]').click();
  const rateCell = p.$("matrix").querySelector('.fm-cell[data-from="issue_refund"][data-to="send_reply"]');
  const rateText = rateCell.textContent;
  const smallN = rateCell.getAttribute("data-small-n");

  // Click cell to open drill-down drawer
  p.$("matrix").querySelector('.fm-cell[data-from="check_policy"][data-to="verify_return"]').click();
  await p.settle(() => p.$("drawer").textContent.includes("Missed 30-day return window"));
  const drawerOpen = p.$("frame").hasAttribute("data-panel-open") && !p.$("drawer").hidden;
  const drawerText = p.$("drawer").textContent;

  p.$("fm-ask").click();
  p.$("fm-replay").click();
  p.$("tray").querySelector("[data-mark-group]").click();
  p.$("brand").click();

  // Escape closes drawer
  p.$("drawer").dispatchEvent({ type: "keydown", key: "Escape", preventDefault() {} });
  const closedByEsc = p.$("drawer").hidden && !p.$("frame").hasAttribute("data-panel-open");

  return {
    handshake,
    protocolVersion: p.sent[0].params.protocolVersion,
    theme: p.app.dataset.theme,
    sizeReported: p.sent.some((m) => m.method === "ui/notifications/size-changed"),
    initialLabel,
    fullscreenLabel,
    rateText,
    smallN,
    drawerOpen,
    drawerText,
    closedByEsc,
    calls: p.calls(),
    messages: p.messages(),
    contexts: p.contexts(),
    links: p.links(),
  };
}

async function runCompareAndPrefixed() {
  const p = await openPage({ toolName: "labs__kitaru_failure_matrix", host: { workspace: "ops" }, compare: true });
  await p.open({ label: "returns-agent", compare_label: "replay-v2" });
  const measureHidden = p.$("measure-ctl").hidden;
  const cellText = p.$("matrix").querySelector('.fm-cell[data-from="check_policy"][data-to="verify_return"]').textContent;
  p.$("matrix").querySelector('.fm-cell[data-from="check_policy"][data-to="verify_return"]').click();
  await p.settle(() => p.$("drawer").textContent.includes("EU policy mismatch"));
  return {
    measureHidden,
    cellText,
    calls: p.calls(),
    drawerText: p.$("drawer").textContent,
  };
}

async function runStaleCellAndRefresh() {
  const p = await openPage({ host: { workspace: "ops" }, holdCells: true });
  await p.open();
  p.$("matrix").querySelector('.fm-cell[data-from="check_policy"][data-to="verify_return"]').click();
  await p.settle(() => p.held.length === 1);
  p.$("matrix").querySelector('.fm-cell[data-from="(start)"][data-to="lookup_order"]').click();
  await p.settle(() => p.held.length === 2);
  // Answer the second cell first, then the stale first cell
  p.held[1]();
  await p.settle(() => p.$("drawer").textContent.includes("(start)-lookup_order-base"));
  p.held[0]();
  await new Promise((r) => setImmediate(r));
  const titleAfterStale = p.$("drawer-title").textContent;
  p.$("refresh").click();
  await p.settle(() => p.calls().some((c) => c.name === "kitaru_failure_matrix"));
  return { titleAfterStale, refreshCalls: p.calls().filter((c) => c.name === "kitaru_failure_matrix") };
}

async function runEdges() {
  const textOnly = await openPage({ host: { workspace: "ops" }, textOnly: true });
  await textOnly.open();

  const emptyPage = await openPage({ empty: true });
  await emptyPage.open();

  const rejected = await openPage({});
  rejected.receive({
    method: "ui/notifications/tool-result",
    params: {
      isError: true,
      content: [{
        type: "text",
        text: "1 validation error for FailureMatrixRequest\nrequest.max_sessions\n  Input should be less than or equal to 500 [type=less_than_equal, input_value=999]",
      }],
    },
  });
  await rejected.settle(() => !rejected.$("status").hidden && rejected.$("status").textContent.includes("Tool arguments are invalid"));

  return {
    textOnlyCalls: textOnly.calls(),
    emptyTitle: emptyPage.$("matrix-card").textContent,
    emptyTrayHidden: emptyPage.$("tray").hidden,
    rejectedStatus: rejected.$("status").textContent,
  };
}

const out = {
  hosted: await runHosted(),
  comparePrefixed: await runCompareAndPrefixed(),
  staleAndRefresh: await runStaleCellAndRefresh(),
  edges: await runEdges(),
};
process.stdout.write(JSON.stringify(out));

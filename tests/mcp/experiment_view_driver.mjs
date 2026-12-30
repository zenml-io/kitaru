// Runs the experiment view page's script in a Node VM with a small DOM and
// answers its requests like an MCP Apps host would. It prints, for each
// scenario, what the page sent and what it shows.
// Usage: node experiment_view_driver.mjs <experiment_view.html> <metric cases as JSON>
import fs from "node:fs";
import vm from "node:vm";
import { createDocument } from "./mini_dom.mjs";

const html = fs.readFileSync(process.argv[2], "utf8");
const script = html.split("<script>", 2)[1].split("</script>", 1)[0];
const bodyMarkup = html.split("<body>", 2)[1].split("<script>", 1)[0];

const RUNS = [14, 13, 12].map((number) => ({
  id: `run-${number}`, experiment_id: "exp-1", number, status: "completed",
  progress: { pending: 0, evaluating: 0, completed: 2, failed: 0, canceled: 0, total: 2 },
}));
const runDetail = (number) => ({
  run: {
    ...RUNS.find((run) => run.number === number), agent_version_id: "agent-version", agent_version_label: "v7",
    cohort_version_id: "cohort-version", cohort_version_label: "refunds v3", cohort_session_count: 2, baseline_evaluation_mode: "if_missing",
  },
  evaluations: [
    {
      key: "policy_accuracy|float|ev-1", name: "policy_accuracy", data_type: "float", evaluator_name: "policy_judge", evaluator_version: 3,
      baseline: { count: 2, mean: 0.7, min: 0.6, max: 0.8, pass_rate: 0.5 }, result: { count: 2, mean: 0.9, min: 0.85, max: 0.95, pass_rate: 1 },
      delta: { verdict: "improved", delta: 0.2, ratio: 0.2857 },
      replays: [
        { replay_id: `replay-${number}-a`, baseline: { score: 0.6, passed: false }, result: { score: 0.85, passed: true } },
        { replay_id: `replay-${number}-b`, baseline: { score: 0.8, passed: true }, result: { score: 0.95, passed: true } },
      ],
    },
    {
      key: "tone|categorical|ev-2", name: "tone", data_type: "categorical",
      baseline: { count: 2, value_counts: { curt: 2 } }, result: { count: 2, value_counts: { warm: 1, curt: 1 } }, delta: { verdict: "changed" },
      replays: [
        { replay_id: `replay-${number}-a`, baseline: { value: "curt" }, result: { value: "warm" } },
        { replay_id: `replay-${number}-b`, baseline: { value: "curt" }, result: { value: "curt" } },
      ],
    },
  ],
  replays: ["a", "b"].map((suffix) => ({
    id: `replay-${number}-${suffix}`, status: "completed", baseline_session_id: `recording-${suffix}`, result_session_id: `result-${number}-${suffix}`,
  })),
  replays_truncated: false,
});
const viewData = (number, compare) => ({
  experiment: { id: "exp-1", name: "refund-policy", agent_id: "agent", overrides: [{ label: "model", value: "gpt-4o → claude" }], evaluators: ["policy_judge v3"] },
  runs: RUNS, runs_truncated: false, run: runDetail(number),
  ...(compare ? {
    compare_run: runDetail(compare),
    comparison: {
      overlap: { shared: 2, only_candidate: 0, only_baseline: 0, partial: false }, shared_partial: false,
      shared: [{ key: "policy_accuracy|float|ev-1", name: "policy_accuracy", data_type: "float", evaluator_name: "policy_judge", baseline: { scored: 2, mean: 0.8 }, candidate: { scored: 2, mean: 0.9 }, delta: { verdict: "improved", delta: 0.1, ratio: 0.125 } }],
      all: [],
    },
  } : {}),
});
const replayData = (replayId) => ({
  replay: { id: replayId, status: "completed", baseline_session_id: "recording-a", result_session_id: "result-14-a" },
  baseline_session: { id: "recording-a", number: 1042, name: "Refund for order 48102", status: "completed", cost: "0.0183", input_tokens: 5200, output_tokens: 410, llm_call_count: 4, tool_call_count: 3 },
  result_session: { id: "result-14-a", number: 2520, status: "failed", error: "ToolError: lookup_order timed out", llm_call_count: 5, tool_call_count: 4 },
  evaluations: [{
    name: "policy_accuracy", data_type: "float", evaluator_name: "policy_judge", evaluator_version: 3, delta: { verdict: "improved", delta: 0.25 },
    baseline: { score: 0.6, passed: false, explanation: "Skipped the restocking fee." }, result: { score: 0.85, passed: true, explanation: "Applied the fee exception." },
  }, {
    name: "tone", data_type: "categorical", delta: { verdict: "changed" }, baseline: { value: "curt", score: 0.2 }, result: { value: "warm", score: 0.9 },
  }],
  evaluations_truncated: false,
});

// Opens the page. `host` holds the arguments a host adds beside `request`.
// Answers to the operations in `hold` wait until release() is called.
async function openPage({ search = "", toolName = "kitaru_experiment_view", host = {}, context = null, textOnly = false, standalone = false, hold = [] } = {}) {
  const sent = [];
  const held = [];
  const { document, Node } = createDocument();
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
      } else if (message.method === "tools/call") {
        const { request } = message.params.arguments;
        const data = request.operation === "replay_detail" ? replayData(request.replay_id)
          : request.operation === "list_experiments" ? { experiments: [{ id: "exp-1", name: "refund-policy", latest_run: RUNS[0] }, { id: "exp-empty", name: "not-run-yet" }], truncated: true }
          : request.operation === "run_detail" ? viewData(Number(request.experiment_run_id.split("-")[1]), request.compare_run_id && Number(request.compare_run_id.split("-")[1]))
          : viewData(14);
        result = { structuredContent: { ok: true, data } };
      }
      const answer = () => receive({ id: message.id, result });
      if (hold.includes(message.params?.arguments?.request?.operation)) held.push(answer); else queueMicrotask(answer);
    },
  };
  const page = {
    document, Node, console, URLSearchParams, URL,
    location: { search }, innerHeight: 1000, innerWidth: 760,
    postMessage: parent.postMessage,
    addEventListener(name, callback) { if (name === "message") listener = callback; },
    removeEventListener() {},
    // Request timeouts never fire here; the preview's and the menus' short waits do.
    setTimeout: (callback, ms) => { if (ms < 1000) setImmediate(callback); return 0; },
    clearTimeout() {},
    requestAnimationFrame: (callback) => setImmediate(callback),
    matchMedia: () => ({ matches: false, addEventListener() {} }),
    getComputedStyle: () => ({ overflowX: "visible", overflowY: "visible" }),
    ResizeObserver: class { observe() {} disconnect() {} },
    CSS: { escape: (value) => String(value).replace(/["\\]/g, "\\$&") },
  };
  page.window = page;
  page.parent = standalone ? page : parent;
  vm.runInNewContext(script, page);
  const settle = async (done) => {
    for (let turn = 0; turn < 200 && !done(); turn++) await new Promise((resolve) => setImmediate(resolve));
  };
  const text = () => app.textContent;
  const calls = () => sent.filter((m) => m.method === "tools/call").map((m) => m.params);
  const release = () => held.splice(0).forEach((answer) => answer());
  const open = async (request = { experiment_id: "refund-policy" }, args = host) => {
    receive({ method: "ui/notifications/tool-input", params: { arguments: { ...args, request } } });
    receive({
      method: "ui/notifications/tool-result",
      params: textOnly
        ? { content: [{ type: "text", text: "Experiment refund-policy." }] }
        : { structuredContent: { ok: true, data: viewData(14), ...(context ? { context } : {}) } },
    });
    await settle(() => text().includes("refund-policy"));
  };
  // A result the host pushes by itself, as when the model calls the tool again.
  const deliver = (data) => receive({ method: "ui/notifications/tool-result", params: { structuredContent: { ok: true, data } } });
  // Picks a menu option without waiting for what it loads.
  const pick = (trigger, value) => {
    $(trigger).click();
    const menu = $($(trigger).getAttribute("aria-controls"));
    menu.querySelector(`[role="option"][data-value="${value}"]`).click();
  };
  const choose = async (trigger, value, shown) => {
    pick(trigger, value);
    await settle(() => text().includes(shown));
  };
  const options = (menu) => $(menu).querySelectorAll('[role="option"]').map((o) => o.dataset.value);
  const selected = (menu) => $(menu).querySelector('[aria-selected="true"]')?.dataset.value ?? null;
  const replayRow = (id) => $("content").querySelector(`[data-section="replays"] .mcp-table-row[data-key="${id}"]`);
  const button = (label) => app.querySelectorAll("button").find((b) => b.textContent === label);
  await settle(() => sent.some((m) => m.method === "ui/notifications/initialized"));
  const idle = () => settle(() => false);
  const contexts = () => sent.filter((m) => m.method === "ui/update-model-context").map((m) => m.params.content[0].text);
  return { sent, document, page, $, app, text, calls, open, deliver, pick, choose, options, selected, replayRow, button, settle, idle, contexts, receive, release };
}

async function hosted(options) {
  const page = await openPage(options);
  await page.open();
  const handshake = page.sent.slice(0, 2).map((m) => m.method);
  const rendered = page.text();
  page.replayRow("replay-14-a").querySelector(".mcp-table-row__chevron").click();
  await page.settle(() => page.text().includes("Applied the fee exception."));
  const drawer = page.replayRow("replay-14-a").querySelector(".ev-replay").textContent;
  page.button("Discuss replay in chat").click();
  await page.choose("pick-run", "run-13", "Run #13");
  await page.choose("pick-compare", "run-12", "Cohort overlap");
  const brand = page.$("brand");
  const brandHref = brand.getAttribute("href");
  const brandRole = brand.getAttribute("role");
  brand.click();
  return {
    handshake,
    protocolVersion: page.sent[0].params.protocolVersion,
    theme: page.document.documentElement.getAttribute("data-theme"),
    fullscreenOffered: !page.$("fullscreen").hidden,
    rendered: ["refund-policy", "Run #14", "policy_accuracy", "tone", "gpt-4o → claude", "Paired replays"].filter((part) => !rendered.includes(part)),
    drawer: ["Skipped the restocking fee.", "Applied the fee exception.", "#1042", "#2520"].filter((part) => !drawer.includes(part)),
    comparing: ["Run comparison", "Run #12", "Baseline", "Run #13", "Candidate", "2 shared"].filter((part) => !page.text().includes(part)),
    calls: page.calls(),
    contexts: page.contexts(),
    messages: page.sent.filter((m) => m.method === "ui/message").map((m) => m.params.content[0].text),
    links: page.sent.filter((m) => m.method === "ui/open-link").map((m) => m.params.url),
    brandHref,
    brandRole,
    sizeReported: page.sent.some((m) => m.method === "ui/notifications/size-changed"),
  };
}

// A run picked, then a comparison, before the run has arrived.
async function rapidPicks() {
  const page = await openPage();
  await page.open();
  page.pick("pick-run", "run-13");
  const offered = page.options("compare-menu");
  page.pick("pick-compare", "run-12");
  await page.idle();
  return {
    offered, calls: page.calls(), busy: page.$("busy").textContent,
    missing: ["Run #13", "Candidate", "Run #12", "Baseline"].filter((part) => !page.text().includes(part)),
  };
}

// An experiment with no runs, picked while a run is still loading.
async function emptyWhileBusy() {
  const page = await openPage({ hold: ["run_detail"] });
  await page.open();
  page.$("pick-experiment").focus();
  await page.idle();
  const note = page.$("picker-note");
  const listNote = note.hidden ? "" : note.textContent;
  page.pick("pick-run", "run-13");
  await page.idle();
  const busyBefore = page.$("busy").textContent;
  page.pick("pick-experiment", "exp-empty");
  await page.idle();
  const busyAfter = page.$("busy").textContent, dimmed = page.$("view").getAttribute("aria-busy");
  page.release();
  await page.idle();
  const contexts = page.contexts(), empty = page.text().includes("This experiment has no runs yet.");
  page.$("refresh").click();
  return { listNote, busyBefore, busyAfter, dimmed, empty, contexts, listedAfterRefresh: page.options("experiment-menu") };
}

// The host delivers a newer result while an older load is still on its way.
async function resultWhileBusy() {
  const page = await openPage();
  await page.open();
  page.pick("pick-run", "run-13");
  page.deliver(viewData(12));
  await page.idle();
  return { shown: page.selected("run-menu"), busy: page.$("busy").textContent };
}

// A replay that finished after the run was read, in a run that lists it as
// evaluating with a baseline score only.
async function replayFinishedSince() {
  const page = await openPage();
  await page.open();
  const data = viewData(14);
  const id = "019b2c3d-1111-7222-8333-aaaabbbbcccc";
  data.run.replays = [{ id, status: "evaluating", baseline_session_id: "recording-a" }];
  for (const row of data.run.evaluations) row.replays = [{ replay_id: id, baseline: row.replays[0].baseline }];
  page.deliver(data);
  await page.idle();
  const row = page.replayRow(id);
  const listed = row.textContent;
  const mark = row.querySelector(".mcp-status-mark");
  const moves = row.querySelectorAll(".ev-move").length;
  row.querySelector(".mcp-table-row__chevron").click();
  await page.idle();
  const drawer = row.querySelector(".ev-replay__head").textContent;
  const drawerTitle = row.querySelector('.ev-replay__head [data-role="title"]').getAttribute("title");
  const drawerMoves = row.querySelectorAll(".ev-detail-head .ev-moves__item").map((n) => n.getAttribute("title"));
  page.button("Discuss replay in chat").click();
  return {
    listed, mark: [mark.getAttribute("data-status"), mark.getAttribute("aria-label")], moves, drawer, drawerTitle, drawerMoves,
    message: page.sent.find((m) => m.method === "ui/message").params.content[0].text,
  };
}

// The compared run is older than the runs the server lists.
async function olderCompareRun() {
  const page = await openPage();
  await page.open();
  page.deliver({ ...viewData(14, 12), runs: RUNS.slice(0, 2), runs_truncated: true });
  await page.idle();
  const note = page.$("picker-note");
  return { options: page.options("compare-menu"), value: page.selected("compare-menu"), note: note.hidden ? "" : note.textContent };
}

// Two versions of one evaluator score the same evaluation in both runs.
async function twoVersions() {
  const page = await openPage();
  await page.open();
  const data = viewData(14, 12);
  for (const detail of [data.run, data.compare_run]) {
    const [v3] = detail.evaluations;
    const v4 = { ...v3, key: "policy_accuracy|float|ev-4", evaluator_version: 4, replays: v3.replays.map((v) => ({ ...v, result: { score: 0.11 } })) };
    detail.evaluations = [v3, v4];
  }
  const [shared] = data.comparison.shared;
  data.comparison.shared = [shared, { ...shared, key: "policy_accuracy|float|ev-4", evaluator_version: 4 }];
  page.deliver(data);
  await page.idle();
  const section = page.$("content").querySelector('[data-section="comparison"]');
  section.querySelector('[data-key="policy_accuracy|float|ev-4"] .mcp-table-row__chevron').click();
  const open = section.querySelectorAll('.mcp-table-row[aria-expanded="true"]');
  return { open: open.length, detail: open[0].querySelector(".mcp-table-row__detail-body").textContent };
}

// The host moves to another workspace while the experiment list of the first is on its way,
// then sends a failed result; nothing read under the first workspace may surface.
async function scopeChange() {
  const page = await openPage({ host: { workspace: "a" }, hold: ["list_experiments"] });
  await page.open();
  page.$("pick-experiment").focus();
  const renamed = viewData(14);
  renamed.experiment = { ...renamed.experiment, name: "refund-policy-renamed" };
  page.receive({ method: "ui/notifications/tool-input", params: { arguments: { workspace: "b", request: { experiment_id: "exp-1" } } } });
  page.deliver(renamed);
  page.release();
  await page.idle();
  const afterSwitch = { options: page.options("experiment-menu"), heading: page.$("experiment-name").textContent };
  page.receive({ method: "ui/notifications/tool-result", params: { structuredContent: { ok: false, error: { message: "Workspace c is gone." } } } });
  await page.idle();
  const before = page.calls().length;
  page.$("refresh").click();
  await page.idle();
  return { ...afterSwitch, refreshedAfterFailure: page.calls().length - before, status: page.$("status").textContent };
}

// The host cancels while a replay is still loading.
async function cancelledWhileReading() {
  const page = await openPage({ hold: ["replay_detail"] });
  await page.open();
  page.replayRow("replay-14-a").querySelector(".mcp-table-row__chevron").click();
  page.receive({ method: "ui/notifications/tool-cancelled", params: {} });
  page.release();
  await page.idle();
  return { contexts: page.contexts(), status: page.$("status").textContent, view: page.$("view").hidden };
}

// Header chips, and an evaluation's server figures when no replay is listed.
async function evaluationFacts() {
  const page = await openPage();
  await page.open();
  const data = viewData(14);
  for (const row of data.run.evaluations) row.replays = [];
  page.deliver(data);
  await page.idle();
  const section = page.$("content").querySelector('[data-section="evaluations"]');
  section.querySelector('[data-key="policy_accuracy|float|ev-1"] .mcp-table-row__chevron').click();
  return {
    chips: page.$("overrides").textContent,
    detail: section.querySelector('.mcp-table-row[aria-expanded="true"] .mcp-table-row__detail-body').textContent,
    comparing: (await (async () => { page.deliver(viewData(14, 12)); await page.idle(); return page.$("content").querySelectorAll(".mcp-section-head__title").map((n) => n.textContent); })()),
  };
}

// The replay detail, then a Discuss button from a closed opening clicked late.
async function replayDetail() {
  const page = await openPage();
  await page.open();
  const row = page.replayRow("replay-14-a");
  row.querySelector(".mcp-table-row__chevron").click();
  await page.settle(() => page.text().includes("Applied the fee exception."));
  const detail = row.querySelector(".mcp-table-row__detail-body").textContent;
  const evaluationsHead = (() => {
    const head = row.querySelector(".ev-detail-head");
    return head ? [head.querySelector(".ev-detail-label").textContent, head.querySelectorAll(".ev-moves__item").length] : null;
  })();
  const stale = page.button("Discuss replay in chat");
  row.querySelector(".mcp-table-row__chevron").click();
  const inert = row.querySelector(".mcp-table-row__detail-body").hasAttribute("inert");
  page.replayRow("replay-14-b").querySelector(".mcp-table-row__chevron").click();
  await page.idle();
  stale.click();
  return {
    detail, inert, evaluationsHead,
    cleared: row.querySelector(".mcp-table-row__detail-body").children.length,
    titles: page.app.querySelectorAll('[data-role="title"]').length,
    messages: page.sent.filter((m) => m.method === "ui/message").length,
  };
}

// The fullscreen control names what it does, and a call the host rejected reads as one line.
async function hostEdges() {
  const page = await openPage();
  await page.open();
  const label = () => page.$("fullscreen").getAttribute("aria-label");
  const inline = label();
  page.receive({ method: "ui/notifications/host-context-changed", params: { displayMode: "fullscreen" } });
  await page.idle();
  const fullscreen = label();
  page.receive({ method: "ui/notifications/tool-input", params: { arguments: { request: { experiment_id: 5, bogus: 1 } } } });
  page.receive({ method: "ui/notifications/tool-result", params: { isError: true, content: [{ type: "text", text: [
    "Error executing tool kitaru_experiment_view: 2 validation errors for experiment_view_toolArguments",
    "request.experiment_id", "  Input should be a valid string [type=string_type]",
    "    For further information visit https://errors.pydantic.dev/2.14/v/string_type",
    "request.bogus", "  Extra inputs are not permitted [type=extra_forbidden]",
    "    For further information visit https://errors.pydantic.dev/2.14/v/extra_forbidden",
  ].join("\n") }] } });
  await page.idle();
  return { inline, fullscreen, status: page.$("status").textContent, raw: page.$("status").querySelector("pre") != null };
}

// Shared charts read the population the server read: verdicts over judged sessions only,
// one-sided rows over the recordings both runs replayed, and no labels for prose.
async function comparisonCharts({ partial = false } = {}) {
  const page = await openPage();
  await page.open();
  const data = viewData(14, 12);
  const grounded = (results) => ({
    key: "grounded|bool|ev-3", name: "grounded", data_type: "bool",
    baseline: { count: 2, mean: 1, pass_rate: 1 }, result: { count: results.filter(Boolean).length, mean: 0.5, pass_rate: 1 }, delta: { verdict: "unchanged" },
    replays: ["a", "b"].map((suffix, i) => ({ replay_id: `replay-NUM-${suffix}`, baseline: { score: true, passed: true }, ...(results[i] ? { result: results[i] } : {}) })),
  });
  const notes = { key: "notes|str|ev-4", name: "notes", data_type: "str", baseline: { count: 2 }, result: { count: 2 }, delta: { verdict: "changed" },
    replays: ["a", "b"].map((suffix) => ({ replay_id: `replay-NUM-${suffix}`, baseline: { value: "said sorry" }, result: { value: "said thanks" } })) };
  for (const [detail, number] of [[data.run, 14], [data.compare_run, 12]]) {
    const own = [grounded(number === 14 ? [{ score: true, passed: true }, { score: false }] : [{ score: true, passed: true }, { score: true, passed: true }]), notes];
    detail.evaluations = [...detail.evaluations, ...own].map((row) => JSON.parse(JSON.stringify(row).replaceAll("NUM", String(number))));
  }
  // Run #12 never scored tone, so its Shared row reads each run over the recordings both replayed.
  const tone12 = data.compare_run.evaluations.find((r) => r.name === "tone");
  tone12.result = { count: 0 }; tone12.replays = tone12.replays.map(({ result: _result, ...rest }) => rest);
  data.run.evaluations.find((r) => r.name === "tone").replays[1].result = { value: "constructor" };
  // The server read more replays than the page lists, so its counts outnumber what the
  // page can rebuild; and only the baseline counted labels for the prose evaluation.
  const extra = partial ? 1 : 0;
  if (partial) {
    data.compare_run.evaluations.find((r) => r.name === "notes").result.value_counts = { "said sorry": 2 };
    data.run.evaluations.find((r) => r.name === "tone").replays[1].result = { value: "Warm" };
  }
  data.comparison.shared = [
    { key: "grounded|bool|ev-3", name: "grounded", data_type: "bool", baseline: { scored: 2 + extra, mean: 1, pass_rate: 1 }, candidate: { scored: 2 + extra, mean: 0.5, pass_rate: 1 }, delta: { verdict: "unchanged" } },
    { key: "tone|categorical|ev-2", name: "tone", data_type: "categorical", baseline: { scored: 0 }, candidate: { scored: 2 + extra, label: "warm", label_count: 1 }, delta: { verdict: "unchanged" } },
    { key: "notes|str|ev-4", name: "notes", data_type: "str", baseline: { scored: 2 }, candidate: { scored: 2 }, delta: { verdict: "changed" } },
  ];
  page.deliver(data);
  await page.idle();
  const chart = (key) => page.$("content").querySelector(`[data-section="comparison"] [data-key="${key}"] [data-priority="secondary"]`).textContent;
  return { grounded: chart("grounded|bool|ev-3"), tone: chart("tone|categorical|ev-2"), notes: chart("notes|str|ev-4"),
    toneLabels: page.$("content").querySelector('[data-section="comparison"] [data-key="tone|categorical|ev-2"] .mcp-proportional-bar')?.getAttribute("aria-label") ?? null };
}

// Tied labels go to the first in code-point order, as the server breaks the tie.
async function labelTies() {
  const { page } = await openPage();
  return vm.runInContext(`sortedLabels({ warm: 1, Warm: 1, constructor: 1, "être": 2 }).map(([label]) => label)`, page);
}

// The page's own copy of the server's comparison rule.
async function compareMetrics() {
  const { page } = await openPage();
  return JSON.parse(process.argv[3]).map((args) => page.compareMetric(...args));
}

// A host that forwards only the text result: the page asks for the data again.
async function textOnly() {
  const page = await openPage({ host: { workspace: "ops" }, textOnly: true });
  await page.open({ experiment_id: "refund-policy" });
  return { calls: page.calls(), rendered: page.text().includes("Run #14") };
}

// Initial view result omits per-replay arrays; the page renders aggregates immediately
// and loads the full per-replay rows via kitaru_experiment_data.
async function deferredHydration() {
  const page = await openPage({ host: { workspace: "ops" }, hold: ["run_detail"] });
  const slim = viewData(14);
  slim.replays_deferred = true;
  slim.run.replays = [];
  for (const row of slim.run.evaluations) row.replays = [];
  page.receive({ method: "ui/notifications/tool-input", params: { arguments: { workspace: "ops", request: { experiment_id: "refund-policy" } } } });
  page.deliver(slim);
  await page.idle();
  const during = {
    hasSummary: page.text().includes("policy_accuracy") && page.text().includes("0.900"),
    replaysPlaceholder: page.$("content").querySelector('[data-section="replays"]').textContent,
    calls: page.calls(),
  };
  page.release();
  await page.idle();
  const after = {
    replayRows: page.$("content").querySelectorAll('[data-section="replays"] .mcp-table-row').length,
  };
  return { during, after };
}

// Two long runs share recordings outside their newest-50 window: shared rows have no
// figures and verdict `not_compared`, so the view opens on All.
async function emptySharedFallsBackToAll() {
  const page = await openPage();
  await page.open();
  const data = viewData(14, 12);
  data.comparison.overlap = { shared: 150, only_candidate: 50, only_baseline: 50, partial: false };
  data.comparison.shared_partial = true;
  data.comparison.shared = [{
    key: "policy_accuracy|float|ev-1", name: "policy_accuracy", data_type: "float", evaluator_name: "policy_judge",
    delta: { verdict: "not_compared" },
  }];
  data.comparison.all = [{
    key: "policy_accuracy|float|ev-1", name: "policy_accuracy", data_type: "float", evaluator_name: "policy_judge",
    baseline: { scored: 200, mean: 0.7 }, candidate: { scored: 200, mean: 0.9 }, delta: { verdict: "improved", delta: 0.2 },
  }];
  page.deliver(data);
  await page.idle();
  const section = page.$("content").querySelector('[data-section="comparison"]');
  const initialReading = section.querySelector('.mcp-segmented__item[aria-checked="true"]').dataset.reading;
  section.querySelector('[data-reading="shared"]').click();
  await page.idle();
  const sharedNote = section.querySelector(".ev-section-note").textContent;
  const sharedVerdictTitle = section.querySelector(".mcp-delta").getAttribute("title");
  return { initialReading, sharedNote, sharedVerdictTitle };
}

// Run cards show started/ended timestamps and, while active, when the numbers were read.
async function runCardTimestamps() {
  const page = await openPage();
  await page.open();
  const completed = viewData(14);
  completed.run.run.started_at = "2026-12-14T09:12:00Z";
  completed.run.run.ended_at = "2026-12-14T09:31:40Z";
  page.deliver(completed);
  await page.idle();
  const completedLabels = page.$("cards").querySelectorAll(".mcp-fact-row__label").map((n) => n.textContent);
  const running = viewData(13);
  running.run.run.status = "running";
  running.run.run.started_at = "2026-12-14T10:00:00Z";
  delete running.run.run.ended_at;
  page.deliver(running);
  await page.idle();
  const runningLabels = page.$("cards").querySelectorAll(".mcp-fact-row__label").map((n) => n.textContent);
  return { completedLabels, runningLabels };
}

const HOSTED_CTX = {
  is_pro: true, server_version: "0.29.0", features: [], access_level: "read",
  can_write: false, hosted: true, multi_workspace: true,
  dashboard_url: "https://cloud.zenml.io/workspaces/ops", brand_url: "https://cloud.zenml.io",
};
const LOCAL_CTX = {
  is_pro: false, server_version: "0.29.0", features: [], access_level: "write",
  can_write: true, hosted: false, multi_workspace: false,
  dashboard_url: null, brand_url: null,
};
const localResult = await hosted({ context: LOCAL_CTX });
console.log(JSON.stringify({
  hosted: await hosted({ host: { workspace: "ops" }, context: HOSTED_CTX }),
  prefixed: (await hosted({ toolName: "labs__kitaru_experiment_view", host: { workspace: "ops" }, context: HOSTED_CTX })).calls.map((call) => call.name),
  local: localResult.calls,
  localBrand: { href: localResult.brandHref, role: localResult.brandRole, links: localResult.links },
  textOnly: await textOnly(),
  rapidPicks: await rapidPicks(),
  emptyWhileBusy: await emptyWhileBusy(),
  resultWhileBusy: await resultWhileBusy(),
  replayFinishedSince: await replayFinishedSince(),
  olderCompareRun: await olderCompareRun(),
  twoVersions: await twoVersions(),
  scopeChange: await scopeChange(),
  cancelledWhileReading: await cancelledWhileReading(),
  evaluationFacts: await evaluationFacts(),
  replayDetail: await replayDetail(),
  comparisonCharts: await comparisonCharts(),
  partialCharts: await comparisonCharts({ partial: true }),
  labelTies: await labelTies(),
  hostEdges: await hostEdges(),
  metrics: await compareMetrics(),
  deferredHydration: await deferredHydration(),
  emptySharedFallsBackToAll: await emptySharedFallsBackToAll(),
  runCardTimestamps: await runCardTimestamps(),
}));

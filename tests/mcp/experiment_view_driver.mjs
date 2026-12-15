// Runs the experiment view page's script in a Node VM with a minimal DOM and
// answers its requests like an MCP Apps host would. It prints, for each
// scenario, what the page sent and what it shows.
// Usage: node experiment_view_driver.mjs <experiment_view.html>
import fs from "node:fs";
import vm from "node:vm";

const html = fs.readFileSync(process.argv[2], "utf8");
const script = html.split("<script>", 2)[1].split("</script>", 1)[0];
// Each element the page's markup names by id, and whether it starts hidden.
const staticElements = [...html.split("<script>", 1)[0].matchAll(/<[^>]*\sid="([^"]+)"[^>]*>/g)]
  .map((match) => ({ id: match[1], hidden: /\shidden[\s>]/.test(match[0]) }));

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
      shared: [{ name: "policy_accuracy", data_type: "float", evaluator_name: "policy_judge", baseline: { scored: 2, mean: 0.8 }, candidate: { scored: 2, mean: 0.9 }, delta: { verdict: "improved", delta: 0.1, ratio: 0.125 } }],
      all: [],
    },
  } : {}),
});
const replayData = (replayId) => ({
  replay: { id: replayId, status: "completed", baseline_session_id: "recording-a", result_session_id: "result-14-a" },
  baseline_session: { id: "recording-a", number: 1042, status: "completed", cost: "0.0183", input_tokens: 5200, output_tokens: 410, llm_call_count: 4, tool_call_count: 3 },
  result_session: { id: "result-14-a", number: 2520, status: "completed", llm_call_count: 5, tool_call_count: 4 },
  evaluations: [{
    name: "policy_accuracy", data_type: "float", delta: { verdict: "improved", delta: 0.25 },
    baseline: { score: 0.6, passed: false, explanation: "Skipped the restocking fee." }, result: { score: 0.85, passed: true, explanation: "Applied the fee exception." },
  }],
  evaluations_truncated: false,
});

class FakeElement {
  constructor(tag) {
    this.tag = tag; this.children = []; this.attributes = {}; this.className = ""; this.hidden = false;
    this.style = { cssText: "", setProperty() {} };
  }
  append(...kids) { this.children.push(...kids); }
  replaceChildren(...kids) { this.children = kids; }
  setAttribute(name, value) { this.attributes[name] = String(value); }
  getAttribute(name) { return this.attributes[name] ?? null; }
  getBoundingClientRect() { return { height: 100 + this.children.length }; }
  set textContent(value) { this.children = [String(value)]; }
  get textContent() { return this.children.map((kid) => (typeof kid === "string" ? kid : kid.textContent)).join(" "); }
}
const walk = (node, found = []) => {
  if (typeof node === "string") return found;
  found.push(node);
  for (const kid of node.children) walk(kid, found);
  return found;
};

// Opens the page. `host` holds the arguments a host adds beside `request`.
async function openPage({ search = "", toolName = "kitaru_experiment_view", host = {}, textOnly = false, standalone = false } = {}) {
  const sent = [];
  const elements = Object.fromEntries(staticElements.map(({ id, hidden }) => [id, Object.assign(new FakeElement(id), { hidden })]));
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
          : request.operation === "list_experiments" ? { experiments: [{ id: "exp-1", name: "refund-policy" }], truncated: false }
          : request.operation === "run_detail" ? viewData(Number(request.experiment_run_id.split("-")[1]), request.compare_run_id && Number(request.compare_run_id.split("-")[1]))
          : viewData(14);
        result = { structuredContent: { ok: true, data } };
      }
      queueMicrotask(() => receive({ id: message.id, result }));
    },
  };
  const root = new FakeElement("html");
  const win = {
    parent, location: { search }, postMessage: parent.postMessage,
    addEventListener(name, callback) { if (name === "message") listener = callback; },
  };
  if (standalone) win.parent = win;
  const doc = {
    documentElement: root, head: new FakeElement("head"), body: new FakeElement("body"),
    getElementById: (id) => elements[id] ?? null,
    createElement: (tag) => new FakeElement(tag),
  };
  vm.runInNewContext(script, {
    window: win, document: doc, console, URLSearchParams,
    // Request timeouts never fire here; the preview's short waits do.
    setTimeout: (callback, ms) => { if (ms < 1000) setImmediate(callback); },
    ResizeObserver: class { observe() {} },
  });
  const settle = async (done) => {
    for (let turn = 0; turn < 200 && !done(); turn++) await new Promise((resolve) => setImmediate(resolve));
  };
  const content = elements.content;
  const text = () => content.textContent;
  const calls = () => sent.filter((m) => m.method === "tools/call").map((m) => m.params);
  const find = (predicate) => walk(content).find(predicate);
  const open = async (request = { experiment_id: "refund-policy" }) => {
    receive({ method: "ui/notifications/tool-input", params: { arguments: { ...host, request } } });
    receive({
      method: "ui/notifications/tool-result",
      params: textOnly ? { content: [{ type: "text", text: "Experiment refund-policy." }] } : { structuredContent: { ok: true, data: viewData(14) } },
    });
    await settle(() => text().includes("refund-policy"));
  };
  const choose = async (id, value, shown) => {
    elements[id].value = value;
    elements[id].onchange({ target: elements[id] });
    await settle(() => text().includes(shown));
  };
  await settle(() => search.includes("demo=1") || sent.some((m) => m.method === "ui/notifications/initialized"));
  return { sent, elements, root, text, calls, find, open, choose, settle };
}

async function hosted(options) {
  const page = await openPage(options);
  await page.open();
  const handshake = page.sent.slice(0, 2).map((m) => m.method);
  const rendered = page.text();
  const row = page.find((e) => e.attributes?.["data-replay"] === "replay-14-a");
  row.onclick();
  await page.settle(() => page.text().includes("Applied the fee exception."));
  const drawer = page.text();
  page.find((e) => e.tag === "button" && e.textContent === "Discuss replay in chat").onclick();
  await page.choose("pick-run", "run-13", "Run #13");
  await page.choose("pick-compare", "run-12", "Cohort overlap");
  return {
    handshake,
    protocolVersion: page.sent[0].params.protocolVersion,
    theme: page.root.attributes["data-theme"],
    fullscreenOffered: !page.elements.fullscreen.hidden,
    rendered: ["refund-policy", "Run #14", "policy_accuracy", "tone", "gpt-4o → claude", "Paired replays"].filter((part) => !rendered.includes(part)),
    drawer: ["Skipped the restocking fee.", "Applied the fee exception.", "#1042", "#2520"].filter((part) => !drawer.includes(part)),
    comparing: ["Run comparison", "Run #12 (Baseline)", "Run #13 (Candidate)", "2 shared"].filter((part) => !page.text().includes(part)),
    calls: page.calls(),
    messages: page.sent.filter((m) => m.method === "ui/message").map((m) => m.params.content[0].text),
    sizeReported: page.sent.some((m) => m.method === "ui/notifications/size-changed"),
  };
}

// A host that forwards only the text result: the page asks for the data again.
async function textOnly() {
  const page = await openPage({ host: { workspace: "ops" }, textOnly: true });
  await page.open({ experiment_id: "refund-policy" });
  return { calls: page.calls(), rendered: page.text().includes("Run #14") };
}

// The standalone preview answers from the page itself and never posts.
async function demo(search, { standalone = true } = {}) {
  const page = await openPage({ search, standalone });
  await page.settle(() => page.text().includes("refund-policy-v3-model-swap"));
  const text = page.text();
  const row = page.find((e) => e.attributes?.["data-replay"]);
  let drawer = false;
  if (row) {
    row.onclick();
    await page.settle(() => page.text().includes("Discuss replay in chat"));
    drawer = page.text().includes("Discuss replay in chat");
  }
  return {
    posted: page.sent.map((m) => m.method),
    shown: ["refund-policy-v3-model-swap", "Run #14", "Run #12", "+11.4%", "−4.2%", "91.7%", "79.2%", "20 shared", "resolution_tone", "changed"].filter((part) => text.includes(part)),
    themeToggle: !page.elements.theme.hidden,
    drawer,
  };
}

console.log(JSON.stringify({
  hosted: await hosted({ host: { workspace: "ops" } }),
  prefixed: (await hosted({ toolName: "labs__kitaru_experiment_view", host: { workspace: "ops" } })).calls.map((call) => call.name),
  local: (await hosted({})).calls,
  textOnly: await textOnly(),
  demo: await demo("?demo=1"),
  noDemo: await demo("?demonstration=0"),
  prefixDemo: await demo("?notdemo=1"),
  framedDemo: await demo("?demo=1", { standalone: false }),
}));

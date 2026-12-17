// Runs the experiment view in a real browser (Playwright's Chromium) inside a host page
// that speaks the MCP Apps protocol, and prints what it observed as JSON.
//
// Usage: node experiment_view_browser.mjs <experiment_view.html>
// Playwright is found through PLAYWRIGHT_PATH or NODE_PATH. Without it, or without a
// browser to launch, the output is {"skip": "<reason>"}.
import { readFileSync } from "node:fs";
import { createServer } from "node:http";
import { createRequire } from "node:module";

const require = createRequire(import.meta.url);
let chromium;
try {
  ({ chromium } = require(process.env.PLAYWRIGHT_PATH ?? "playwright"));
} catch {
  console.log(JSON.stringify({ skip: "playwright is not installed" }));
  process.exit(0);
}

const view = readFileSync(process.argv[2], "utf8");
const HOST = `<!DOCTYPE html><html><body style="margin:0">
<iframe id="view" src="/view.html" style="border:0;width:100%;height:100vh"></iframe>
<script>
window.log = [];
// Answers to the view tool wait while holdView is set, and replay answers while holdReplay
// is; release() and releaseReplay() send them.
window.holdView ??= false;
window.holdReplay ??= false;
const held = [], heldReplays = [];
window.release = () => { window.holdView = false; held.splice(0).forEach((send) => send()); };
window.releaseReplay = () => { window.holdReplay = false; heldReplays.splice(0).forEach((send) => send()); };
// A host message, as when the model calls the tool again.
window.sendHost = (message) => send(message);
const frame = document.getElementById("view");
const send = (message) => frame.contentWindow.postMessage({ jsonrpc: "2.0", ...message }, "*");
const fx = () => window.fixtures;
function answer(message) {
  const { method, params } = message;
  if (method === "ui/initialize") return { hostContext: { theme: "light", displayMode: window.displayMode ?? "inline", availableDisplayModes: ["inline", "fullscreen"], toolInfo: { tool: { name: "kitaru_experiment_view" } } } };
  if (method !== "tools/call") return {};
  const request = params.arguments.request;
  if (!request.operation) return { structuredContent: { ok: true, data: fx().views[fx().first] } };
  const data = request.operation === "replay_detail" ? trim(fx().replays[request.replay_id])
    : request.operation === "list_experiments" ? fx().experiments
    : fx().views[request.experiment_run_id + "|" + (request.compare_run_id ?? "")];
  return { structuredContent: { ok: true, data } };
}
// With window.evaluators set, replays carry only that many evaluations.
const trim = (detail) => (window.evaluators ? { ...detail, evaluations: detail.evaluations.slice(0, window.evaluators) } : detail);
window.addEventListener("message", (event) => {
  if (event.source !== frame.contentWindow) return;
  const message = event.data;
  window.log.push(message);
  if (message.method === "ui/notifications/initialized") {
    send({ method: "ui/notifications/tool-input", params: { arguments: { workspace: "a", request: { experiment_id: "demo" } } } });
    send({ method: "ui/notifications/tool-result", params: { structuredContent: { ok: true, data: window.firstView ?? fx().views[fx().first] } } });
  }
  if (message.id == null || !message.method) return;
  const reply = () => send({ id: message.id, result: answer(message) });
  const operation = message.method === "tools/call" ? message.params.arguments.request.operation ?? "view" : null;
  if (window.holdView && operation === "view") held.push(reply);
  else if (window.holdReplay && operation === "replay_detail") heldReplays.push(reply);
  else setTimeout(reply, 0);
});
</script></body></html>`;

const server = createServer((req, res) => {
  const body = req.url.startsWith("/view.html") ? view : req.url.startsWith("/host.html") ? HOST : null;
  res.writeHead(body ? 200 : 404, { "content-type": "text/html" });
  res.end(body ?? "");
});
await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
const base = `http://127.0.0.1:${server.address().port}`;

let browser;
try {
  browser = await chromium.launch();
} catch (error) {
  server.close();
  console.log(JSON.stringify({ skip: `no browser: ${String(error).split("\n")[0]}` }));
  process.exit(0);
}
const out = {};
const errors = [];
// Each scenario gets its own context, so no host setup, fixture or page state carries over.
// The brand fonts are refused, as a host without the font origin would: the kit's metric-matched
// fallback faces then lay out every run the same way, online or not.
const contexts = [];
const newPage = async (width, height = 900) => {
  const context = await browser.newContext({ viewport: { width, height }, reducedMotion: "reduce" });
  contexts.push(context);
  await context.route("https://fonts.gstatic.com/**", (route) => route.abort());
  const page = await context.newPage();
  page.on("pageerror", (e) => errors.push(String(e)));
  return page;
};
try {
  // The demo answers the same operations the server does, so it supplies the host's data.
  const demoPage = await newPage(760);
  await demoPage.goto(`${base}/view.html?demo=1`);
  const fixtures = await demoPage.evaluate(() => {
    const demo = buildDemo();
    const id = (n) => demo.runs.find((r) => r.summary.number === n).summary.id;
    const views = {};
    for (const [a, b] of [[14, 12], [13, 12], [12, 14], [14, null], [13, null], [12, null]]) {
      views[`${id(a)}|${b ? id(b) : ""}`] = demo.view(id(a), b ? id(b) : null);
    }
    const replays = {};
    for (const run of demo.runs) for (const r of run.replays) replays[r.id] = demo.replayDetail(r.id);
    return { views, replays, experiments: { experiments: demo.experiments, truncated: false }, first: `${id(14)}|${id(12)}` };
  });

  const openHost = async (width, setup = {}, height = 900, data = fixtures) => {
    const page = await newPage(width, height);
    await page.addInitScript(([f, extra]) => { window.fixtures = f; Object.assign(window, extra); }, [data, setup]);
    await page.goto(`${base}/host.html`);
    const frame = page.frames().find((f) => f.url().endsWith("/view.html"));
    await frame.waitForSelector('[data-section="replays"] .mcp-table-row');
    return { page, frame };
  };
  const calls = (page, operation) => page.evaluate((op) => window.log.filter((m) => m.method === "tools/call"
    && (m.params.arguments.request.operation ?? "view") === op).length, operation);
  const openReplay = (frame, n = 3) => frame.click(`[data-section="replays"] .mcp-table-row:nth-of-type(${n}) .mcp-table-row__chevron`);

  // Size reports start after the handshake.
  let { page, frame } = await openHost(760);
  await page.waitForFunction(() => window.log.some((m) => m.method === "ui/notifications/size-changed"));
  const order = await page.evaluate(() => window.log.map((m) => m.method ?? null));
  out.size = {
    initialized: order.indexOf("ui/notifications/initialized"),
    firstSize: order.indexOf("ui/notifications/size-changed"),
    reports: order.filter((m) => m === "ui/notifications/size-changed").length,
  };

  // Every section on screen, and the comparison chart agrees with its figure.
  out.sections = await frame.evaluate(() => [...document.querySelectorAll(".mcp-section")]
    .filter((n) => n.getBoundingClientRect().height > 0).map((n) => n.querySelector(".mcp-section-head__title").textContent));
  out.groundedness = await frame.evaluate(() => {
    const row = [...document.querySelectorAll('[data-section="comparison"] .mcp-table-row')].find((r) => r.textContent.includes("groundedness"));
    const cells = row.querySelectorAll('[role="cell"].mcp-table-cell');
    return { candidate: cells[2].textContent, chart: cells[4].textContent };
  });

  // Screen readers pair each cell with the header above it: the disclosure lane has a header of
  // its own, and an open row's details come after every data column.
  await frame.click('[data-section="comparison"] .mcp-table-row .mcp-table-row__chevron');
  out.columns = await frame.evaluate(() => [...document.querySelectorAll(".ev-table")].map((table) => {
    const heads = table.querySelectorAll(':scope > .mcp-table-header > [role="columnheader"]').length;
    const rows = [...table.querySelectorAll(':scope > .mcp-table-row')].map((row) => {
      const cells = [...row.children].filter((c) => c.getAttribute("role") === "cell");
      return { cells: cells.length, detailLast: !row.querySelector(":scope > .mcp-table-row__detail") || cells.at(-1).classList.contains("mcp-table-row__detail") };
    });
    return { heads, lane: table.querySelector(":scope > .mcp-table-header > .mcp-table-header__lane")?.textContent ?? null,
      aligned: rows.every((r) => r.cells - (r.detailLast ? 1 : 0) === heads), detailLast: rows.every((r) => r.detailLast) };
  }));

  // Run picker, keyboard only: a select-only combobox whose trigger keeps focus.
  await frame.focus("#pick-run");
  await page.keyboard.press("ArrowDown");
  out.picker = await frame.evaluate(() => {
    const trigger = document.getElementById("pick-run");
    const active = trigger.getAttribute("aria-activedescendant");
    return {
      role: trigger.getAttribute("role"),
      expanded: trigger.getAttribute("aria-expanded"),
      focused: document.activeElement === trigger,
      activeIsSelected: Boolean(active) && document.getElementById(active)?.getAttribute("aria-selected") === "true",
      name: trigger.getAttribute("aria-labelledby").split(" ").map((id) => document.getElementById(id).textContent).join(" "),
    };
  });
  await page.keyboard.press("ArrowDown");
  await page.keyboard.press("Enter");
  await page.waitForFunction(() => window.log.some((m) => m.method === "tools/call" && m.params.arguments.request.operation === "run_detail"));
  out.picker.loaded = await page.evaluate(() => window.log.filter((m) => m.method === "tools/call" && m.params.arguments.request.operation)
    .map((m) => m.params.arguments.request.operation));

  // Narrow frame: every evaluator column stays reachable by scrolling.
  ({ page, frame } = await openHost(600));
  out.narrow = await frame.evaluate(() => {
    const scroller = document.querySelector('[data-section="replays"] .mcp-table-scroll');
    const heads = [...scroller.querySelectorAll('.mcp-table-header [role="columnheader"]')].filter((c) => getComputedStyle(c).display !== "none");
    const left = scroller.getBoundingClientRect().left;
    return {
      columns: heads.map((c) => c.textContent).filter((t) => t !== "Details"),
      reachable: heads.every((c) => c.getBoundingClientRect().right - left <= scroller.scrollWidth + 1),
      identity: scroller.querySelector('.mcp-table-row [data-lead]').getBoundingClientRect().width,
    };
  });

  // Wide frame: the side panel takes focus and keeps it while the replay is held, then loads.
  ({ page, frame } = await openHost(1200, { holdReplay: true }));
  await openReplay(frame);
  await frame.waitForFunction(() => document.querySelector("#drawer [data-role=body]")?.getAttribute("aria-busy") === "true");
  const loading = await frame.evaluate(() => ({ id: document.activeElement.id, busy: document.querySelector("#drawer [data-role=body]").getAttribute("aria-busy") }));
  await page.evaluate(() => window.releaseReplay());
  await frame.waitForSelector("#drawer .ev-sessions");
  out.drawer = await frame.evaluate((before) => {
    const chevron = document.querySelector('[data-section="replays"] .mcp-table-row:nth-of-type(3) .mcp-table-row__chevron');
    const title = document.querySelector('#drawer [data-role="title"]');
    return { before, after: document.activeElement.id, connected: document.activeElement.isConnected, controls: chevron.getAttribute("aria-controls"),
      title: title.textContent, titleWhole: title.scrollWidth <= title.clientWidth };
  }, loading);

  // Every missing value reads in the faint foreground, whichever cell or fact it sits in.
  await frame.click('[data-section="comparison"] .mcp-table-row .mcp-table-row__chevron');
  await frame.waitForSelector('[data-section="comparison"] .mcp-table-row[aria-expanded="true"] .ev-detail');
  out.missing = await frame.evaluate(() => {
    const probe = document.querySelector(".mcp-app").appendChild(document.createElement("span"));
    probe.style.color = "var(--faint-foreground)";
    const faint = getComputedStyle(probe).color;
    probe.remove();
    const dashes = [...document.querySelectorAll(".mcp-app *")]
      .filter((el) => el.childElementCount === 0 && el.textContent.trim() === "—" && el.getClientRects().length);
    return { count: dashes.length, other: dashes.filter((el) => getComputedStyle(el).color !== faint).map((el) => el.parentElement.className) };
  });

  // Another workspace's result arrives as text only, and the view's own read of it is held:
  // nothing from the first workspace can be opened meanwhile, and an open menu closes.
  ({ page, frame } = await openHost(760));
  const replayId = await frame.evaluate(() => document.querySelector('[data-section="replays"] .mcp-table-row').dataset.key);
  await frame.focus("#pick-run");
  await page.keyboard.press("ArrowDown");
  await frame.waitForSelector("#run-menu:not([hidden])");
  await page.evaluate(() => {
    window.holdView = true;
    window.sendHost({ method: "ui/notifications/tool-input", params: { arguments: { workspace: "b", request: { experiment_id: "demo" } } } });
    window.sendHost({ method: "ui/notifications/tool-result", params: { content: [{ type: "text", text: "Experiment demo." }] } });
  });
  await frame.waitForFunction(() => document.getElementById("view").hidden);
  await page.waitForFunction(() => window.log.filter((m) => m.method === "tools/call").some((m) => m.params.arguments.workspace === "b"));
  const during = await frame.evaluate((id) => {
    const chevron = document.querySelector(`[data-key="${id}"] .mcp-table-row__chevron`);
    chevron?.click();
    return {
      viewHidden: document.getElementById("view").hidden, pickersHidden: document.getElementById("pickers").hidden, drawerHidden: document.getElementById("drawer").hidden,
      menuExpanded: document.getElementById("pick-run").getAttribute("aria-expanded"),
    };
  }, replayId);
  await frame.waitForFunction(() => document.getElementById("run-menu").hidden);
  const replayCalls = await calls(page, "replay_detail");
  await page.evaluate(() => window.release());
  await frame.waitForSelector('#view:not([hidden]) [data-section="replays"] .mcp-table-row');
  const refetch = await page.evaluate(() => window.log.filter((m) => m.method === "tools/call").map((m) => m.params.arguments.workspace));
  out.scopeSwitch = { ...during, replayCalls, refetch };

  // Nested replay tables at 640: values and deltas stay inside their cells, and the table
  // scrolls instead of clipping, with one evaluator or four.
  const spills = () => {
    const spilled = [];
    for (const cell of document.querySelectorAll('.mcp-table-row > [role="cell"].mcp-table-cell')) {
      const box = cell.getBoundingClientRect();
      if (!box.width) continue;
      for (const part of cell.querySelectorAll("*")) {
        // A part cut short by a clipping box inside the cell does not spill.
        let clipped = false;
        for (let n = part.parentElement; n && n !== cell; n = n.parentElement) if (getComputedStyle(n).overflowX !== "visible") clipped = true;
        const r = part.getBoundingClientRect();
        if (!clipped && r.width && (r.right > box.right + 1 || r.left < box.left - 1)) { spilled.push(part.textContent); break; }
      }
    }
    return spilled;
  };
  out.nested = {};
  for (const count of [1, 4]) {
    const view = structuredClone(fixtures.views[fixtures.first]);
    for (const detail of [view.run, view.compare_run]) detail.evaluations = detail.evaluations.slice(0, count);
    for (const reading of ["shared", "all"]) view.comparison[reading] = view.comparison[reading].slice(0, count);
    ({ page, frame } = await openHost(640, { evaluators: count, firstView: view }));
    await openReplay(frame);
    await frame.waitForSelector(".ev-evals .mcp-table-row");
    out.nested[count] = await frame.evaluate((spilledFrom) => [...document.querySelectorAll(".ev-evals, .ev-sessions")].map((table) => {
      const scroller = table.parentElement;
      const delta = table.querySelector('.mcp-table-row [data-col="delta"]');
      const spilled = new Function(`return (${spilledFrom})`)()().filter((text) => table.textContent.includes(text));
      return {
        overflow: spilled,
        clipped: table.scrollWidth > table.clientWidth + 1,
        scrolls: scroller.scrollWidth >= table.getBoundingClientRect().width - 1,
        delta: delta ? delta.getBoundingClientRect().width : null,
      };
    }), spills.toString());
  }

  // A long label at 760 stays inside its cell in every table, cut short in rows and whole in
  // open details.
  const LONG = "requires_manual_investigation";
  const long = JSON.parse(JSON.stringify(fixtures).replaceAll("empathetic", LONG));
  ({ page, frame } = await openHost(760, {}, 900, long));
  await frame.evaluate(() => [...document.querySelectorAll('[data-section="comparison"] .mcp-table-row')]
    .find((r) => r.textContent.includes("resolution_tone")).querySelector(".mcp-table-row__chevron").click());
  await openReplay(frame, 8);
  await frame.waitForSelector(".ev-evals .mcp-table-row");
  out.longLabels = await frame.evaluate(([spilledFrom, label]) => {
    const spilled = new Function(`return (${spilledFrom})`)()();
    const whole = [...document.querySelectorAll(".mcp-table-row__detail .mcp-tag")].filter((t) => t.textContent === label && t.getClientRects().length);
    const cut = [...document.querySelectorAll(".ev-figure .mcp-tag")].filter((t) => t.textContent === label);
    return {
      spilled,
      wholeInDetails: whole.length > 0 && whole.every((t) => t.scrollWidth <= t.clientWidth + 1),
      cutInRows: cut.length > 0 && cut.every((t) => t.scrollWidth > t.clientWidth && t.title.startsWith(label)),
    };
  }, [spills.toString(), LONG]);

  // A run's per-replay table shows five rows whole and scrolls only from the sixth.
  out.perReplay = {};
  const single = Object.keys(fixtures.views).find((k) => k.startsWith(fixtures.first.split("|")[0]) && k.endsWith("|"));
  for (const count of [5, 6]) {
    const view = structuredClone(fixtures.views[single]);
    view.run.replays = view.run.replays.slice(0, count);
    for (const row of view.run.evaluations) row.replays = row.replays.slice(0, count);
    ({ page, frame } = await openHost(760, { firstView: view }));
    await frame.click('[data-section="evaluations"] .mcp-table-row .mcp-table-row__chevron');
    await frame.waitForSelector(".ev-sub .mcp-table-row");
    out.perReplay[count] = await frame.evaluate(() => {
      const table = document.querySelector(".ev-sub");
      return { rows: table.querySelectorAll(":scope > .mcp-table-row").length, scrolls: table.scrollHeight > table.clientHeight + 1 };
    });
  }

  // A short frame: the run menu fits the space it opens into, and keys move inside it
  // without scrolling the frame.
  ({ page, frame } = await openHost(760, {}, 260));
  await frame.focus("#pick-run");
  await page.keyboard.press("ArrowDown");
  await frame.waitForSelector("#run-menu:not([hidden])");
  const scrolled = await frame.evaluate(() => document.scrollingElement.scrollTop);
  await page.keyboard.press("End");
  out.shortMenu = await frame.evaluate((before) => {
    const menu = document.getElementById("run-menu").getBoundingClientRect();
    return { top: menu.top, bottom: menu.bottom, height: innerHeight, frameScrolled: document.scrollingElement.scrollTop - before };
  }, scrolled);

  // A short fullscreen frame: the side panel fits it and scrolls inside.
  ({ page, frame } = await openHost(1200, { displayMode: "fullscreen" }, 320));
  await openReplay(frame);
  await frame.waitForSelector("#drawer .ev-sessions");
  out.shortDrawer = await frame.evaluate(() => ({ bottom: document.getElementById("drawer").getBoundingClientRect().bottom, height: innerHeight }));
} finally {
  await Promise.all(contexts.map((c) => c.close()));
  await browser.close();
  server.close();
}
out.errors = errors;
console.log(JSON.stringify(out));

// Runs the insight report viewer in real Chromium (Playwright) inside a host
// page that speaks MCP Apps, and prints observations as JSON.
// Usage: node insight_view_browser.mjs <insight_view.html>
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
window.sendHost = (message) => send(message);
const frame = document.getElementById("view");
const send = (message) => frame.contentWindow.postMessage({ jsonrpc: "2.0", ...message }, "*");
function answer(message) {
  const { method, params } = message;
  if (method === "ui/initialize") {
    return { hostContext: { theme: window.hostTheme ?? "light", displayMode: window.displayMode ?? "inline", availableDisplayModes: ["inline", "fullscreen"], toolInfo: { tool: { name: "kitaru_insight_view" } } } };
  }
  if (method !== "tools/call") return {};
  const req = params.arguments.request;
  const fx = window.fixtures;
  const data = req.operation === "session_detail" ? fx.sessions[req.session_id]
    : req.operation === "list_insights" ? (req.status ? { ...fx.list, reports: fx.list.reports.filter((r) => r.status === req.status) } : fx.list)
    : req.operation === "insight_detail" ? { ...fx.views[req.insight_id], status_filter: req.status ?? null, reports: req.status ? fx.list.reports.filter((r) => r.status === req.status) : fx.list.reports }
    : fx.views[fx.first];
  return { structuredContent: { ok: true, data } };
}
window.addEventListener("message", (event) => {
  if (event.source !== frame.contentWindow) return;
  const message = event.data;
  window.log.push(message);
  if (message.method === "ui/notifications/initialized") {
    send({ method: "ui/notifications/tool-input", params: { arguments: { workspace: "a", request: {} } } });
    send({ method: "ui/notifications/tool-result", params: { structuredContent: { ok: true, data: window.fixtures.views[window.fixtures.first] } } });
  }
  if (message.id == null || !message.method) return;
  setTimeout(() => send({ id: message.id, result: answer(message) }), 0);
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
  const demoPage = await newPage(1280);
  await demoPage.goto(`${base}/view.html?demo=1`);
  await demoPage.waitForSelector(".iv-finding");
  const fixtures = await demoPage.evaluate(() => {
    const demo = buildDemo();
    const v1 = demo.view("22222222-2222-4222-8222-222222222221");
    const v2 = demo.view("22222222-2222-4222-8222-222222222222");
    const sessions = {};
    for (const id of [
      "33333333-3333-4333-8333-333333333301",
      "33333333-3333-4333-8333-333333333302",
      "33333333-3333-4333-8333-333333333303",
      "33333333-3333-4333-8333-333333333304",
    ]) sessions[id] = demo.session(id);
    return {
      first: v1.insight.id,
      views: { [v1.insight.id]: v1, [v2.insight.id]: v2 },
      list: demo.list(),
      sessions,
    };
  });

  const openHost = async (width, setup = {}, height = 900) => {
    const page = await newPage(width, height);
    await page.addInitScript(([f, extra]) => { window.fixtures = f; Object.assign(window, extra); }, [fixtures, setup]);
    await page.goto(`${base}/host.html`);
    const frame = page.frames().find((f) => f.url().endsWith("/view.html"));
    await frame.waitForSelector(".iv-finding");
    return { page, frame };
  };

  // Inline host: size reports start after handshake, all artifact types render, inline drill-down opens
  let { page, frame } = await openHost(800);
  await page.waitForFunction(() => window.log.some((m) => m.method === "ui/notifications/size-changed"));
  const order = await page.evaluate(() => window.log.map((m) => m.method ?? null));
  out.size = {
    initialized: order.indexOf("ui/notifications/initialized"),
    firstSize: order.indexOf("ui/notifications/size-changed"),
    reports: order.filter((m) => m === "ui/notifications/size-changed").length,
  };
  out.artifactTypes = await frame.evaluate(() => [...new Set([...document.querySelectorAll("[data-artifact-type]")].map((n) => n.dataset.artifactType))].sort());
  await frame.click(".iv-cell-link");
  await frame.waitForSelector('.iv-inline-session [data-role="session-title"]');
  await frame.waitForFunction(() => document.querySelector('.iv-inline-session [data-role="session-title"]')?.textContent === "Session #1042");
  out.inlineSession = await frame.evaluate(() => ({
    inlineOpen: Boolean(document.querySelector(".iv-inline-session")),
    drawerHidden: document.getElementById("drawer").hidden,
    title: document.querySelector('.iv-inline-session [data-role="session-title"]')?.textContent ?? null,
    focusInPanel: Boolean(document.activeElement?.closest(".iv-inline-session")),
  }));
  await page.keyboard.press("Escape");
  await frame.waitForFunction(() => !document.querySelector(".iv-inline-session"));
  out.inlineSession.closedOnEscape = true;
  out.inlineSession.focusReturnedToOpener = await frame.evaluate(() => Boolean(document.activeElement?.classList?.contains("iv-cell-link")));

  // Status filter -> "archived" shows empty state; "reviewed" opens reviewed report and keeps status selected
  await frame.click("#pick-status");
  await frame.click('#status-menu [data-value="archived"]');
  await frame.waitForFunction(() => document.getElementById("report-root").textContent.includes("No archived insight reports"));
  out.statusFilter = {
    emptyShown: await frame.evaluate(() => document.getElementById("report-root").textContent.includes("No archived insight reports")),
  };
  await frame.click("#pick-status");
  await frame.click('#status-menu [data-value="reviewed"]');
  await frame.waitForSelector('[data-artifact-type="future_custom_visual"]');
  out.statusFilter.reviewedKept = await frame.evaluate(() => document.getElementById("pick-status").textContent.includes("Reviewed"));
  out.switched = await frame.evaluate(() => ({
    title: document.querySelector(".iv-head__title")?.textContent ?? "",
    hasUnknownCard: Boolean(document.querySelector(".iv-unknown")),
  }));

  // Wide fullscreen host (>= 1120px) in dark mode: side panel drawer opens, keeps focus on load, Escape closes & returns focus
  ({ page, frame } = await openHost(1280, { hostTheme: "dark", displayMode: "fullscreen" }, 840));
  await frame.click(".iv-cell-link");
  await frame.waitForFunction(() => document.querySelector('#drawer [data-role="session-title"]')?.textContent === "Session #1042");
  out.wideDrawer = await frame.evaluate(() => ({
    theme: document.documentElement.dataset.theme,
    panelLayout: document.getElementById("frame").getAttribute("data-panel-layout"),
    drawerVisible: !document.getElementById("drawer").hidden,
    drawerWidth: Math.round(document.getElementById("drawer").getBoundingClientRect().width),
    inlineCount: document.querySelectorAll(".iv-inline-session").length,
    title: document.querySelector('#drawer [data-role="session-title"]')?.textContent ?? null,
    focusInDrawer: Boolean(document.activeElement?.closest("#drawer")),
  }));
  await page.keyboard.press("Escape");
  await frame.waitForFunction(() => document.getElementById("drawer").hidden);
  out.wideDrawer.closedOnEscape = true;
  out.wideDrawer.focusReturnedToOpener = await frame.evaluate(() => Boolean(document.activeElement?.classList?.contains("iv-cell-link")));
} finally {
  await Promise.all(contexts.map((c) => c.close()));
  await browser.close();
  server.close();
}

out.errors = errors;
console.log(JSON.stringify(out));

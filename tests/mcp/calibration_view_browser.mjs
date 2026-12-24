// Runs the calibration workbench in a real Chromium browser via Playwright,
// verifying layout, responsive version rail vs compact picker, light & dark
// themes, interactive labeling, code diff, and optional screenshot capture.
//
// Usage: node calibration_view_browser.mjs <calibration_view.html> [--screenshots <dir>]
import { mkdirSync, readFileSync } from "node:fs";
import { createServer } from "node:http";
import { createRequire } from "node:module";
import { join } from "node:path";

const require = createRequire(import.meta.url);
let chromium;
try {
  ({ chromium } = require(process.env.PLAYWRIGHT_PATH ?? "playwright"));
} catch {
  console.log(JSON.stringify({ skip: "playwright is not installed" }));
  process.exit(0);
}

const viewPath = process.argv[2];
const shotIdx = process.argv.indexOf("--screenshots");
const shotDir = shotIdx !== -1 ? process.argv[shotIdx + 1] : null;
if (shotDir) mkdirSync(shotDir, { recursive: true });

const view = readFileSync(viewPath, "utf8");
const server = createServer((req, res) => {
  const path = (req.url || "").split("?")[0];
  res.writeHead(path === "/view.html" ? 200 : 404, { "content-type": "text/html; charset=utf-8" });
  res.end(path === "/view.html" ? view : "");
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

const errors = [];
const contexts = [];
const newPage = async (width, height = 900, colorScheme = "light") => {
  const context = await browser.newContext({ viewport: { width, height }, colorScheme, reducedMotion: "reduce" });
  contexts.push(context);
  await context.route("https://fonts.gstatic.com/**", (route) => route.abort());
  const page = await context.newPage();
  page.on("pageerror", (e) => errors.push(String(e)));
  return page;
};

const out = {};
try {
  // 1. Wide fullscreen light (>=1120px): version rail visible, agreement + Wilson CI rendered
  const wide = await newPage(1280, 920, "light");
  await wide.goto(`${base}/view.html?demo=1`);
  await wide.waitForSelector(".cal-results-headline");
  out.wideLight = await wide.evaluate(() => ({
    railVisible: getComputedStyle(document.getElementById("version-rail")).display !== "none",
    pickerHidden: getComputedStyle(document.querySelector(".cal-version-picker")).display === "none",
    headline: document.querySelector(".cal-results-headline")?.textContent || "",
    wilsonShown: Array.from(document.querySelectorAll(".cal-agree-ci")).some((el) => (el.textContent || "").includes("70–97%")),
    needsText: document.getElementById("needs-bar")?.textContent || "",
    tabLabels: Array.from(document.querySelectorAll('[role="tab"]')).map((el) => el.textContent || ""),
    noHardcodedCloud: !document.documentElement.innerHTML.includes("https://cloud.zenml.io"),
  }));
  if (shotDir) await wide.screenshot({ path: join(shotDir, "01-wide-light-results.png"), fullPage: true });

  // 2. Wide fullscreen dark: Disagreements + real session review drawer open
  const wideDark = await newPage(1280, 920, "dark");
  await wideDark.goto(`${base}/view.html?demo=1&tab=disagreements&session=disagreement`);
  await wideDark.waitForSelector(".cal-drawer:not([hidden])");
  out.wideDarkDisagreements = await wideDark.evaluate(() => ({
    theme: document.getElementById("app").dataset.theme,
    drawerOpen: !document.getElementById("drawer").hidden,
    drawerText: document.getElementById("drawer").textContent || "",
    groupsCount: document.querySelectorAll(".cal-rc-group").length,
  }));
  if (shotDir) await wideDark.screenshot({ path: join(shotDir, "02-wide-dark-disagreements-drawer.png"), fullPage: true });

  // 3. Inline (<1120px) light: Review tab with session labeling & unsaved pick + failure output
  const inlineReview = await newPage(820, 920, "light");
  await inlineReview.goto(`${base}/view.html?demo=1&tab=review&session=first`);
  await inlineReview.waitForSelector("#inline-session-pane:not([hidden])");
  await inlineReview.click('.cal-verdict-btn[data-choice="fail"]');
  out.inlineReview = await inlineReview.evaluate(() => ({
    railHidden: getComputedStyle(document.getElementById("version-rail")).display === "none",
    pickerVisible: getComputedStyle(document.querySelector(".cal-version-picker")).display !== "none",
    inlinePaneVisible: !document.getElementById("inline-session-pane").hidden,
    inlineText: document.getElementById("inline-session-pane").textContent || "",
  }));
  if (shotDir) await inlineReview.screenshot({ path: join(shotDir, "03-inline-light-review-labeling.png"), fullPage: true });

  // 4. Wide light: Changes & unified code diff tab
  const diffPage = await newPage(1280, 900, "light");
  await diffPage.goto(`${base}/view.html?demo=1&tab=draft`);
  await diffPage.waitForSelector(".cal-diff");
  out.changesDiff = await diffPage.evaluate(() => ({
    diffText: document.querySelector(".cal-diff")?.textContent || "",
    addedLines: document.querySelectorAll('.cal-diff__line[data-kind="add"]').length,
    removedLines: document.querySelectorAll('.cal-diff__line[data-kind="del"]').length,
  }));
  if (shotDir) await diffPage.screenshot({ path: join(shotDir, "04-wide-light-changes-diff.png"), fullPage: true });

  // 5. Inline dark: Read-only hosted mode + Auto-calibrate progress
  const readonlyPage = await newPage(820, 900, "dark");
  await readonlyPage.goto(`${base}/view.html?demo=1&scenario=readonly`);
  await readonlyPage.waitForSelector("#readonly-notice:not([hidden])");
  out.readonlyHosted = await readonlyPage.evaluate(() => ({
    noticeText: document.getElementById("readonly-notice")?.textContent || "",
    badgeText: document.getElementById("mode-badge")?.textContent || "",
    brandHref: document.getElementById("brand")?.getAttribute("href") || "",
  }));
  if (shotDir) await readonlyPage.screenshot({ path: join(shotDir, "05-inline-dark-readonly-hosted.png"), fullPage: true });

  // 6. Auto-calibrating live state screenshot (wide light)
  const autoPage = await newPage(1280, 900, "light");
  await autoPage.goto(`${base}/view.html?demo=1&scenario=auto`);
  await autoPage.waitForSelector(".cal-auto");
  out.autoCalibrate = await autoPage.evaluate(() => ({
    autoTitle: document.querySelector(".cal-auto__title")?.textContent || "",
    activeOrb: Boolean(document.querySelector('.cal-orb[data-active="true"]')),
  }));
  if (shotDir) await autoPage.screenshot({ path: join(shotDir, "06-wide-light-auto-calibrate.png"), fullPage: true });

  const review = await newPage(1280);
  await review.goto(`${base}/view.html?demo=1`);
  await review.locator("#tab-review").click();
  await review.locator(".cal-sessions-table").waitFor({ state: "attached" });
  const reviewPanel = review.locator("#panel-main");
  out.reviewTab = {
    afterClick: await reviewPanel.isVisible(),
    labeledBy: await reviewPanel.getAttribute("aria-labelledby"),
  };
  await review.locator("#tab-review").press("Home");
  out.reviewTab.resultsAfterKeyboard = await review.locator(".cal-results-headline").isVisible();
  await review.locator("#tab-results").press("ArrowRight");
  out.reviewTab.afterKeyboard = await reviewPanel.isVisible();
  await review.locator("#tab-review").click();
  out.reviewTab.afterClickingSelected = await reviewPanel.isVisible();

  // Start directly on Review so this write regression is independent of tab activation.
  const reject = await newPage(1280);
  await reject.goto(`${base}/view.html?demo=1&tab=review`);
  const rejectedRow = reject.locator(".cal-sessions-table .mcp-table-row").filter({ hasText: "Expired 45-day jacket return" });
  await rejectedRow.getByRole("button", { name: "Review" }).click();
  const drawer = reject.locator("#drawer");
  const rejectButton = drawer.getByRole("button", { name: "Reject proposal for policy_accuracy" });
  await rejectButton.click();
  await reject.getByRole("button", { name: "Confirm 1 visible proposal" }).waitFor({ state: "hidden" });
  await drawer.getByText("outside_return_window", { exact: false }).first().waitFor();
  out.rejectProposal = {
    stillProposed: await rejectButton.isVisible(),
    rowUnlabeled: await rejectedRow.getByText("Unlabeled", { exact: true }).isVisible(),
    otherProposalPreserved: await reject.locator("#tab-review").innerText(),
  };

  out.errors = errors;
} finally {
  for (const ctx of contexts) await ctx.close();
  await browser.close();
  server.close();
}

console.log(JSON.stringify(out));

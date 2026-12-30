// Sample experiment data for browser tests and local preview of experiment_view.html.
// Kept outside the production HTML so users never download demo fixtures or a second
// copy of the comparison logic.
const LABEL_TYPES = ["str", "categorical"];
const isLabelType = (type) => LABEL_TYPES.includes(type);
const isClose = (a, b) => Math.abs(a - b) <= 1e-9 * Math.max(1, Math.abs(a), Math.abs(b));
const byCodePoint = (a, b) => {
  const [x, y] = [Array.from(a), Array.from(b)];
  for (let i = 0; i < Math.min(x.length, y.length); i++) {
    const d = x[i].codePointAt(0) - y[i].codePointAt(0);
    if (d) return d;
  }
  return x.length - y.length;
};
const sortedLabels = (counts) => Object.entries(counts || {}).sort((a, b) => b[1] - a[1] || byCodePoint(a[0], b[0]));
const verdictOf = (v) => v?.passed ?? null;
const passNumber = (v) => (v?.passed == null ? null : Number(v.passed));
const scoreNumber = (v) => (v?.score != null ? Number(v.score) : passNumber(v));

function compareMetric(left, right, leftPassRate = null, rightPassRate = null) {
  const judged = leftPassRate == null || rightPassRate == null || isClose(leftPassRate, rightPassRate) ? null
    : rightPassRate > leftPassRate ? "improved" : "regressed";
  if (left == null && right == null) return { verdict: judged ?? "unchanged" };
  if (left == null || right == null) return { verdict: judged ?? "changed" };
  if (isClose(left, right)) return { verdict: judged ?? "unchanged" };
  const delta = right - left;
  return { verdict: judged ?? "changed", delta, ...(left === 0 ? {} : { ratio: delta / Math.abs(left) }) };
}

function compareValues(type, left, right) {
  if (!left || !right) return { verdict: "not_compared" };
  const leftPass = passNumber(left), rightPass = passNumber(right);
  if (!isLabelType(type)) return compareMetric(scoreNumber(left), scoreNumber(right), leftPass, rightPass);
  const delta = compareMetric(leftPass, rightPass, leftPass, rightPass);
  return delta.verdict === "improved" || delta.verdict === "regressed"
    ? delta
    : { verdict: (left.value ?? null) === (right.value ?? null) ? "unchanged" : "changed" };
}

export function buildDemo() {
  let seed = 20261215;
  const random = () => { seed = (seed * 1664525 + 1013904223) % 4294967296; return seed / 4294967296; };
  const hex = (n) => Array.from({ length: n }, () => Math.floor(random() * 16).toString(16)).join("");
  const id = () => `${hex(8)}-${hex(4)}-4${hex(3)}-a${hex(3)}-${hex(12)}`;
  const round = (x) => Math.round(x * 1000) / 1000;
  const around = (mean, spread, count) => {
    const noise = Array.from({ length: count }, () => (random() - 0.5) * spread);
    const shift = noise.reduce((a, b) => a + b, 0) / count;
    const scores = noise.map((x) => round(mean + x - shift));
    scores[count - 1] = round(mean * count - scores.slice(0, -1).reduce((a, b) => a + b, 0));
    return scores;
  };
  const tones = (counts) => Object.entries(counts).flatMap(([label, count]) => Array(count).fill(label)).sort(() => random() - 0.5);
  const recordings = Array.from({ length: 26 }, (_, i) => ({ id: id(), number: 1042 + i }));
  const EVALUATORS = [
    { name: "policy_accuracy", data_type: "float", evaluator_name: "refund_policy_judge", evaluator_version: 3, target: 0.75 },
    { name: "groundedness", data_type: "bool", evaluator_name: "groundedness_check", evaluator_version: 2 },
    { name: "latency_score", data_type: "float", evaluator_name: "latency_budget", evaluator_version: 1, target: 0.8 },
    { name: "resolution_tone", data_type: "categorical", evaluator_name: "tone_classifier", evaluator_version: 4 },
  ];
  const keyOf = (e) => `${e.name}|${e.data_type}|${e.evaluator_name}@${e.evaluator_version}`;
  const WHY = {
    policy_accuracy: ["Quoted the 30-day window but skipped the restocking fee exception.", "Applied the refund window and the fee exception as the policy states."],
    groundedness: ["Cited a clause that is not in the retrieved policy text.", "Every claim traces to the retrieved policy text."],
    latency_score: ["Answered inside the latency budget.", "Two extra tool calls pushed the answer past the latency budget."],
    resolution_tone: ["Short and procedural; did not acknowledge the customer's frustration.", "Acknowledged the delay, then gave the next step."],
  };
  const recorded = {
    policy_accuracy: [...around(0.781, 0.24, 24), 0.79, 0.74], groundedness: Array.from({ length: 26 }, (_, i) => ![2, 7, 11, 16, 21].includes(i)),
    latency_score: [...around(0.833, 0.2, 24), 0.85, 0.8], resolution_tone: [...tones({ neutral: 11, empathetic: 7, curt: 4, formal: 2 }), "neutral", "curt"],
  };
  const value = (e, raw) => (raw == null ? null : e.data_type === "categorical" ? { value: raw }
    : e.data_type === "bool" ? { score: raw, passed: raw } : { score: raw, ...(e.target ? { passed: raw >= e.target } : {}) });
  const runSpecs = [
    { number: 14, status: "completed", agent: "v7 · claude-sonnet-4-5", from: 0, to: 24, started: "2026-12-14T09:12:00Z", ended: "2026-12-14T09:31:40Z",
      results: { policy_accuracy: around(0.87, 0.2, 24), groundedness: Array.from({ length: 24 }, (_, i) => ![7, 16].includes(i)),
        latency_score: around(0.798, 0.22, 24), resolution_tone: tones({ empathetic: 13, neutral: 7, formal: 3, curt: 1 }) } },
    { number: 13, status: "running", agent: "v7 · claude-sonnet-4-5", from: 0, to: 24, started: "2026-12-11T15:02:00Z", states: { 9: "evaluating", 10: "evaluating", 11: "evaluating", from: 12, rest: "pending" },
      results: { policy_accuracy: around(0.84, 0.2, 24), groundedness: Array.from({ length: 24 }, (_, i) => i !== 7), latency_score: around(0.81, 0.2, 24), resolution_tone: tones({ empathetic: 12, neutral: 9, formal: 3 }) } },
    { number: 12, status: "completed", agent: "v6 · gpt-4o", from: 4, to: 26, started: "2026-12-08T11:40:00Z", ended: "2026-12-08T11:55:10Z", states: { 9: "failed", 17: "canceled" },
      results: { policy_accuracy: around(0.775, 0.22, 22), groundedness: Array.from({ length: 22 }, (_, i) => ![3, 7, 12, 17].includes(i)), latency_score: around(0.84, 0.18, 22), resolution_tone: tones({ neutral: 10, empathetic: 6, curt: 4, formal: 2 }) } },
    { number: 15, status: "failed", agent: "v8 · claude-sonnet-4-5", from: 0, to: 0, started: "2026-12-15T10:00:00Z", ended: "2026-12-15T10:00:04Z",
      cohort: ["refund-disputes v4", 0], error: "CohortError: cohort refund-disputes v4 has no sessions",
      results: { policy_accuracy: [], groundedness: [], latency_score: [], resolution_tone: [] } },
  ];
  const stats = (e, values) => {
    const present = values.filter(Boolean);
    const scores = present.map((v) => v.score).filter((x) => x != null).map(Number);
    const verdicts = present.map((v) => v.passed).filter((x) => x != null);
    const counts = {};
    for (const v of present) if (v.value != null) counts[v.value] = (counts[v.value] || 0) + 1;
    return { count: present.length,
      ...(scores.length ? { mean: scores.reduce((a, b) => a + b, 0) / scores.length, min: Math.min(...scores), max: Math.max(...scores) } : {}),
      ...(verdicts.length ? { pass_rate: verdicts.filter(Boolean).length / verdicts.length } : {}),
      ...(Object.keys(counts).length ? { value_counts: counts } : {}), ...(e.target ? { min_score: 0, max_score: 1, target_score: e.target } : {}) };
  };
  const shares = (counts) => { const total = Object.values(counts || {}).reduce((a, b) => a + b, 0); return JSON.stringify(Object.entries(counts || {}).map(([k, v]) => [k, v / total]).sort()); };
  const delta = (e, left, right) => (e.data_type === "categorical"
    ? { verdict: shares(left.value_counts) === shares(right.value_counts) ? "unchanged" : "changed" }
    : compareMetric(left.mean, right.mean, left.pass_rate, right.pass_rate));
  const runDelta = (e, pairs, baseline, result) => {
    const paired = pairs.filter((p) => p.baseline && p.result);
    if (!paired.length) return { verdict: "not_compared" };
    const move = delta(e, stats(e, paired.map((p) => p.baseline)), stats(e, paired.map((p) => p.result)));
    return paired.length !== baseline.count || paired.length !== result.count ? { ...move, paired: paired.length } : move;
  };
  const runs = runSpecs.map((spec) => {
    const runId = id();
    const replays = recordings.slice(spec.from, spec.to).map((recording, i) => {
      const state = spec.states?.[i] ?? (spec.states?.from != null && i >= spec.states.from ? spec.states.rest : "completed");
      const done = state === "completed";
      return { id: id(), status: state, recording, index: spec.from + i, local: i, done,
        result_session: done || state === "evaluating" ? { id: id(), number: 2100 + spec.number * 30 + i } : null,
        ...(state === "failed" ? { error: "ReplayError: tool `lookup_order` had no recorded call to replay (on miss: fail)" } : {}) };
    });
    const count = (state) => replays.filter((r) => r.status === state).length;
    const evaluations = replays.length ? EVALUATORS.map((e) => {
      const pairs = replays.map((r) => ({ replay_id: r.id, baseline: value(e, recorded[e.name][r.index]), result: r.done ? value(e, spec.results[e.name][r.local]) : null }));
      const baseline = stats(e, pairs.map((p) => p.baseline)), result = stats(e, pairs.map((p) => p.result));
      return { key: keyOf(e), name: e.name, data_type: e.data_type, evaluator_name: e.evaluator_name, evaluator_version: e.evaluator_version,
        baseline, result, delta: runDelta(e, pairs, baseline, result),
        replays: pairs.map((p) => ({ replay_id: p.replay_id, ...(p.baseline ? { baseline: p.baseline } : {}), ...(p.result ? { result: p.result } : {}) })) };
    }) : [];
    const summary = { id: runId, experiment_id: "demo", number: spec.number, status: spec.status, started_at: spec.started, ...(spec.ended ? { ended_at: spec.ended } : {}),
      progress: { pending: count("pending"), evaluating: count("evaluating"), completed: count("completed"), failed: count("failed"), canceled: count("canceled"), total: replays.length } };
    const [cohortLabel, cohortSessions] = spec.cohort ?? ["refund-disputes v3", 26];
    return { spec, replays, summary, detail: {
      run: { ...summary, agent_version_id: id(), agent_version_label: spec.agent, cohort_version_id: id(), cohort_version_label: cohortLabel,
        cohort_session_count: cohortSessions, baseline_evaluation_mode: "if_missing", ...(spec.error ? { error: spec.error } : {}) },
      evaluations, replays_truncated: false,
      replays: replays.map((r) => ({ id: r.id, status: r.status, baseline_session_id: r.recording.id, ...(r.result_session ? { result_session_id: r.result_session.id } : {}), ...(r.error ? { error: r.error } : {}) })),
    } };
  });
  const experiment = { id: "demo", name: "refund-policy-v3-model-swap", agent_id: id(),
    description: "Does the v3 refund policy prompt hold up when the support agent moves from gpt-4o to claude-sonnet-4-5?",
    overrides: [{ label: "model", value: "gpt-4o → claude-sonnet-4-5" }, { label: "system prompt", value: "replaced" }, { label: "tools", value: "history (baseline, on miss fail)" }],
    evaluators: EVALUATORS.map((e) => `${e.evaluator_name} v${e.evaluator_version}`) };
  const side = (s) => {
    const top = sortedLabels(s.value_counts)[0];
    return { scored: s.count, ...(s.mean != null ? { mean: s.mean } : {}), ...(s.pass_rate != null ? { pass_rate: s.pass_rate } : {}), ...(top ? { label: top[0], label_count: top[1] } : {}) };
  };
  const compare = (candidate, baseline) => {
    const ids = (run) => new Set(run.replays.map((r) => r.recording.id));
    const mine = ids(candidate), theirs = ids(baseline);
    const shared = new Set([...mine].filter((x) => theirs.has(x)));
    const scored = (run) => new Set(run.replays.filter((r) => r.done).map((r) => r.recording.id));
    const bothScored = new Set([...scored(candidate)].filter((x) => scored(baseline).has(x)));
    const rows = (onlyShared) => EVALUATORS.map((e) => {
      const read = (run) => stats(e, run.replays.filter((r) => r.done && (!onlyShared || bothScored.has(r.recording.id))).map((r) => value(e, run.spec.results[e.name][r.local])));
      const left = read(baseline), right = read(candidate);
      return { key: keyOf(e), name: e.name, data_type: e.data_type, evaluator_name: e.evaluator_name, evaluator_version: e.evaluator_version,
        baseline: side(left), candidate: side(right), delta: delta(e, left, right) };
    }).filter((row) => row.baseline.scored || row.candidate.scored);
    return { overlap: { shared: shared.size, only_candidate: mine.size - shared.size, only_baseline: theirs.size - shared.size, partial: false }, shared: rows(true), all: rows(false), shared_partial: false };
  };
  const view = (runId, compareId) => {
    const run = runs.find((r) => r.summary.id === runId) || runs[0];
    const other = runs.find((r) => r.summary.id === compareId && r !== run);
    return { experiment, runs: runs.map((r) => r.summary), runs_truncated: false, run: run.detail,
      ...(other ? { compare_run: other.detail, comparison: compare(run, other) } : {}) };
  };
  const session = (s, replayed, failed) => ({ id: s.id, number: s.number, name: "Refund dispute · order " + (48000 + s.number), status: failed ? "failed" : "completed",
    cost: (0.012 + random() * 0.02).toFixed(4), input_tokens: 5200 + Math.floor(random() * 4000), output_tokens: 380 + Math.floor(random() * 500),
    llm_call_count: replayed ? 5 : 4, tool_call_count: replayed ? 4 : 3, started_at: "2026-12-14T09:14:02Z", ended_at: `2026-12-14T09:14:${String(9 + Math.floor(random() * 40)).padStart(2, "0")}Z` });
  const replayDetail = (replayId) => {
    const run = runs.find((r) => r.replays.some((x) => x.id === replayId));
    const replay = run.replays.find((x) => x.id === replayId);
    const row = run.detail.replays.find((x) => x.id === replayId);
    return { replay: row, experiment_run_id: run.summary.id, baseline_session: session(replay.recording, false, false),
      ...(replay.result_session ? { result_session: session(replay.result_session, true, false) } : {}), evaluations_truncated: false,
      evaluations: replay.status === "failed" ? [] : EVALUATORS.map((e) => {
        const pair = run.detail.evaluations.find((x) => x.name === e.name).replays.find((x) => x.replay_id === replayId);
        const explain = (v, i) => (v ? { ...v, explanation: WHY[e.name][verdictOf(v) === false || i === 0 ? 0 : 1] } : undefined);
        const baseline = explain(pair.baseline, 0), result = explain(pair.result, 1);
        return { name: e.name, data_type: e.data_type, evaluator_name: e.evaluator_name, evaluator_version: e.evaluator_version,
          ...(baseline ? { baseline } : {}), ...(result ? { result } : {}), delta: compareValues(e.data_type, pair.baseline, pair.result) };
      }) };
  };
  return { view, replayDetail, runs,
    experiments: [{ id: "demo", name: experiment.name, description: experiment.description, latest_run: runs[0].summary },
      { id: "demo-empty", name: "escalation-routing-baseline", description: "Not run yet." }] };
}

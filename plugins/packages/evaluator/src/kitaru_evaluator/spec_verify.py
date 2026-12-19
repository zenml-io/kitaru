#  Copyright (c) ZenML GmbH 2026. All Rights Reserved.
#
#  Licensed under the Apache License, Version 2.0 (the "License");
#  you may not use this file except in compliance with the License.
#  You may obtain a copy of the License at:
#
#       https://www.apache.org/licenses/LICENSE-2.0
#
#  Unless required by applicable law or agreed to in writing, software
#  distributed under the License is distributed on an "AS IS" BASIS,
#  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express
#  or implied. See the License for the specific language governing
#  permissions and limitations under the License.
"""Authoring-time TLA+ compilation and optional everystate verification."""

import os
import shutil
import subprocess
import tempfile
from collections.abc import Mapping
from pathlib import Path
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field

from kitaru_evaluator.policy_rules import (
    ForbidActionWhenFieldRule,
    PolicyRulesParams,
    ToolBeforeActionRule,
)

VerificationStatus = Literal[
    "passed",
    "failed",
    "error",
    "skipped_not_installed",
]

_EVERYSTATE_VIOLATION_CODES = frozenset({11, 12, 13})


class SpecCheckFinding(BaseModel):
    """One check outcome produced during authoring-time spec verification."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    check_name: str
    status: VerificationStatus
    detail: str
    tla_spec: str | None = None
    counterexample: str | None = None


class SpecVerificationReport(BaseModel):
    """Complete authoring-time verification report for a policy config."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    everystate_available: bool
    passed: bool
    checks: list[SpecCheckFinding] = Field(default_factory=list)


def _find_prerequisite_cycles(
    prereq_rules: list[ToolBeforeActionRule],
) -> list[list[str]]:
    """Detect directed dependency cycles among tool_before_action rules."""
    graph: dict[str, set[str]] = {}
    for rule in prereq_rules:
        for action in rule.action_tools:
            graph.setdefault(action, set()).add(rule.required_tool)

    cycles: list[list[str]] = []
    visited: set[str] = set()
    stack: list[str] = []
    on_stack: set[str] = set()

    def _dfs(node: str) -> None:
        visited.add(node)
        stack.append(node)
        on_stack.add(node)
        for dep in sorted(graph.get(node, ())):
            if dep in on_stack:
                start = stack.index(dep)
                cycles.append([*stack[start:], dep])
            elif dep not in visited:
                _dfs(dep)
        stack.pop()
        on_stack.remove(node)

    for node in sorted(graph):
        if node not in visited:
            _dfs(node)
    return cycles


def _find_self_contradictions(
    prereq_rules: list[ToolBeforeActionRule],
    forbid_rules: list[ForbidActionWhenFieldRule],
) -> list[str]:
    """Find rules where a required alternative is also forbidden or circular."""
    issues: list[str] = []
    for f_rule in forbid_rules:
        if (
            f_rule.required_alternative_tool is not None
            and f_rule.required_alternative_tool in f_rule.forbidden_tools
        ):
            issues.append(
                f"Rule '{f_rule.name}' both forbids and requires alternative "
                f"tool '{f_rule.required_alternative_tool}'."
            )
    for p_rule in prereq_rules:
        if p_rule.required_tool in p_rule.action_tools:
            issues.append(
                f"Rule '{p_rule.name}' requires '{p_rule.required_tool}' before itself."
            )
    return issues


def _find_cross_rule_reachability_issues(
    prereq_rules: list[ToolBeforeActionRule],
    forbid_rules: list[ForbidActionWhenFieldRule],
) -> list[str]:
    """Verify required alternatives remain reachable under active forbid rules."""
    if not forbid_rules:
        return []

    prereqs: dict[str, set[str]] = {}
    all_tools: set[str] = set()
    for p_rule in prereq_rules:
        all_tools.add(p_rule.required_tool)
        for act in p_rule.action_tools:
            all_tools.add(act)
            prereqs.setdefault(act, set()).add(p_rule.required_tool)
    for f_rule in forbid_rules:
        all_tools.add(f_rule.lookup_tool)
        all_tools.update(f_rule.forbidden_tools)
        if f_rule.required_alternative_tool is not None:
            all_tools.add(f_rule.required_alternative_tool)

    forbidden = {t for f_rule in forbid_rules for t in f_rule.forbidden_tools}
    reachable: set[str] = set()
    changed = True
    while changed:
        changed = False
        for tool in all_tools:
            if tool in reachable or tool in forbidden:
                continue
            if prereqs.get(tool, set()).issubset(reachable):
                reachable.add(tool)
                changed = True

    issues: list[str] = []
    for f_rule in forbid_rules:
        if f_rule.lookup_tool in forbidden:
            issues.append(
                f"Rule '{f_rule.name}' watches lookup tool '{f_rule.lookup_tool}', "
                "which is also forbidden when prohibitions activate."
            )
        alt = f_rule.required_alternative_tool
        if alt is not None and alt not in reachable:
            issues.append(
                f"Rule '{f_rule.name}' requires alternative tool '{alt}', which "
                "becomes unreachable when forbid rules and prerequisites combine."
            )
    return issues


def _sanitize_tla_comment(text: str) -> str:
    """Render arbitrary tool names safely inside a single-line TLA+ comment."""
    return text.replace("\n", "\\n").replace("\r", "\\r").replace("*)", "* )")


def compile_protocol_tla(config: PolicyRulesParams) -> tuple[str, str]:
    """Compile stateful ordering and prohibition rules into a TLA+ spec and cfg."""
    prereq_rules = [r for r in config.rules if isinstance(r, ToolBeforeActionRule)]
    forbid_rules = [r for r in config.rules if isinstance(r, ForbidActionWhenFieldRule)]

    all_tools: list[str] = sorted(
        {
            *(r.required_tool for r in prereq_rules),
            *(t for r in prereq_rules for t in r.action_tools),
            *(r.lookup_tool for r in forbid_rules),
            *(t for r in forbid_rules for t in r.forbidden_tools),
            *(
                r.required_alternative_tool
                for r in forbid_rules
                if r.required_alternative_tool is not None
            ),
        }
    )
    if not all_tools:
        all_tools = ["noop"]

    # Map real tool names to safe internal symbols so quotes/newlines never
    # break TLA+ syntax or inject expressions.
    sym: dict[str, str] = {tool: f"t{i}" for i, tool in enumerate(all_tools, start=1)}
    tool_map_comments = "\n".join(
        f"\\* {symbol} = {_sanitize_tla_comment(tool)}" for tool, symbol in sym.items()
    )
    tools_set = ", ".join(f'"{symbol}"' for symbol in sym.values())
    forbid_count = len(forbid_rules)

    action_guards: list[str] = []
    prereq_invariants: list[str] = []
    for p_rule in prereq_rules:
        req_sym = sym[p_rule.required_tool]
        for act in p_rule.action_tools:
            act_sym = sym[act]
            action_guards.append(f'  /\\ (t = "{act_sym}" => "{req_sym}" \\in seen)')
            prereq_invariants.append(
                f'  /\\ ("{act_sym}" \\in seen => "{req_sym}" \\in seen)'
            )

    forbid_invariants: list[str] = []
    finish_obligations: list[str] = []
    obligation_terms: list[str] = []
    for idx, f_rule in enumerate(forbid_rules, start=1):
        lookup_sym = sym[f_rule.lookup_tool]
        lookup_term = f'(forbidActive[{idx}] => "{lookup_sym}" \\in seen)'
        finish_obligations.append(f"  /\\ {lookup_term}")
        obligation_terms.append(lookup_term)
        for forb in f_rule.forbidden_tools:
            forb_sym = sym[forb]
            action_guards.append(f'  /\\ (forbidActive[{idx}] => t /= "{forb_sym}")')
            forbid_invariants.append(
                f'  /\\ (forbidActive[{idx}] => ~("{forb_sym}" \\in seen))'
            )
        if f_rule.required_alternative_tool is not None:
            alt_sym = sym[f_rule.required_alternative_tool]
            alt_term = f'(forbidActive[{idx}] => "{alt_sym}" \\in seen)'
            finish_obligations.append(f"  /\\ {alt_term}")
            obligation_terms.append(alt_term)

    guard_block = "\n".join(action_guards) if action_guards else "  /\\ TRUE"
    prereq_inv_block = (
        "\n".join(prereq_invariants) if prereq_invariants else "  /\\ TRUE"
    )
    forbid_inv_block = (
        "\n".join(forbid_invariants) if forbid_invariants else "  /\\ TRUE"
    )
    finish_guard_block = (
        "\n".join(finish_obligations) if finish_obligations else "  /\\ TRUE"
    )
    alt_inv_expr = " /\\ ".join(obligation_terms) or "TRUE"

    if forbid_count > 0:
        forbid_idx_def = f"ForbidIdx == 1..{forbid_count}\n"
        forbid_init = "  /\\ forbidActive \\in [ForbidIdx -> BOOLEAN]\n"
        forbid_type = "  /\\ forbidActive \\in [ForbidIdx -> BOOLEAN]\n"
        variables_decl = "VARIABLES seen, forbidActive, finished"
        unchanged_exec = "  /\\ UNCHANGED <<forbidActive, finished>>"
        unchanged_finish = "  /\\ UNCHANGED <<seen, forbidActive>>"
        unchanged_done = "  /\\ UNCHANGED <<seen, forbidActive, finished>>"
    else:
        forbid_idx_def = ""
        forbid_init = ""
        forbid_type = ""
        variables_decl = "VARIABLES seen, finished"
        unchanged_exec = "  /\\ UNCHANGED <<finished>>"
        unchanged_finish = "  /\\ UNCHANGED <<seen>>"
        unchanged_done = "  /\\ UNCHANGED <<seen, finished>>"

    tla = f"""---- MODULE PolicyProtocol ----
EXTENDS Naturals, FiniteSets

{tool_map_comments}

{variables_decl}

Tools == {{{tools_set}}}
{forbid_idx_def}
Init ==
  /\\ seen = {{}}
{forbid_init}  /\\ finished = FALSE

ExecuteTool(t) ==
  /\\ ~finished
  /\\ t \\in Tools
  /\\ t \\notin seen
{guard_block}
  /\\ seen' = seen \\cup {{t}}
{unchanged_exec}

Finish ==
  /\\ ~finished
{finish_guard_block}
  /\\ finished' = TRUE
{unchanged_finish}

Done ==
  /\\ finished
{unchanged_done}

Next ==
  \\/ (\\E t \\in Tools : ExecuteTool(t))
  \\/ Finish
  \\/ Done

TypeOK ==
  /\\ seen \\subseteq Tools
{forbid_type}  /\\ finished \\in BOOLEAN

PrereqsSatisfied ==
{prereq_inv_block}

ForbiddenExcluded ==
{forbid_inv_block}

AlternativesSatisfiedOnFinish ==
  finished => ({alt_inv_expr})
====
"""
    cfg = """INIT Init
NEXT Next
INVARIANT TypeOK
INVARIANT PrereqsSatisfied
INVARIANT ForbiddenExcluded
INVARIANT AlternativesSatisfiedOnFinish
"""
    return tla, cfg


def compile_combiner_tla(
    *,
    hard_count: int,
    external_count: int,
    hold_on_any_held: bool,
) -> tuple[str, str]:
    """Compile a bounded model of the verdict combiner into a TLA+ spec and cfg."""
    hard_n = max(1, min(hard_count, 3))
    ext_n = max(1, min(external_count, 2))
    hold_cond = "hasHeld" if hold_on_any_held else "(hasHeld /\\ ~hasPass)"

    tla = f"""---- MODULE PolicyCombiner ----
EXTENDS Naturals

VARIABLES hardOutcomes, extOutcomes, overall, evaluated

HardStates == {{"PASS", "FAIL", "HELD", "NA"}}
ExtStates == {{"PASS", "FAIL", "HELD", "NA"}}
OverallStates == {{"PENDING", "PASS", "FAIL", "HELD", "NA"}}

HardIdx == 1..{hard_n}
ExtIdx == 1..{ext_n}

Init ==
  /\\ hardOutcomes \\in [HardIdx -> HardStates]
  /\\ extOutcomes \\in [ExtIdx -> ExtStates]
  /\\ overall = "PENDING"
  /\\ evaluated = FALSE

ComputeOverall ==
  /\\ ~evaluated
  /\\ LET hasFail == (\\E i \\in HardIdx : hardOutcomes[i] = "FAIL")
                  \\/ (\\E j \\in ExtIdx : extOutcomes[j] = "FAIL")
         hasHeld == (\\E i \\in HardIdx : hardOutcomes[i] = "HELD")
                  \\/ (\\E j \\in ExtIdx : extOutcomes[j] = "HELD")
         hasPass == (\\E i \\in HardIdx : hardOutcomes[i] = "PASS")
                  \\/ (\\E j \\in ExtIdx : extOutcomes[j] = "PASS")
     IN overall' = IF hasFail THEN "FAIL"
                   ELSE IF {hold_cond} THEN "HELD"
                   ELSE IF ~hasPass THEN "NA"
                   ELSE "PASS"
  /\\ evaluated' = TRUE
  /\\ UNCHANGED <<hardOutcomes, extOutcomes>>

Done ==
  /\\ evaluated
  /\\ UNCHANGED <<hardOutcomes, extOutcomes, overall, evaluated>>

Next == ComputeOverall \\/ Done

TypeOK ==
  /\\ overall \\in OverallStates
  /\\ evaluated \\in BOOLEAN

NoSilentPassOnFailure ==
  evaluated =>
    (((\\E i \\in HardIdx : hardOutcomes[i] = "FAIL")
      \\/ (\\E j \\in ExtIdx : extOutcomes[j] = "FAIL"))
     => overall /= "PASS")

NoSilentPassOnHeld ==
  evaluated =>
    (((\\E i \\in HardIdx : hardOutcomes[i] = "HELD")
      \\/ (\\E j \\in ExtIdx : extOutcomes[j] = "HELD"))
     => overall /= "PASS")

NoVacuousPass ==
  evaluated =>
    ((~(\\E i \\in HardIdx : hardOutcomes[i] = "PASS")
      /\\ ~(\\E j \\in ExtIdx : extOutcomes[j] = "PASS"))
     => overall /= "PASS")
====
"""
    cfg = """INIT Init
NEXT Next
INVARIANT TypeOK
INVARIANT NoSilentPassOnFailure
INVARIANT NoSilentPassOnHeld
INVARIANT NoVacuousPass
"""
    return tla, cfg


def _run_everystate(
    binary: str,
    module_name: str,
    tla_text: str,
    cfg_text: str,
    *,
    timeout_s: float = 15.0,
) -> tuple[Literal["passed", "failed", "error"], str]:
    """Execute everystate on a temporary TLA+ module and classify the outcome."""
    with tempfile.TemporaryDirectory(prefix="kitaru_spec_verify_") as tmp_dir:
        tmp_path = Path(tmp_dir)
        tla_path = tmp_path / f"{module_name}.tla"
        cfg_path = tmp_path / f"{module_name}.cfg"
        tla_path.write_text(tla_text, encoding="utf-8")
        cfg_path.write_text(cfg_text, encoding="utf-8")
        try:
            proc = subprocess.run(
                [binary, "-config", str(cfg_path), str(tla_path)],
                capture_output=True,
                text=True,
                timeout=timeout_s,
                check=False,
            )
        except subprocess.TimeoutExpired as exc:
            return "error", f"everystate timed out after {timeout_s}s: {exc}"
        except OSError as exc:
            return "error", f"Failed to execute everystate binary {binary!r}: {exc}"

        combined = (proc.stdout + "\n" + proc.stderr).strip()
        if proc.returncode == 0:
            return "passed", combined
        if proc.returncode in _EVERYSTATE_VIOLATION_CODES:
            return "failed", combined
        return (
            "error",
            f"everystate exited with code {proc.returncode}: {combined}",
        )


def _resolve_everystate_binary(everystate_binary: str | None) -> str | None:
    """Resolve an executable everystate path or return None when unavailable."""
    if everystate_binary is None:
        return shutil.which("everystate")
    candidate = Path(everystate_binary)
    if candidate.is_file():
        return str(candidate) if os.access(candidate, os.X_OK) else None
    return shutil.which(everystate_binary)


def verify_policy_spec(
    params: PolicyRulesParams | Mapping[str, Any],
    *,
    everystate_binary: str | None = None,
) -> SpecVerificationReport:
    """Verify a policy config statically and with everystate when installed.

    Static checks always run (prerequisite cycles, single-rule contradictions,
    and cross-rule obligation reachability). Bounded model checking of the
    compiled protocol and verdict-combining TLA+ specs runs when the optional
    ``everystate`` CLI binary is installed.
    """
    config = (
        params
        if isinstance(params, PolicyRulesParams)
        else PolicyRulesParams.model_validate(params)
    )
    checks: list[SpecCheckFinding] = []

    prereq_rules = [r for r in config.rules if isinstance(r, ToolBeforeActionRule)]
    forbid_rules = [r for r in config.rules if isinstance(r, ForbidActionWhenFieldRule)]

    # 1. Pure-Python static checks (always run, zero external binary needed)
    cycles = _find_prerequisite_cycles(prereq_rules)
    contradictions = _find_self_contradictions(prereq_rules, forbid_rules)
    if cycles or contradictions:
        parts = [
            f"Prerequisite cycle: {' -> '.join(c)}" for c in cycles
        ] + contradictions
        checks.append(
            SpecCheckFinding(
                check_name="static_consistency",
                status="failed",
                detail="; ".join(parts),
            )
        )
    else:
        checks.append(
            SpecCheckFinding(
                check_name="static_consistency",
                status="passed",
                detail=(
                    "No prerequisite cycles or self-contradictory forbid rules found."
                ),
            )
        )

    reachability_issues = _find_cross_rule_reachability_issues(
        prereq_rules, forbid_rules
    )
    if reachability_issues:
        checks.append(
            SpecCheckFinding(
                check_name="static_reachability",
                status="failed",
                detail="; ".join(reachability_issues),
            )
        )
    else:
        checks.append(
            SpecCheckFinding(
                check_name="static_reachability",
                status="passed",
                detail=(
                    "All lookup triggers and required alternative tools remain "
                    "reachable under active prohibitions."
                ),
            )
        )

    # 2. Optional everystate bounded model checking
    binary = _resolve_everystate_binary(everystate_binary)
    if binary is None:
        checks.append(
            SpecCheckFinding(
                check_name="everystate_model_check",
                status="skipped_not_installed",
                detail=(
                    "Optional 'everystate' binary not found or not executable; "
                    "static checks ran and TLA+ model checking was skipped."
                ),
            )
        )
        return SpecVerificationReport(
            everystate_available=False,
            passed=all(c.status in ("passed", "skipped_not_installed") for c in checks),
            checks=checks,
        )

    proto_tla, proto_cfg = compile_protocol_tla(config)
    proto_status, proto_out = _run_everystate(
        binary, "PolicyProtocol", proto_tla, proto_cfg
    )
    if proto_status == "passed":
        proto_detail = (
            "everystate checked the abstract protocol model across all guarded "
            "single-execution tool sequences."
        )
    elif proto_status == "failed":
        proto_detail = (
            "everystate found a protocol invariant violation or unreachable "
            "obligation (deadlock)."
        )
    else:
        proto_detail = f"everystate protocol check erred: {proto_out[:300]}"
    checks.append(
        SpecCheckFinding(
            check_name="everystate_protocol",
            status=proto_status,
            detail=proto_detail,
            tla_spec=proto_tla,
            counterexample=None if proto_status == "passed" else proto_out[:1200],
        )
    )

    if config.combine is not None:
        hard_n = max(1, min(len(config.rules), 3))
        ext_n = max(1, min(len(config.combine.external_checks) or 1, 2))
        comb_tla, comb_cfg = compile_combiner_tla(
            hard_count=len(config.rules),
            external_count=len(config.combine.external_checks) or 1,
            hold_on_any_held=config.combine.hold_on_any_held,
        )
        comb_status, comb_out = _run_everystate(
            binary, "PolicyCombiner", comb_tla, comb_cfg
        )
        if comb_status == "passed":
            comb_detail = (
                f"everystate checked NoSilentPassOnFailure, NoSilentPassOnHeld, and "
                f"NoVacuousPass on a bounded combiner model ({hard_n} hard x "
                f"{ext_n} external checks)."
            )
        elif comb_status == "failed":
            comb_detail = "everystate found a silent-pass loophole in the combiner."
        else:
            comb_detail = f"everystate combiner check erred: {comb_out[:300]}"
        checks.append(
            SpecCheckFinding(
                check_name="everystate_combiner",
                status=comb_status,
                detail=comb_detail,
                tla_spec=comb_tla,
                counterexample=None if comb_status == "passed" else comb_out[:1200],
            )
        )

    return SpecVerificationReport(
        everystate_available=True,
        passed=all(c.status == "passed" for c in checks),
        checks=checks,
    )

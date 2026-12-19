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
    "skipped_not_installed",
]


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


def compile_protocol_tla(config: PolicyRulesParams) -> tuple[str, str]:
    """Compile stateful ordering and prohibition rules into a TLA+ spec and cfg."""
    prereq_rules = [r for r in config.rules if isinstance(r, ToolBeforeActionRule)]
    forbid_rules = [r for r in config.rules if isinstance(r, ForbidActionWhenFieldRule)]

    all_tools: list[str] = sorted(
        {
            *(r.required_tool for r in prereq_rules),
            *(t for r in prereq_rules for t in r.action_tools),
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

    tools_set = ", ".join(f'"{t}"' for t in all_tools)
    forbid_count = len(forbid_rules)

    action_guards: list[str] = []
    prereq_invariants: list[str] = []
    for p_rule in prereq_rules:
        for act in p_rule.action_tools:
            action_guards.append(
                f'  /\\ (t = "{act}" => "{p_rule.required_tool}" \\in seen)'
            )
            prereq_invariants.append(
                f'  /\\ ("{act}" \\in seen => "{p_rule.required_tool}" \\in seen)'
            )

    forbid_invariants: list[str] = []
    finish_obligations: list[str] = []
    for idx, f_rule in enumerate(forbid_rules, start=1):
        for forb in f_rule.forbidden_tools:
            action_guards.append(f'  /\\ (forbidActive[{idx}] => t /= "{forb}")')
            forbid_invariants.append(
                f'  /\\ (forbidActive[{idx}] => ~("{forb}" \\in seen))'
            )
        if f_rule.required_alternative_tool is not None:
            alt = f_rule.required_alternative_tool
            finish_obligations.append(
                f'  /\\ (forbidActive[{idx}] => "{alt}" \\in seen)'
            )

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
    alt_inv_expr = (
        " /\\ ".join(
            f'(forbidActive[{idx}] => "{f_rule.required_alternative_tool}" \\in seen)'
            for idx, f_rule in enumerate(forbid_rules, start=1)
            if f_rule.required_alternative_tool is not None
        )
        or "TRUE"
    )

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
    """Compile the hard + subjective verdict combiner into a TLA+ spec and cfg."""
    hard_n = max(1, min(hard_count, 3))
    ext_n = max(1, min(external_count, 2))
    hold_branch = (
        'ELSE IF hasHeld THEN "HELD" ELSE "PASS"' if hold_on_any_held else 'ELSE "PASS"'
    )

    tla = f"""---- MODULE PolicyCombiner ----
EXTENDS Naturals

VARIABLES hardOutcomes, extOutcomes, overall, evaluated

HardStates == {{"PASS", "FAIL", "HELD", "NA"}}
ExtStates == {{"PASS", "FAIL", "HELD"}}
OverallStates == {{"PENDING", "PASS", "FAIL", "HELD"}}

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
     IN overall' = IF hasFail THEN "FAIL"
                   {hold_branch}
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
====
"""
    cfg = """INIT Init
NEXT Next
INVARIANT TypeOK
INVARIANT NoSilentPassOnFailure
INVARIANT NoSilentPassOnHeld
"""
    return tla, cfg


def _run_everystate(
    binary: str,
    module_name: str,
    tla_text: str,
    cfg_text: str,
    *,
    timeout_s: float = 15.0,
) -> tuple[bool, str]:
    """Execute everystate on a temporary TLA+ module and return pass status + output."""
    with tempfile.TemporaryDirectory(prefix="kitaru_spec_verify_") as tmp_dir:
        tmp_path = Path(tmp_dir)
        tla_path = tmp_path / f"{module_name}.tla"
        cfg_path = tmp_path / f"{module_name}.cfg"
        tla_path.write_text(tla_text, encoding="utf-8")
        cfg_path.write_text(cfg_text, encoding="utf-8")
        proc = subprocess.run(
            [binary, "-config", str(cfg_path), str(tla_path)],
            capture_output=True,
            text=True,
            timeout=timeout_s,
            check=False,
        )
        combined = (proc.stdout + "\n" + proc.stderr).strip()
        return proc.returncode == 0, combined


def verify_policy_spec(
    params: PolicyRulesParams | Mapping[str, Any],
    *,
    everystate_binary: str | None = None,
) -> SpecVerificationReport:
    """Verify a policy config statically and with everystate when installed.

    Static checks always run (prerequisite cycles and self-contradictions).
    Model checking of the compiled protocol and verdict-combining TLA+ specs
    runs when the optional ``everystate`` CLI binary is installed.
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

    # 2. Optional everystate model checking
    if everystate_binary is not None:
        candidate = Path(everystate_binary)
        binary = (
            str(candidate) if candidate.is_file() else shutil.which(everystate_binary)
        )
    else:
        binary = shutil.which("everystate")
    if binary is None:
        checks.append(
            SpecCheckFinding(
                check_name="everystate_model_check",
                status="skipped_not_installed",
                detail=(
                    "Optional 'everystate' binary not found on PATH; "
                    "static checks ran and TLA+ model checking was skipped."
                ),
            )
        )
        return SpecVerificationReport(
            everystate_available=False,
            passed=all(c.status != "failed" for c in checks),
            checks=checks,
        )

    proto_tla, proto_cfg = compile_protocol_tla(config)
    proto_ok, proto_out = _run_everystate(
        binary, "PolicyProtocol", proto_tla, proto_cfg
    )
    checks.append(
        SpecCheckFinding(
            check_name="everystate_protocol",
            status="passed" if proto_ok else "failed",
            detail=(
                "everystate proved protocol invariants and obligation reachability "
                "across all guarded tool sequences."
                if proto_ok
                else "everystate found a protocol invariant violation or unreachable "
                "required alternative (deadlock)."
            ),
            tla_spec=proto_tla,
            counterexample=None if proto_ok else proto_out[:1200],
        )
    )

    if config.combine is not None:
        comb_tla, comb_cfg = compile_combiner_tla(
            hard_count=len(config.rules),
            external_count=len(config.combine.external_checks) or 1,
            hold_on_any_held=config.combine.hold_on_any_held,
        )
        comb_ok, comb_out = _run_everystate(
            binary, "PolicyCombiner", comb_tla, comb_cfg
        )
        checks.append(
            SpecCheckFinding(
                check_name="everystate_combiner",
                status="passed" if comb_ok else "failed",
                detail=(
                    "everystate proved NoSilentPassOnFailure and NoSilentPassOnHeld "
                    "across all verdict combinations."
                    if comb_ok
                    else "everystate found a silent-pass loophole in the combiner."
                ),
                tla_spec=comb_tla,
                counterexample=None if comb_ok else comb_out[:1200],
            )
        )

    return SpecVerificationReport(
        everystate_available=True,
        passed=all(c.status == "passed" for c in checks),
        checks=checks,
    )

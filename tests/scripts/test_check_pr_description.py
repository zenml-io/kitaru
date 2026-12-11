"""Exercise the pull request title and body conventions."""

import os
import subprocess
from pathlib import Path

import pytest
import yaml
from scripts.check_pr_description import check_pr

REPO_ROOT = Path(__file__).resolve().parents[2]

NOTES = "## What changed?\n\nThings.\n\n## Reviewer Notes\n\nWalkthrough.\n"
DISCLOSURES = (
    "\n<details>\n<summary>Release context</summary>\n\n</details>\n"
    "\n<details>\n<summary>Reproduction</summary>\n\nSteps.\n\n</details>\n"
    "\n<details>\n<summary>Local checks run (all passed)</summary>\n\n</details>\n"
)
BODY = NOTES + DISCLOSURES


@pytest.mark.parametrize(
    "title",
    [
        "feat: Add tags",
        "fix(replay): Keep checkpoints",
        "Docs: Explain replay",
        "refactor!: Drop v1 routes",
        "[Codex] Add tags",
    ],
)
def test_title_prefixes_are_rejected(title: str) -> None:
    """Reject Conventional Commits and agent prefixes in titles."""
    assert [problem.split(":")[0] for problem in check_pr(title, BODY)] == ["Title"]


@pytest.mark.parametrize(
    "title",
    [
        "Add tags to sessions",
        "Upgrade `certifi` to clear an advisory",
        "MCP: show failure matrix",
        "Fix the fixture cleanup",
    ],
)
def test_plain_titles_pass(title: str) -> None:
    """Accept human-readable titles, including ones that start with a noun."""
    assert check_pr(title, BODY) == []


@pytest.mark.parametrize(
    "body",
    [
        "",
        "## Summary\n\nReviewer Notes are below.\n",
        "#### Reviewer Notes\n\nText.\n",
        "## Reviewer Notes\n\n<!-- Write a walkthrough. -->\n\n## Reproduction\n",
        "## Reviewer Notes\n\n## Local checks run\n\nTests.\n",
        (
            "## Reviewer Notes\n\n<!-- Write a walkthrough. -->\n\n"
            "<details>\n<summary>Reproduction</summary>\n\n"
            "<!-- Steps. -->\n\n</details>\n"
        ),
        (
            "## Reviewer Notes\n\n"
            "<details>\n<summary>Local checks run</summary>\n\nTests.\n\n</details>\n"
        ),
    ],
)
def test_body_needs_reviewer_notes_heading(body: str) -> None:
    """Require Reviewer Notes as an H2 or H3 heading."""
    problems = check_pr("Add tags", body + DISCLOSURES)
    assert len(problems) == 1
    assert "Reviewer Notes" in problems[0]


@pytest.mark.parametrize(
    "body",
    [
        "## Why\n\n### Reviewer Notes\n\nText.\n",
        "## Reviewer Notes\n\nStory.\n\n### Reproduction\n\nSteps.\n",
        "## Reviewer Notes\n\n### Reproduction\n\nSteps.\n",
        (
            "## Reviewer Notes\n\nStory.\n\n"
            "<details>\n<summary>Reproduction</summary>\n\nSteps.\n\n</details>\n\n"
            "<details>\n<summary>Local checks run (all passed)</summary>\n\n"
            "- `just check`\n\n</details>\n"
        ),
        (
            "## What changed?\n\nWrap sections in `<details>` blocks.\n\n"
            "## Reviewer Notes\n\nStrips `<details>...</details>` blocks.\n\n"
            "<details>\n<summary>Reproduction</summary>\n\nSteps.\n\n</details>\n"
        ),
    ],
)
def test_filled_reviewer_notes_pass(body: str) -> None:
    """Accept Reviewer Notes with text in the section or its subsections."""
    assert check_pr("Add tags", body + DISCLOSURES) == []


def test_unfolded_pr_sections_need_collapsed_blocks() -> None:
    """Reject the former plain headings for the three secondary sections."""
    body = NOTES + "\n## Release context\n\n## Reproduction\n\n## Local checks run\n"

    assert check_pr("Add tags", body) == [
        "Body: add the collapsed 'Release context' block from the PR template.",
        "Body: add the collapsed 'Reproduction' block from the PR template.",
        "Body: add the collapsed 'Local checks run' block from the PR template.",
    ]


def test_collapsed_summary_can_follow_details_on_the_same_line() -> None:
    """Accept inline opening tags with the same rendered disclosure."""
    assert check_pr("Add tags", BODY.replace("<details>\n", "<details>")) == []


def test_commented_out_or_open_disclosures_do_not_count() -> None:
    """Require visible summaries and collapsed details."""
    body = BODY.replace("<details>", "<details open>", 1).replace(
        "<summary>Reproduction</summary>", "<!-- <summary>Reproduction</summary> -->"
    )

    assert check_pr("Add tags", body) == [
        "Body: add the collapsed 'Release context' block from the PR template.",
        "Body: add the collapsed 'Reproduction' block from the PR template.",
    ]


def test_development_reset_workflow_pr_passes_check() -> None:
    """Ensure the automated development-reset PR body matches PR conventions."""
    workflow = yaml.safe_load(
        (REPO_ROOT / ".github" / "workflows" / "release.yml").read_text(
            encoding="utf-8"
        )
    )
    steps = workflow["jobs"]["create-development-reset-pr"]["steps"]
    open_pr_step = next(
        step for step in steps if step.get("name") == "Open draft development reset PR"
    )
    script = open_pr_step["run"]
    prefix, sep, _ = script.partition("\ngh pr create")
    assert sep

    result = subprocess.run(
        ["bash", "-c", f"{prefix}\nprintf '%s' \"$body\""],
        check=True,
        capture_output=True,
        text=True,
        env={
            **os.environ,
            "VERSION": "0.29.0",
            "RELEASE_SHA": "f9ca7c5a9d7bfbd375e9e1d3c4b437f2622d2ad1",
        },
    )

    assert check_pr("Start Kitaru 0.29.0 development", result.stdout) == []

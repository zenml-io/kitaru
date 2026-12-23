---
name: kitaru-pr-artifacts
description: Create and publish optional GitHub Pull Request Artifacts (Markdown or self-contained HTML) to a PR's Artifacts tab before requesting review. Use for non-trivial PRs where visual comparisons, architecture diagrams, annotated code walkthroughs, benchmark reports, or live verification evidence help reviewers understand a change faster than reading raw diffs alone.
---

# Kitaru Pull Request Artifacts

GitHub Pull Request Artifacts live in a pull request's **Artifacts** tab and hold supporting evidence tied to a specific commit SHA. Publishing an artifact is an optional step before marking a PR ready for review. Only publish an artifact, mark a PR ready for review, or request a review when the user's request covers that action.

## When to Create an Artifact

Create an artifact when a reviewer would otherwise have to reconstruct a mental model across many diff hunks or external outputs:

- Multi-module changes or refactors where an interactive walkthrough or dependency diagram explains what calls what and why each change exists.
- Architecture, lifecycle, or state-machine changes that benefit from a concrete flow diagram and failure-path breakdown.
- UI or visual changes with before-and-after comparisons or screenshots.
- Performance or benchmark PRs with measured numbers, methodology, and charts.
- Live stack verification evidence (for example `devtools/seed.py` runs or cloud stack output) that is cleaner to inspect as a structured report than pasted into comments.

Skip artifacts for small, self-explanatory PRs such as typo fixes, single-function bug fixes, dependency bumps, or routine test additions. Do not publish an artifact that only repeats the PR description.

Because Pull Request Artifacts are in GitHub public preview behind a per-user Feature preview toggle (profile picture → **Feature preview** → **Pull Request Artifacts** → **Enable**), always keep the PR description self-contained (including `Reviewer Notes`). Mention attached artifacts briefly in the PR description so reviewers know to check the **Artifacts** tab.

## Choosing a Format

- **Markdown (`generic`):** Best for concise written reports, verification summaries, tables, and visual walkthroughs that attach screenshots or videos.
- **Self-contained HTML (`embedded_html`):** Best for interactive code walkthroughs, tabbed subsystem guides, side-by-side comparisons, or annotated architecture diagrams. Keep HTML completely self-contained with inline CSS, inline JS, and inline SVG or data URIs. Never rely on external CDNs, remote fonts, or a local server.

Ground every claim in the inspected diff, executed commands, or captured outputs for the target commit. Because this repository is public, any signed-in GitHub user can read PR artifacts. Never include secrets, tokens, credentials, sensitive customer data, internal IDs (such as owner or organization IDs from `devtools/publish.sh`), or internal or staging URLs. If sensitive data is published by mistake, delete the artifact with `DELETE` rather than overwriting it, because GitHub retains previous artifact versions.

## Workflow: Draft, Publish, Request Review

GitHub attaches artifacts to an existing PR number, so open a draft PR first if one does not exist yet.

1. Write the artifact file outside the tracked repository tree using a task-unique name so parallel agent sessions do not overwrite each other (for example `/tmp/kitaru-pr-artifact-yourtask.html` or `/tmp/kitaru-pr-artifact-yourtask.md`, replacing `yourtask` with a unique identifier). Never commit generated artifact files to git.
2. Open a draft PR (`gh pr create --draft ...`) or confirm the target PR is open, then read its current head commit SHA and verify it matches your local `HEAD` before publishing:

```bash
HEAD_SHA=$(gh pr view "$PR_NUMBER" --json headRefOid -q .headRefOid)
LOCAL_SHA=$(git rev-parse HEAD)
if [[ "$HEAD_SHA" != "$LOCAL_SHA" ]]; then
  echo "PR head ($HEAD_SHA) differs from local HEAD ($LOCAL_SHA); push or sync first." >&2
  exit 1
fi
```

3. Choose a stable, descriptive artifact name so later updates overwrite the same entry instead of creating duplicates (for example `review-walkthrough`, `architecture-flow`, `visual-diff`, or `verification-report`). Names must start with a letter or number, contain only letters, numbers, spaces, periods, hyphens, or underscores (up to 231 characters), and must never consist solely of digits.
4. Publish the artifact pinned to `HEAD_SHA`.

### Publishing via `gh api` (Default, Zero Extra Extensions)

Use `gh api` when you want a command that works in any authenticated `gh` environment without installing extensions. URL-encode `ARTIFACT_NAME` if it contains spaces.

For self-contained HTML (`embedded_html`):

```bash
gh api --method PUT "repos/{owner}/{repo}/pulls/${PR_NUMBER}/artifacts/${ARTIFACT_NAME}" \
  -f type=embedded_html \
  -f "commit_oid=${HEAD_SHA}" \
  -F "body=@${ARTIFACT_FILE}"
```

For Markdown (`generic`):

```bash
gh api --method PUT "repos/{owner}/{repo}/pulls/${PR_NUMBER}/artifacts/${ARTIFACT_NAME}" \
  -f type=generic \
  -f "commit_oid=${HEAD_SHA}" \
  -F "body=@${ARTIFACT_FILE}"
```

An artifact's `type` is immutable after creation. Always pass `-f type=embedded_html` when updating an HTML artifact, because omitting `type` defaults to `generic` and returns `409 Conflict`.

### Publishing via `gh pr-artifact` (When Attaching Images or Videos)

If you need to attach local screenshots or videos to a Markdown report (or prefer the CLI extension), install `github/gh-pr-artifact` once (`gh extension install github/gh-pr-artifact`) and publish:

```bash
gh pr-artifact publish "$PR_URL" \
  --name "$ARTIFACT_NAME" \
  --body-file "$ARTIFACT_FILE" \
  --commit "$HEAD_SHA" \
  --attach ./before.png \
  --attach ./after.png
```

For an HTML file with the extension, pass the HTML path positionally: `gh pr-artifact publish "$PR_URL" "$ARTIFACT_FILE" --name "$ARTIFACT_NAME" --commit "$HEAD_SHA"`.

5. Verify the published artifact appears on the PR head commit (GitHub's default list filters to the current head commit; pass `?commit_oid=all` to inspect artifacts pinned to older commits):

```bash
gh api "repos/{owner}/{repo}/pulls/${PR_NUMBER}/artifacts" \
  --jq '.[] | {number, name, type, commit_oid}'
```

6. When the user's request covers readying the PR for review, mention the attached artifact name(s) in the PR description, mark the draft PR ready (`gh pr ready "$PR_NUMBER"`), and request the default reviewer.

## Keeping Artifacts Current

GitHub's default artifact list (`GET /pulls/${PR_NUMBER}/artifacts`) filters to the PR's current head commit (`commit_oid=current`), so any new push hides artifacts still pinned to an earlier commit unless they are updated. After every push to the PR:

- If the new commits changed what the artifact shows, regenerate the file and re-run the `PUT` command with the same `ARTIFACT_NAME` and the new `HEAD_SHA`.
- If the artifact's content is still accurate, `PATCH` only `commit_oid` to re-pin it to the new head commit without re-uploading the body:

```bash
gh api --method PATCH "repos/{owner}/{repo}/pulls/${PR_NUMBER}/artifacts/${ARTIFACT_NAME}" \
  -f "commit_oid=${HEAD_SHA}"
```

To remove an obsolete artifact (or one that leaked sensitive data, since overwriting retains prior versions), delete it by name or number:

```bash
gh api --method DELETE "repos/{owner}/{repo}/pulls/${PR_NUMBER}/artifacts/${ARTIFACT_NAME}"
```

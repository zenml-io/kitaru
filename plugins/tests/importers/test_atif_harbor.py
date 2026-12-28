import json
import os
from pathlib import Path
from unittest.mock import patch

import pytest

from kitaru_atif_importer.harbor import collect_trajectories, main


def _write_trial(root: Path, name: str = "trial") -> Path:
    trial = root / name
    agent = trial / "agent"
    agent.mkdir(parents=True)
    (agent / "trajectory.json").write_text('{"schema_version":"ATIF-v1.7"}')
    (trial / "result.json").write_text(
        json.dumps(
            {
                "id": name,
                "task_name": "example",
                "config": {"env": {"API_KEY": "must-not-be-bundled"}},
                "verifier_result": {"rewards": {"reward": 0}},
            }
        )
    )
    return trial


def test_collects_sorted_trials_without_configuration(tmp_path: Path) -> None:
    _write_trial(tmp_path, "b")
    _write_trial(tmp_path, "a")
    records = collect_trajectories(tmp_path)["trajectories"]
    assert [r["source_id"] for r in records] == [
        "a/agent/trajectory.json",
        "b/agent/trajectory.json",
    ]
    assert records[0]["harbor_result"]["verifier_result"]["rewards"] == {"reward": 0}
    assert "must-not-be-bundled" not in json.dumps(records)


def test_collects_multistep_trial_with_step_outcome(tmp_path: Path) -> None:
    trial = _write_trial(tmp_path)
    (trial / "agent" / "trajectory.json").unlink()
    agent = trial / "steps" / "solve" / "agent"
    agent.mkdir(parents=True)
    (agent / "trajectory.json").write_text("{}")
    (trial / "result.json").write_text(
        json.dumps(
            {
                "id": "trial-id",
                "step_results": [
                    {
                        "step_name": "solve",
                        "exception_info": {"exception_message": "failed"},
                    }
                ],
            }
        )
    )
    record = collect_trajectories(tmp_path)["trajectories"][0]
    assert record["source_id"] == "trial-id/steps/solve/agent/trajectory.json"
    assert record["harbor_result"]["exception_info"]["exception_message"] == "failed"


def test_rejects_symlinked_trajectory(tmp_path: Path) -> None:
    trial = _write_trial(tmp_path)
    source = trial / "agent" / "trajectory.json"
    source.unlink()
    source.symlink_to(trial / "result.json")
    with pytest.raises(ValueError, match="symlink"):
        collect_trajectories(tmp_path)


def test_rejects_invalid_json_and_oversize_input(tmp_path: Path) -> None:
    trial = _write_trial(tmp_path)
    with pytest.raises(ValueError, match="limit"):
        collect_trajectories(tmp_path, max_bytes=1)
    (trial / "agent" / "trajectory.json").write_text("invalid")
    with pytest.raises(ValueError, match="JSON"):
        collect_trajectories(tmp_path)


def test_cli_never_overwrites_output(tmp_path: Path) -> None:
    _write_trial(tmp_path)
    output = tmp_path / "bundle.json"
    assert main([str(tmp_path), "--output", str(output)]) == 0
    first = output.read_bytes()
    assert main([str(tmp_path), "--output", str(output)]) == 1
    assert output.read_bytes() == first


def test_cli_removes_partial_output_before_retry(tmp_path: Path) -> None:
    _write_trial(tmp_path)
    output = tmp_path / "bundle.json"
    real_fdopen = os.fdopen

    def fail_write(descriptor: int, mode: str) -> object:
        stream = real_fdopen(descriptor, mode)
        if mode != "wb":
            return stream
        stream.write(b'{"partial":')
        stream.close()
        raise OSError("disk full")

    with patch("kitaru_atif_importer.harbor.os.fdopen", side_effect=fail_write):
        assert main([str(tmp_path), "--output", str(output)]) == 1
    assert not output.exists()
    assert main([str(tmp_path), "--output", str(output)]) == 0
    assert len(json.loads(output.read_bytes())["trajectories"]) == 1


def test_fails_when_harbor_subtree_cannot_be_scanned(tmp_path: Path) -> None:
    """Abort collection instead of writing a partial bundle on directory scan errors."""
    _write_trial(tmp_path, "readable")

    def failing_walk(
        top: Path, *, followlinks: bool = False, onerror: object = None
    ) -> object:
        assert callable(onerror)
        onerror(PermissionError(13, "Permission denied", str(tmp_path / "locked")))
        return iter([])

    with (
        patch("kitaru_atif_importer.harbor.os.walk", side_effect=failing_walk),
        pytest.raises(ValueError, match="Cannot scan Harbor directory"),
    ):
        collect_trajectories(tmp_path)


def test_collects_v2_atif_jsonl_and_prefers_v2_over_legacy_json(tmp_path: Path) -> None:
    """Collect ATIF v2.0 .atif.jsonl files and round-trip them through parse()."""
    from kitaru.task.importer import ImportedSession
    from kitaru_atif_importer import parse

    trial = _write_trial(tmp_path, "v2-trial")
    v2_lines = [
        {
            "type": "meta",
            "meta": {"schema_version": "ATIF-v2.0", "document_type": "trajectories"},
        },
        {
            "type": "trajectory",
            "trajectory_id": "traj-v2",
            "trajectory": {"agent": {"name": "codex-cli"}, "status": "completed"},
        },
        {
            "type": "step",
            "trajectory_id": "traj-v2",
            "step": {
                "step_id": 1,
                "source": "agent",
                "content": [{"type": "text", "text": "Fixed."}],
            },
        },
    ]
    (trial / "agent" / "trajectory.atif.jsonl").write_text(
        "\n".join(json.dumps(line) for line in v2_lines) + "\n"
    )
    envelope = collect_trajectories(tmp_path)
    assert len(envelope["trajectories"]) == 1
    entry = envelope["trajectories"][0]
    assert entry["source_id"] == "v2-trial/agent/trajectory.atif.jsonl"
    assert "records" in entry
    assert "trajectory" not in entry

    items = list(parse(json.dumps(envelope).encode("utf-8"), {}))
    assert len(items) == 1
    assert isinstance(items[0], ImportedSession)
    assert (
        items[0].external_id
        == '["src","v2-trial/agent/trajectory.atif.jsonl","traj-v2"]'
    )
    assert items[0].framework == "harbor"


def test_rejects_unconsolidated_event_streams_and_non_regular_files(
    tmp_path: Path,
) -> None:
    """Harbor collector fails clearly on .atif-e.jsonl streams and named pipes."""
    event_dir = tmp_path / "events-only" / "trial" / "agent"
    event_dir.mkdir(parents=True)
    (event_dir / "run.atif-e.jsonl").write_text('{"type":"event"}\n')
    with pytest.raises(ValueError, match="consolidate"):
        collect_trajectories(tmp_path / "events-only")

    if hasattr(os, "mkfifo"):
        fifo_root = tmp_path / "fifo-job"
        fifo_agent = fifo_root / "trial" / "agent"
        fifo_agent.mkdir(parents=True)
        os.mkfifo(fifo_agent / "trajectory.json")
        with pytest.raises(ValueError, match="non-regular"):
            collect_trajectories(fifo_root)


def test_collects_when_pointed_directly_at_agent_dir_with_unicode_separators(
    tmp_path: Path,
) -> None:
    """Pointing at trial/agent skips external result.json and preserves U+2028."""
    trial = _write_trial(tmp_path, "direct-trial")
    (trial / "agent" / "trajectory.json").unlink()
    tricky = "hello\u2028world"
    lines = [
        {
            "type": "meta",
            "meta": {"schema_version": "ATIF-v2.0", "document_type": "trajectories"},
        },
        {
            "type": "trajectory",
            "trajectory_id": "t1",
            "trajectory": {"agent": {"name": "a"}},
        },
        {
            "type": "step",
            "trajectory_id": "t1",
            "step": {
                "step_id": 1,
                "source": "agent",
                "content": [{"type": "text", "text": tricky}],
            },
        },
    ]
    (trial / "agent" / "run.atif.jsonl").write_text(
        "\n".join(json.dumps(line, ensure_ascii=False) for line in lines) + "\n",
        encoding="utf-8",
    )
    envelope = collect_trajectories(trial / "agent")
    assert len(envelope["trajectories"]) == 1
    assert envelope["trajectories"][0]["harbor_result"] == {}


def test_rejects_portable_zst_archive_in_agent_dir(tmp_path: Path) -> None:
    """Archive-only Harbor agent directories fail with a clear extraction hint."""
    archive_dir = tmp_path / "archive-job" / "trial" / "agent"
    archive_dir.mkdir(parents=True)
    (archive_dir / "run.atif.tar.zst").write_bytes(b"\x28\xb5\x2f\xfd\x00")
    with pytest.raises(ValueError, match="extract"):
        collect_trajectories(tmp_path / "archive-job")


def test_harbor_main_handles_deeply_nested_json_and_bad_step_results(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """Harbor CLI exits with code 1 on RecursionError and non-list step_results."""
    deep_root = tmp_path / "deep-job"
    deep_agent = deep_root / "trial" / "agent"
    deep_agent.mkdir(parents=True)
    depth = 1500
    (deep_agent / "trajectory.json").write_text("[" * depth + "]" * depth)
    assert main([str(deep_root), "--output", str(tmp_path / "deep.json")]) == 1
    assert "Cannot prepare Harbor import" in capsys.readouterr().err

    bad_steps_root = tmp_path / "bad-steps-job"
    step_agent = bad_steps_root / "trial" / "steps" / "step-1" / "agent"
    step_agent.mkdir(parents=True)
    (step_agent / "trajectory.json").write_text(json.dumps({"steps": []}))
    (bad_steps_root / "trial" / "result.json").write_text(
        json.dumps({"id": "trial-1", "step_results": 5})
    )
    assert (
        main([str(bad_steps_root), "--output", str(tmp_path / "bad-steps.json")]) == 1
    )
    assert "step_results must be an array" in capsys.readouterr().err

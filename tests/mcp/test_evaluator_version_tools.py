#  Copyright (c) ZenML GmbH 2026. All Rights Reserved.
"""MCP evaluator version creation: script blobs and declared specs."""

import uuid
from types import SimpleNamespace
from typing import Any, cast

import pytest
from pydantic import ValidationError

from kitaru.api_models.v1.evaluator import EvaluatorVersionDecisionRequest
from kitaru.api_models.v1.plugin import PackagePluginSource, ScriptPluginSource
from kitaru.mcp.errors import MCPToolError
from kitaru.mcp.lifecycle import MCPServerState
from kitaru.mcp.models.common import VersionScriptRead
from kitaru.mcp.models.evaluators import EvaluatorDraftAction, EvaluatorVersionCreate
from kitaru.mcp.models.registry import RegistryGetVersionScriptRequest
from kitaru.mcp.settings import MCPSettings
from kitaru.mcp.tools.evaluators import handle_evaluators_manage
from kitaru.mcp.tools.registry import handle_registry_read
from kitaru.mcp.tools.sources import get_script_source, upload_script
from kitaru_test_support import OPEN_EVALUATOR_SPEC_JSON


def _get_state(client: object) -> MCPServerState:
    return MCPServerState(MCPSettings(), cast(Any, client))


async def test_script_evaluator_version_requires_existing_exact_blob() -> None:
    blob_id = uuid.uuid4()
    calls: list[str] = []

    async def get_blob(item_id: uuid.UUID) -> object:
        calls.append("blob")
        return SimpleNamespace(id=item_id)

    async def create_version(
        _id: uuid.UUID, _request: object, idempotency_key: str | None = None
    ) -> object:
        calls.append("create_version")
        return SimpleNamespace()

    client = SimpleNamespace(
        blobs=SimpleNamespace(get=get_blob),
        evaluators=SimpleNamespace(create_version=create_version),
    )
    await handle_evaluators_manage(
        _get_state(client),
        EvaluatorVersionCreate(
            spec=OPEN_EVALUATOR_SPEC_JSON,
            operation="create_version",
            evaluator_id=uuid.uuid4(),
            source={
                "type": "script",
                "blob_id": blob_id,
                "entrypoint": "evaluate",
            },
        ),
    )
    assert calls == ["blob", "create_version"]


async def test_script_evaluator_version_rejects_mismatched_blob() -> None:
    blob_id = uuid.uuid4()
    create_calls: list[object] = []

    async def get_blob(_item_id: uuid.UUID) -> object:
        return SimpleNamespace(id=uuid.uuid4())

    async def create_version(_id: uuid.UUID, request: object) -> object:
        create_calls.append(request)
        return SimpleNamespace()

    client = SimpleNamespace(
        blobs=SimpleNamespace(get=get_blob),
        evaluators=SimpleNamespace(create_version=create_version),
    )
    with pytest.raises(MCPToolError, match="different blob"):
        await handle_evaluators_manage(
            _get_state(client),
            EvaluatorVersionCreate(
                spec=OPEN_EVALUATOR_SPEC_JSON,
                operation="create_version",
                evaluator_id=uuid.uuid4(),
                source={
                    "type": "script",
                    "blob_id": blob_id,
                    "entrypoint": "evaluate",
                },
            ),
        )
    assert create_calls == []


_PACKAGE_SOURCE = {
    "type": "package",
    "requirement": "example==1.2.3",
    "entrypoint": "example:evaluate",
}


def test_evaluator_version_requires_a_valid_spec() -> None:
    with pytest.raises(ValidationError, match="spec"):
        EvaluatorVersionCreate.model_validate(
            {
                "operation": "create_version",
                "evaluator_id": uuid.uuid4(),
                "source": _PACKAGE_SOURCE,
            }
        )
    with pytest.raises(ValidationError, match="Exactly one of name"):
        EvaluatorVersionCreate.model_validate(
            {
                "operation": "create_version",
                "evaluator_id": uuid.uuid4(),
                "source": _PACKAGE_SOURCE,
                "spec": {
                    "results": [
                        {
                            "types": ["float"],
                            "verdict": "never",
                            "method": "code",
                            "description": "A score.",
                        }
                    ]
                },
            }
        )
    with pytest.raises(ValidationError, match="description"):
        EvaluatorVersionCreate.model_validate(
            {
                "operation": "create_version",
                "evaluator_id": uuid.uuid4(),
                "source": _PACKAGE_SOURCE,
                "spec": {
                    "results": [
                        {
                            "name": "a",
                            "types": ["float"],
                            "verdict": "never",
                            "method": "code",
                        }
                    ]
                },
            }
        )


async def test_evaluator_version_sends_the_spec_to_the_sdk() -> None:
    requests: list[Any] = []

    async def create_version(
        _id: uuid.UUID, request: object, idempotency_key: str | None = None
    ) -> object:
        requests.append(request)
        return SimpleNamespace()

    client = SimpleNamespace(evaluators=SimpleNamespace(create_version=create_version))
    await handle_evaluators_manage(
        _get_state(client),
        EvaluatorVersionCreate(
            spec=OPEN_EVALUATOR_SPEC_JSON,
            operation="create_version",
            evaluator_id=uuid.uuid4(),
            source=_PACKAGE_SOURCE,
        ),
    )
    [request] = requests
    assert request.spec.model_dump(mode="json")["results"][0]["name_pattern"] == (
        "{result}"
    )


async def test_evaluator_version_sends_calibrated_from_to_the_sdk() -> None:
    requests: list[Any] = []

    async def create_version(
        _id: uuid.UUID, request: object, idempotency_key: str | None = None
    ) -> object:
        requests.append(request)
        return SimpleNamespace()

    client = SimpleNamespace(evaluators=SimpleNamespace(create_version=create_version))
    await handle_evaluators_manage(
        _get_state(client),
        EvaluatorVersionCreate(
            spec=OPEN_EVALUATOR_SPEC_JSON,
            operation="create_version",
            evaluator_id=uuid.uuid4(),
            source=_PACKAGE_SOURCE,
            calibrated_from=2,
        ),
    )
    [request] = requests
    assert request.calibrated_from == 2
    with pytest.raises(ValidationError, match="calibrated_from"):
        EvaluatorVersionCreate.model_validate(
            {
                "operation": "create_version",
                "evaluator_id": uuid.uuid4(),
                "source": _PACKAGE_SOURCE,
                "spec": OPEN_EVALUATOR_SPEC_JSON,
                "calibrated_from": 0,
            }
        )


async def test_create_draft_sends_base_version_and_spec() -> None:
    sent: list[tuple[uuid.UUID, Any]] = []

    async def create_draft(
        item_id: uuid.UUID, request: Any, idempotency_key: str | None = None
    ) -> object:
        sent.append((item_id, request))
        return SimpleNamespace()

    evaluator_id = uuid.uuid4()
    client = SimpleNamespace(evaluators=SimpleNamespace(create_draft=create_draft))
    await handle_evaluators_manage(
        _get_state(client),
        EvaluatorDraftAction(
            operation="create_draft",
            evaluator_id=evaluator_id,
            version=1,
            spec=OPEN_EVALUATOR_SPEC_JSON,
            description="Stricter",
        ),
    )

    [(item_id, request)] = sent
    assert item_id == evaluator_id
    assert request.model_dump(mode="json", exclude_unset=True) == {
        "calibrated_from": 1,
        "spec": OPEN_EVALUATOR_SPEC_JSON,
        "description": "Stricter",
    }


async def test_update_draft_patches_the_version_in_place() -> None:
    sent: list[tuple[int, Any]] = []

    async def update_version(_id: uuid.UUID, version: int, request: Any) -> object:
        sent.append((version, request))
        return SimpleNamespace()

    client = SimpleNamespace(evaluators=SimpleNamespace(update_version=update_version))
    await handle_evaluators_manage(
        _get_state(client),
        EvaluatorDraftAction(
            operation="update_draft",
            evaluator_id=uuid.uuid4(),
            version=2,
            source={
                "type": "package",
                "requirement": "judge==2.0.0",
                "entrypoint": "judge:run",
            },
        ),
    )

    [(version, request)] = sent
    assert version == 2
    assert set(request.model_fields_set) == {"source"}


@pytest.mark.parametrize(
    ("operation", "method"),
    [
        ("mark_ready", "mark_version_ready"),
        ("accept_version", "accept_version"),
        ("reject_version", "reject_version"),
        ("discard_version", "discard_version"),
    ],
)
async def test_version_decisions_call_their_endpoint(
    operation: str, method: str
) -> None:
    calls: list[str] = []

    def record(name: str) -> Any:
        async def call(
            _id: uuid.UUID,
            version: int,
            request: EvaluatorVersionDecisionRequest | None = None,
            **kwargs: object,
        ) -> object:
            sent = request.model_dump(exclude_none=True) if request else kwargs
            calls.append(f"{name}:{version}:{sent}")
            return SimpleNamespace()

        return call

    names = (
        "mark_version_ready",
        "accept_version",
        "reject_version",
        "discard_version",
    )
    client = SimpleNamespace(
        evaluators=SimpleNamespace(**{name: record(name) for name in names})
    )
    await handle_evaluators_manage(
        _get_state(client),
        EvaluatorDraftAction.model_validate(
            {"operation": operation, "evaluator_id": uuid.uuid4(), "version": 3}
        ),
    )

    kwargs = {"rollback": False} if method == "accept_version" else {}
    assert calls == [f"{method}:3:{kwargs}"]


async def test_accept_version_sends_rollback() -> None:
    sent: list[bool] = []

    async def accept_version(_id: uuid.UUID, _version: int, rollback: bool) -> object:
        sent.append(rollback)
        return SimpleNamespace()

    client = SimpleNamespace(evaluators=SimpleNamespace(accept_version=accept_version))
    await handle_evaluators_manage(
        _get_state(client),
        EvaluatorDraftAction(
            operation="accept_version",
            evaluator_id=uuid.uuid4(),
            version=1,
            rollback=True,
        ),
    )

    assert sent == [True]


async def test_update_draft_clears_description() -> None:
    sent: list[Any] = []

    async def update_version(_id: uuid.UUID, _version: int, request: Any) -> object:
        sent.append(request)
        return SimpleNamespace()

    client = SimpleNamespace(evaluators=SimpleNamespace(update_version=update_version))
    await handle_evaluators_manage(
        _get_state(client),
        EvaluatorDraftAction.model_validate(
            {
                "operation": "update_draft",
                "evaluator_id": uuid.uuid4(),
                "version": 2,
                "description": None,
            }
        ),
    )

    [request] = sent
    assert request.model_dump(exclude_unset=True) == {"description": None}


@pytest.mark.parametrize(
    "fields",
    [
        {"operation": "update_draft"},
        {"operation": "accept_version", "description": "no"},
        {"operation": "discard_version", "description": None},
        {"operation": "reject_version", "rollback": True},
    ],
)
def test_draft_action_rejects_invalid_fields(fields: dict[str, Any]) -> None:
    with pytest.raises(ValidationError):
        EvaluatorDraftAction.model_validate(
            {"evaluator_id": uuid.uuid4(), "version": 2, **fields}
        )


def _get_script_client(
    source: object,
    uploads: list[bytes],
    script: bytes = b"def judge():\n    return True\n",
) -> object:
    async def get_version(_id: uuid.UUID, _version: int) -> object:
        return SimpleNamespace(source=source)

    async def upload(content: bytes, *, media_type: str, filename: str) -> object:
        uploads.append(content)
        return SimpleNamespace(id=uuid.uuid4())

    async def download(_id: uuid.UUID) -> bytes:
        return script

    async def create_version(
        _id: uuid.UUID, request: Any, idempotency_key: str | None = None
    ) -> object:
        return request

    async def get(evaluator_id: uuid.UUID) -> object:
        return SimpleNamespace(id=evaluator_id, name="refund-review")

    return SimpleNamespace(
        blobs=SimpleNamespace(upload=upload, download=download),
        evaluators=SimpleNamespace(
            get=get, get_version=get_version, create_version=create_version
        ),
    )


async def test_script_text_is_uploaded_with_the_versions_entrypoint() -> None:
    uploads: list[bytes] = []
    source = ScriptPluginSource(blob_id=uuid.uuid4(), entrypoint="judge")
    script = await upload_script(
        _get_state(_get_script_client(source, uploads)),
        uuid.uuid4(),
        1,
        "def judge():\n    return False\n",
    )
    assert uploads == [b"def judge():\n    return False\n"]
    assert script.entrypoint == "judge"
    assert script.blob_id != source.blob_id


async def test_invalid_script_text_is_not_uploaded() -> None:
    uploads: list[bytes] = []
    source = ScriptPluginSource(blob_id=uuid.uuid4(), entrypoint="judge")
    with pytest.raises(MCPToolError, match="not valid Python"):
        await upload_script(
            _get_state(_get_script_client(source, uploads)), uuid.uuid4(), 1, "def ("
        )
    assert uploads == []


async def test_version_script_is_read_with_its_entrypoint() -> None:
    source = ScriptPluginSource(blob_id=uuid.uuid4(), entrypoint="judge")
    result = await handle_registry_read(
        _get_state(_get_script_client(source, [])),
        RegistryGetVersionScriptRequest(
            operation="get_version_script",
            evaluator_reference=str(uuid.uuid4()),
            version=1,
        ),
    )
    assert isinstance(result, VersionScriptRead)
    assert result.script == "def judge():\n    return True\n"
    assert result.entrypoint == "judge"


async def test_version_script_that_is_not_utf8_says_so() -> None:
    source = ScriptPluginSource(blob_id=uuid.uuid4(), entrypoint="judge")
    with pytest.raises(MCPToolError, match="not UTF-8 text"):
        await handle_registry_read(
            _get_state(_get_script_client(source, [], "# é".encode("latin-1"))),
            RegistryGetVersionScriptRequest(
                operation="get_version_script",
                evaluator_reference=str(uuid.uuid4()),
                version=1,
            ),
        )


async def test_package_version_has_no_script() -> None:
    package = PackagePluginSource(requirement="judge==1.0", entrypoint="judge:run")
    with pytest.raises(MCPToolError, match="runs a package"):
        await get_script_source(
            _get_state(_get_script_client(package, [])), uuid.uuid4(), 1
        )


def test_draft_takes_a_source_or_a_script() -> None:
    with pytest.raises(ValidationError, match="not both"):
        EvaluatorDraftAction(
            operation="create_draft",
            evaluator_id=uuid.uuid4(),
            version=1,
            script="x = 1",
            source=ScriptPluginSource(blob_id=uuid.uuid4(), entrypoint="judge"),
        )

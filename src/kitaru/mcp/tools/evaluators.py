#  Copyright (c) ZenML GmbH 2026. All Rights Reserved.
#
#  Licensed under the Apache License, Version 2.0 (the "License");
"""Evaluator parent and version management handler."""

from pydantic import ValidationError

from kitaru.api_models.v1.calibration_root_cause import (
    CalibrationRootCauseAssignRequest,
    CalibrationRootCauseUpdateRequest,
    EvaluatorVersionChangesUpdateRequest,
)
from kitaru.api_models.v1.evaluator import (
    EvaluatorCreateRequest,
    EvaluatorDraftCreateRequest,
    EvaluatorUpdateRequest,
    EvaluatorVersionCreateRequest,
    EvaluatorVersionDecisionRequest,
    EvaluatorVersionUpdateRequest,
)
from kitaru.api_models.v1.evaluator_expectation import (
    EvaluatorExpectationCreateRequest,
    ExpectationSource,
    ExpectationStatus,
)
from kitaru.api_models.v1.evaluator_spec import DeclaredEvaluatorSpec
from kitaru.mcp.errors import map_exception
from kitaru.mcp.lifecycle import MCPServerState
from kitaru.mcp.models.common import ExpectationWrite, RootCauseWrite
from kitaru.mcp.models.evaluators import (
    EvaluatorCreate,
    EvaluatorDraftAction,
    EvaluatorsManageRequest,
    EvaluatorUpdate,
    EvaluatorVersionCreate,
    ExpectationCreate,
    LabelingRoundAction,
    RootCauseAssign,
    RootCauseUpdate,
    VersionChangesSet,
)
from kitaru.mcp.tools.labeling_rounds import handle_labeling_round_action
from kitaru.mcp.tools.sources import check_script_blob, upload_script


async def handle_evaluators_manage(
    state: MCPServerState, request: EvaluatorsManageRequest
) -> object:
    """Perform one evaluator parent, version, or expectation mutation."""
    if isinstance(request, ExpectationCreate):
        # An agent may only propose; confirming is a person's judgment.
        fields = request.model_dump(
            include={
                "session_id",
                "name",
                "passed",
                "value",
                "score",
                "tolerance",
                "note",
                "split",
            },
            exclude_none=True,
        )
        try:
            create_request = EvaluatorExpectationCreateRequest(
                **fields,
                status=ExpectationStatus.PROPOSED,
                source=ExpectationSource.AGENT,
            )
        except ValidationError as error:
            # A proposal without a verdict, label, or score is a client-side
            # fault, not a failure of the Kitaru response against the MCP schema.
            raise map_exception(error) from error
        created = await state.client.evaluators.create_expectation(
            request.evaluator_id, create_request
        )
        return ExpectationWrite(expectation=created.model_dump(mode="json"))
    if isinstance(request, EvaluatorCreate):
        return await state.client.evaluators.create(
            EvaluatorCreateRequest(
                name=request.name,
                description=request.description,
                provider=request.provider,
                metadata=request.metadata,
                connection_schema=request.connection_schema,
            ),
            idempotency_key=request.idempotency_key,
        )
    if isinstance(request, EvaluatorUpdate):
        values = request.model_dump(
            include={"description", "metadata", "connection_schema"},
            exclude_unset=True,
        )
        if request.clear_description:
            values["description"] = None
        if request.clear_connection_schema:
            values["connection_schema"] = None
        return await state.client.evaluators.update(
            request.evaluator_id, EvaluatorUpdateRequest.model_validate(values)
        )
    if isinstance(request, EvaluatorVersionCreate):
        source = request.source
        await check_script_blob(state, source)
        return await state.client.evaluators.create_version(
            request.evaluator_id,
            EvaluatorVersionCreateRequest(
                source=source,
                display_version=request.display_version,
                spec=DeclaredEvaluatorSpec.model_validate(request.spec),
                calibrated_from=request.calibrated_from,
            ),
            idempotency_key=request.idempotency_key,
        )
    if isinstance(request, EvaluatorDraftAction):
        return await _handle_draft_action(state, request)
    if isinstance(request, RootCauseAssign | RootCauseUpdate | VersionChangesSet):
        return await _handle_root_cause_write(state, request)
    if isinstance(request, LabelingRoundAction):
        return await handle_labeling_round_action(state, request)
    display_version = None if request.clear_display_version else request.display_version
    return await state.client.evaluators.update_version(
        request.evaluator_id,
        request.version,
        EvaluatorVersionUpdateRequest(display_version=display_version),
    )


async def _handle_draft_action(
    state: MCPServerState, request: EvaluatorDraftAction
) -> object:
    """Perform one draft write or lifecycle decision on an evaluator version."""
    evaluators = state.client.evaluators
    if request.operation == "mark_ready":
        return await evaluators.mark_version_ready(
            request.evaluator_id, request.version
        )
    if request.operation == "accept_version":
        return await evaluators.accept_version(
            request.evaluator_id, request.version, rollback=request.rollback
        )
    if request.operation == "reject_version":
        return await evaluators.reject_version(
            request.evaluator_id,
            request.version,
            EvaluatorVersionDecisionRequest.model_validate(
                request.model_dump(include={"note"}, exclude_none=True)
            ),
        )
    if request.operation == "discard_version":
        return await evaluators.discard_version(
            request.evaluator_id,
            request.version,
            EvaluatorVersionDecisionRequest.model_validate(
                request.model_dump(include={"note"}, exclude_none=True)
            ),
        )
    source = request.source
    if request.script is not None:
        source = await upload_script(
            state, request.evaluator_id, request.version, request.script
        )
    else:
        await check_script_blob(state, source)
    fields: dict[str, object] = {}
    # An explicit null description clears it on update_draft.
    if "description" in request.model_fields_set:
        fields["description"] = request.description
    if source is not None:
        fields["source"] = source
    if request.spec is not None:
        fields["spec"] = DeclaredEvaluatorSpec.model_validate(request.spec)
    if request.operation == "create_draft":
        return await evaluators.create_draft(
            request.evaluator_id,
            EvaluatorDraftCreateRequest.model_validate(
                {**fields, "calibrated_from": request.version}
            ),
            idempotency_key=request.idempotency_key,
        )
    return await evaluators.update_version(
        request.evaluator_id,
        request.version,
        EvaluatorVersionUpdateRequest.model_validate(fields),
    )


async def _handle_root_cause_write(
    state: MCPServerState,
    request: RootCauseAssign | RootCauseUpdate | VersionChangesSet,
) -> RootCauseWrite:
    """Write root causes, their assignments in a run, or a draft's change lines."""
    root_causes = state.client.root_causes
    try:
        if isinstance(request, RootCauseAssign):
            # The server rejects test set runs, so an agent never groups the
            # held-out disagreements it must not see.
            result = await root_causes.assign(
                request.evaluator_id,
                request.run_id,
                CalibrationRootCauseAssignRequest.model_validate(
                    {
                        **request.model_dump(
                            include={
                                "root_causes",
                                "unassign_expectation_ids",
                                "replace",
                            },
                            exclude_none=True,
                        ),
                        "source": ExpectationSource.AGENT,
                    }
                ),
            )
        elif isinstance(request, RootCauseUpdate):
            fields = request.model_dump(
                include={"title", "description"}, exclude_none=True
            )
            if request.clear_description:
                fields["description"] = None
            fields["source"] = ExpectationSource.AGENT
            result = await root_causes.update(
                request.evaluator_id,
                request.root_cause_id,
                CalibrationRootCauseUpdateRequest.model_validate(fields),
            )
        else:
            result = await root_causes.update_version_changes(
                request.evaluator_id,
                request.version,
                EvaluatorVersionChangesUpdateRequest.model_validate(
                    {
                        "changes": [
                            item.model_dump(exclude_none=True) | {"change": item.change}
                            for item in request.changes
                        ]
                    }
                ),
            )
    except ValidationError as error:
        raise map_exception(error) from error
    return RootCauseWrite(result=result.model_dump(mode="json"))

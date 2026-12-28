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
"""Evaluators resource."""

import builtins
import uuid
from collections.abc import AsyncIterator
from typing import TYPE_CHECKING

from kitaru.api_models.v1.base import ListParams, Page
from kitaru.api_models.v1.evaluator import (
    EvaluatorChangeRequest,
    EvaluatorCreateRequest,
    EvaluatorDraftCreateRequest,
    EvaluatorListParams,
    EvaluatorResponse,
    EvaluatorUpdateRequest,
    EvaluatorVersionAcceptRequest,
    EvaluatorVersionCreateRequest,
    EvaluatorVersionDecisionRequest,
    EvaluatorVersionResponse,
    EvaluatorVersionUpdateRequest,
)
from kitaru.api_models.v1.evaluator_expectation import (
    CalibrationLabelChangesResponse,
    CalibrationRunListParams,
    CalibrationRunResponse,
    EvaluatorCalibrationCreateRequest,
    EvaluatorCalibrationResponse,
    EvaluatorCalibrationRunResponse,
    EvaluatorExpectationConfirmRequest,
    EvaluatorExpectationCreateRequest,
    EvaluatorExpectationListParams,
    EvaluatorExpectationResponse,
    EvaluatorExpectationUpdateRequest,
    ExpectationSplit,
)
from kitaru.client.references import (
    parse_version_reference,
    resolve_named_resource,
    resolve_plugin_version,
)
from kitaru.client.resources.pagination import iterate_pages

if TYPE_CHECKING:
    from kitaru.client.api_client import KitaruAPIClient


class EvaluatorsResource:
    """Evaluator API methods."""

    def __init__(self, client: "KitaruAPIClient") -> None:
        """Initialize the resource.

        Args:
            client: API client used to send requests.
        """
        self._client = client

    async def create(
        self, request: EvaluatorCreateRequest, idempotency_key: str | None = None
    ) -> EvaluatorResponse:
        """Create an evaluator.

        Args:
            request: Evaluator create request.
            idempotency_key: Idempotency key overriding the transport's
                random default.

        Raises:
            APIError: The request failed, including 409 for a duplicate name.

        Returns:
            Created evaluator.
        """
        response = await self._client.request(
            "POST",
            "/api/v1/evaluators",
            json=request.model_dump(mode="json", exclude_unset=True),
            idempotency_key=idempotency_key,
        )
        return EvaluatorResponse.model_validate(response.json())

    async def get(self, evaluator_id: uuid.UUID) -> EvaluatorResponse:
        """Get an evaluator by id.

        Args:
            evaluator_id: Id of the evaluator.

        Raises:
            APIError: The request failed, including 404 for a missing
                evaluator.

        Returns:
            Stored evaluator.
        """
        response = await self._client.request(
            "GET", f"/api/v1/evaluators/{evaluator_id}"
        )
        return EvaluatorResponse.model_validate(response.json())

    async def resolve(self, reference: uuid.UUID | str) -> EvaluatorResponse:
        """Resolve an evaluator by id or exact name.

        Args:
            reference: Evaluator UUID or exact name.

        Raises:
            ValueError: The string reference is blank.
            NotFoundError: No evaluator matches the UUID or exact name.
            AmbiguousReferenceError: More than one evaluator has the exact
                name.
            APIError: The request failed.

        Returns:
            Stored evaluator.
        """
        return await resolve_named_resource(
            self,
            reference,
            label="Evaluator",
            params_type=EvaluatorListParams,
        )

    async def list(
        self, params: EvaluatorListParams | None = None
    ) -> Page[EvaluatorResponse]:
        """List evaluators.

        Args:
            params: Evaluator list params.

        Raises:
            APIError: The request failed.

        Returns:
            Page of evaluators.
        """
        params = params or EvaluatorListParams()
        response = await self._client.request(
            "GET",
            "/api/v1/evaluators",
            params=params.model_dump(mode="json", exclude_unset=True),
        )
        return Page[EvaluatorResponse].model_validate(response.json())

    async def iter(
        self, params: EvaluatorListParams | None = None
    ) -> AsyncIterator[EvaluatorResponse]:
        """Iterate over all evaluators.

        Args:
            params: Evaluator list params.

        Raises:
            APIError: The request failed.

        Returns:
            Async iterator over every evaluator.
        """
        async for item in iterate_pages(params or EvaluatorListParams(), self.list):
            yield item

    async def update(
        self, evaluator_id: uuid.UUID, request: EvaluatorUpdateRequest
    ) -> EvaluatorResponse:
        """Update an evaluator.

        Args:
            evaluator_id: Id of the evaluator.
            request: Evaluator update request, unset fields stay unchanged.

        Raises:
            APIError: The request failed, including 404 for a missing
                evaluator.

        Returns:
            Updated evaluator.
        """
        response = await self._client.request(
            "PATCH",
            f"/api/v1/evaluators/{evaluator_id}",
            json=request.model_dump(mode="json", exclude_unset=True),
        )
        return EvaluatorResponse.model_validate(response.json())

    async def delete(self, evaluator_id: uuid.UUID) -> None:
        """Delete an evaluator, cascading its versions.

        Args:
            evaluator_id: Id of the evaluator.

        Raises:
            APIError: The request failed, including 404 for a missing
                evaluator.
        """
        await self._client.request("DELETE", f"/api/v1/evaluators/{evaluator_id}")

    async def create_version(
        self,
        evaluator_id: uuid.UUID,
        request: EvaluatorVersionCreateRequest,
        idempotency_key: str | None = None,
    ) -> EvaluatorVersionResponse:
        """Create an evaluator version.

        Args:
            evaluator_id: Id of the evaluator.
            request: Evaluator version create request.
            idempotency_key: Idempotency key overriding the transport's
                random default.

        Raises:
            APIError: The request failed, including 404 for a missing
                evaluator or blob.

        Returns:
            Created evaluator version.
        """
        response = await self._client.request(
            "POST",
            f"/api/v1/evaluators/{evaluator_id}/versions",
            json=request.model_dump(mode="json", exclude_unset=True),
            idempotency_key=idempotency_key,
        )
        return EvaluatorVersionResponse.model_validate(response.json())

    async def list_versions(
        self, evaluator_id: uuid.UUID, params: ListParams | None = None
    ) -> Page[EvaluatorVersionResponse]:
        """List an evaluator's versions.

        Args:
            evaluator_id: Id of the evaluator.
            params: List params.

        Raises:
            APIError: The request failed.

        Returns:
            Page of evaluator versions.
        """
        params = params or ListParams()
        response = await self._client.request(
            "GET",
            f"/api/v1/evaluators/{evaluator_id}/versions",
            params=params.model_dump(mode="json", exclude_unset=True),
        )
        return Page[EvaluatorVersionResponse].model_validate(response.json())

    async def iter_versions(
        self, evaluator_id: uuid.UUID, params: ListParams | None = None
    ) -> AsyncIterator[EvaluatorVersionResponse]:
        """Iterate over all of an evaluator's versions.

        Args:
            evaluator_id: Id of the evaluator.
            params: List params.

        Raises:
            APIError: The request failed.

        Returns:
            Async iterator over every evaluator version.
        """
        async for item in iterate_pages(
            params or ListParams(),
            lambda page_params: self.list_versions(evaluator_id, page_params),
        ):
            yield item

    async def get_version(
        self, evaluator_id: uuid.UUID, version: int
    ) -> EvaluatorVersionResponse:
        """Get an evaluator version by version number.

        Args:
            evaluator_id: Id of the evaluator.
            version: Version number.

        Raises:
            APIError: The request failed, including 404 for a missing
                version.

        Returns:
            Stored evaluator version.
        """
        response = await self._client.request(
            "GET", f"/api/v1/evaluators/{evaluator_id}/versions/{version}"
        )
        return EvaluatorVersionResponse.model_validate(response.json())

    async def resolve_version(self, reference: str) -> EvaluatorVersionResponse:
        """Resolve an evaluator version by ``PARENT@VERSION`` or ``PARENT@latest``.

        ``PARENT@latest`` resolves to the evaluator's current version, the one
        runs use when none is named, never to an unaccepted draft.

        Args:
            reference: Version reference where ``PARENT`` is an evaluator UUID
                or exact name.

        Raises:
            ValueError: The reference is malformed.
            NotFoundError: The evaluator or version was not found.
            AmbiguousReferenceError: More than one evaluator has the exact
                name.
            APIError: The request failed.

        Returns:
            Stored evaluator version.
        """
        parent_reference, requested = parse_version_reference(reference, "Evaluator")
        parent = await self.resolve(parent_reference)
        return await resolve_plugin_version(
            parent, requested, self.get_version, label="Evaluator"
        )

    async def update_version(
        self,
        evaluator_id: uuid.UUID,
        version: int,
        request: EvaluatorVersionUpdateRequest,
    ) -> EvaluatorVersionResponse:
        """Update an evaluator version, or the code and spec of a draft.

        Args:
            evaluator_id: Id of the evaluator.
            version: Version number.
            request: Evaluator version update request, unset fields stay
                unchanged.

        Raises:
            APIError: The request failed, including 404 for a missing
                version and 409 for a code or spec change to a version that
                has run.

        Returns:
            Updated evaluator version.
        """
        response = await self._client.request(
            "PATCH",
            f"/api/v1/evaluators/{evaluator_id}/versions/{version}",
            json=request.model_dump(mode="json", exclude_unset=True),
        )
        return EvaluatorVersionResponse.model_validate(response.json())

    async def create_draft(
        self,
        evaluator_id: uuid.UUID,
        request: EvaluatorDraftCreateRequest,
        idempotency_key: str | None = None,
    ) -> EvaluatorVersionResponse:
        """Start a draft of the next evaluator version from an existing version.

        Args:
            evaluator_id: Id of the evaluator.
            request: Evaluator draft create request.
            idempotency_key: Idempotency key overriding the transport's
                random default.

        Raises:
            APIError: The request failed, including 404 for a missing
                evaluator, base version, or blob and 409 for a base version
                still being written.

        Returns:
            Created draft, in the writing state.
        """
        response = await self._client.request(
            "POST",
            f"/api/v1/evaluators/{evaluator_id}/drafts",
            json=request.model_dump(mode="json", exclude_unset=True),
            idempotency_key=idempotency_key,
        )
        return EvaluatorVersionResponse.model_validate(response.json())

    async def _transition_version(
        self,
        evaluator_id: uuid.UUID,
        version: int,
        action: str,
        body: dict[str, object] | None = None,
    ) -> EvaluatorVersionResponse:
        """Post one lifecycle action on an evaluator version.

        Args:
            evaluator_id: Id of the evaluator.
            version: Version number.
            action: Path segment of the action.
            body: JSON body of the action, None sends none.

        Returns:
            Version after the action.
        """
        response = await self._client.request(
            "POST",
            f"/api/v1/evaluators/{evaluator_id}/versions/{version}/{action}",
            json=body,
        )
        return EvaluatorVersionResponse.model_validate(response.json())

    async def mark_version_ready(
        self, evaluator_id: uuid.UUID, version: int
    ) -> EvaluatorVersionResponse:
        """Mark a draft being written as ready to run.

        Args:
            evaluator_id: Id of the evaluator.
            version: Version number.

        Raises:
            APIError: The request failed, including 404 for a missing
                version and 409 for a version that has run.

        Returns:
            Draft ready to run.
        """
        return await self._transition_version(evaluator_id, version, "ready")

    async def request_version_changes(
        self, evaluator_id: uuid.UUID, version: int, request: str
    ) -> EvaluatorVersionResponse:
        """Send a draft back to writing with the changes a person asked for.

        Args:
            evaluator_id: Id of the evaluator.
            version: Version number.
            request: Changes the person asks for.

        Raises:
            APIError: The request failed, including 404 for a missing
                version and 409 for a version that has run.

        Returns:
            Draft being written again, with its `change_request`.
        """
        body = EvaluatorChangeRequest(request=request)
        return await self._transition_version(
            evaluator_id, version, "request-changes", body.model_dump(mode="json")
        )

    async def accept_version(
        self,
        evaluator_id: uuid.UUID,
        version: int,
        rollback: bool = False,
        expected_current_version: int | None = None,
    ) -> EvaluatorVersionResponse:
        """Accept a version that has run and make it the current version.

        Args:
            evaluator_id: Id of the evaluator.
            version: Version number.
            rollback: Confirm replacing the current version with one that was
                not drafted from it, such as an older accepted version.
            expected_current_version: Current version number the caller read;
                the server refuses with 409 when it changed since.

        Raises:
            APIError: The request failed, including 404 for a missing
                version and 409 for a version that has not run, was
                discarded, or replaces the current version without rollback.

        Returns:
            Accepted version.
        """
        request = EvaluatorVersionAcceptRequest(
            rollback=rollback, expected_current_version=expected_current_version
        )
        return await self._transition_version(
            evaluator_id, version, "accept", request.model_dump(mode="json")
        )

    async def reject_version(
        self,
        evaluator_id: uuid.UUID,
        version: int,
        request: EvaluatorVersionDecisionRequest | None = None,
    ) -> EvaluatorVersionResponse:
        """Reject a version that has run, keeping it in the history.

        Args:
            evaluator_id: Id of the evaluator.
            version: Version number.
            request: Why the version is turned down.

        Raises:
            APIError: The request failed, including 404 for a missing
                version and 409 for the current version, a version that has
                not run, or a discarded version.

        Returns:
            Rejected version.
        """
        request = request or EvaluatorVersionDecisionRequest()
        return await self._transition_version(
            evaluator_id,
            version,
            "reject",
            request.model_dump(mode="json", exclude_unset=True),
        )

    async def discard_version(
        self,
        evaluator_id: uuid.UUID,
        version: int,
        request: EvaluatorVersionDecisionRequest | None = None,
    ) -> EvaluatorVersionResponse:
        """Discard a draft that never ran, keeping it in the history.

        Args:
            evaluator_id: Id of the evaluator.
            version: Version number.
            request: Why the version is turned down.

        Raises:
            APIError: The request failed, including 404 for a missing
                version and 409 for a version that has run.

        Returns:
            Discarded version.
        """
        request = request or EvaluatorVersionDecisionRequest()
        return await self._transition_version(
            evaluator_id,
            version,
            "discard",
            request.model_dump(mode="json", exclude_unset=True),
        )

    async def create_expectation(
        self,
        evaluator_id: uuid.UUID,
        request: EvaluatorExpectationCreateRequest,
        idempotency_key: str | None = None,
    ) -> EvaluatorExpectationResponse:
        """Create an expectation of an evaluator for a session.

        Args:
            evaluator_id: Id of the evaluator.
            request: Evaluator expectation create request.
            idempotency_key: Idempotency key overriding the transport's
                random default.

        Raises:
            APIError: The request failed, including 404 when the evaluator
                or the session does not exist and 409 when the evaluator
                already has an expectation for the session and name.

        Returns:
            Created evaluator expectation.
        """
        response = await self._client.request(
            "POST",
            f"/api/v1/evaluators/{evaluator_id}/expectations",
            json=request.model_dump(mode="json", exclude_unset=True),
            idempotency_key=idempotency_key,
        )
        return EvaluatorExpectationResponse.model_validate(response.json())

    async def list_expectations(
        self,
        evaluator_id: uuid.UUID,
        params: EvaluatorExpectationListParams | None = None,
    ) -> Page[EvaluatorExpectationResponse]:
        """List the expectations of an evaluator.

        Args:
            evaluator_id: Id of the evaluator.
            params: Evaluator expectation list params.

        Raises:
            APIError: The request failed, including 404 for a missing
                evaluator.

        Returns:
            Page of evaluator expectations.
        """
        params = params or EvaluatorExpectationListParams()
        response = await self._client.request(
            "GET",
            f"/api/v1/evaluators/{evaluator_id}/expectations",
            params=params.model_dump(mode="json", exclude_unset=True),
        )
        return Page[EvaluatorExpectationResponse].model_validate(response.json())

    async def iter_expectations(
        self,
        evaluator_id: uuid.UUID,
        params: EvaluatorExpectationListParams | None = None,
    ) -> AsyncIterator[EvaluatorExpectationResponse]:
        """Iterate over all of an evaluator's expectations.

        Args:
            evaluator_id: Id of the evaluator.
            params: Evaluator expectation list params.

        Raises:
            APIError: The request failed.

        Returns:
            Async iterator over every evaluator expectation.
        """
        async for item in iterate_pages(
            params or EvaluatorExpectationListParams(),
            lambda page_params: self.list_expectations(evaluator_id, page_params),
        ):
            yield item

    async def update_expectation(
        self,
        evaluator_id: uuid.UUID,
        expectation_id: uuid.UUID,
        request: EvaluatorExpectationUpdateRequest,
    ) -> EvaluatorExpectationResponse:
        """Update an expectation of an evaluator.

        Args:
            evaluator_id: Id of the evaluator.
            expectation_id: Id of the evaluator expectation.
            request: Evaluator expectation update request, unset fields stay
                unchanged.

        Raises:
            APIError: The request failed, including 404 for a missing
                expectation and 409 for a hidden test-set proposal the
                request sets no expected result for.

        Returns:
            Updated evaluator expectation.
        """
        response = await self._client.request(
            "PATCH",
            f"/api/v1/evaluators/{evaluator_id}/expectations/{expectation_id}",
            json=request.model_dump(mode="json", exclude_unset=True),
        )
        return EvaluatorExpectationResponse.model_validate(response.json())

    async def confirm_expectations(
        self,
        evaluator_id: uuid.UUID,
        request: EvaluatorExpectationConfirmRequest,
        idempotency_key: str | None = None,
    ) -> builtins.list[EvaluatorExpectationResponse]:
        """Confirm expectations of an evaluator.

        Args:
            evaluator_id: Id of the evaluator.
            request: Evaluator expectation confirm request.
            idempotency_key: Idempotency key overriding the transport's
                random default.

        Raises:
            APIError: The request failed, including 404 for a missing
                expectation and 409 for a hidden test-set proposal.

        Returns:
            Confirmed evaluator expectations in request order.
        """
        response = await self._client.request(
            "POST",
            f"/api/v1/evaluators/{evaluator_id}/expectations/confirm",
            json=request.model_dump(mode="json", exclude_unset=True),
            idempotency_key=idempotency_key,
        )
        return [
            EvaluatorExpectationResponse.model_validate(item)
            for item in response.json()
        ]

    async def delete_expectation(
        self, evaluator_id: uuid.UUID, expectation_id: uuid.UUID
    ) -> None:
        """Delete an expectation of an evaluator.

        Args:
            evaluator_id: Id of the evaluator.
            expectation_id: Id of the evaluator expectation.

        Raises:
            APIError: The request failed, including 404 for a missing
                expectation.
        """
        await self._client.request(
            "DELETE",
            f"/api/v1/evaluators/{evaluator_id}/expectations/{expectation_id}",
        )

    async def calibrate_version(
        self,
        evaluator_id: uuid.UUID,
        version: int,
        request: EvaluatorCalibrationCreateRequest | None = None,
        idempotency_key: str | None = None,
    ) -> EvaluatorCalibrationRunResponse:
        """Score the expected sessions an evaluator version has not scored.

        Args:
            evaluator_id: Id of the evaluator.
            version: Version number.
            request: Evaluator calibration create request.
            idempotency_key: Idempotency key overriding the transport's
                random default.

        Raises:
            APIError: The request failed, including 404 for a missing
                evaluator or version.

        Returns:
            Created jobs, per agent and batch, and the earlier jobs still
            scoring sessions of the set.
        """
        request = request or EvaluatorCalibrationCreateRequest()
        response = await self._client.request(
            "POST",
            f"/api/v1/evaluators/{evaluator_id}/versions/{version}/calibrate",
            json=request.model_dump(mode="json", exclude_unset=True),
            idempotency_key=idempotency_key,
        )
        return EvaluatorCalibrationRunResponse.model_validate(response.json())

    async def get_calibration(
        self,
        evaluator_id: uuid.UUID,
        version: int,
        name: str | None = None,
        split: ExpectationSplit | None = None,
        compare_to: int | None = None,
    ) -> EvaluatorCalibrationResponse:
        """Compare an evaluator version's evaluations with its expectations.

        Args:
            evaluator_id: Id of the evaluator.
            version: Version number.
            name: Evaluation name, None covers every name.
            split: Set to list rows of, None covers every set.
            compare_to: Second version number to compare alongside, None
                resolves to the newest earlier version that scored an
                expectation.

        Raises:
            APIError: The request failed, including 404 for a missing
                evaluator or version.

        Returns:
            Evaluator calibration.
        """
        params: dict[str, str | int] = {}
        if name is not None:
            params["name"] = name
        if split is not None:
            params["split"] = split.value
        if compare_to is not None:
            params["compare_to"] = compare_to
        response = await self._client.request(
            "GET",
            f"/api/v1/evaluators/{evaluator_id}/versions/{version}/calibration",
            params=params,
        )
        return EvaluatorCalibrationResponse.model_validate(response.json())

    async def list_calibration_runs(
        self,
        evaluator_id: uuid.UUID,
        params: CalibrationRunListParams | None = None,
    ) -> Page[CalibrationRunResponse]:
        """List the calibration runs of an evaluator.

        Args:
            evaluator_id: Id of the evaluator.
            params: Calibration run list params.

        Raises:
            APIError: The request failed, including 404 for a missing
                evaluator.

        Returns:
            Page of calibration runs.
        """
        params = params or CalibrationRunListParams()
        response = await self._client.request(
            "GET",
            f"/api/v1/evaluators/{evaluator_id}/calibration-runs",
            params=params.model_dump(mode="json", exclude_unset=True),
        )
        return Page[CalibrationRunResponse].model_validate(response.json())

    async def iter_calibration_runs(
        self,
        evaluator_id: uuid.UUID,
        params: CalibrationRunListParams | None = None,
    ) -> AsyncIterator[CalibrationRunResponse]:
        """Iterate over all of an evaluator's calibration runs.

        Args:
            evaluator_id: Id of the evaluator.
            params: Calibration run list params.

        Raises:
            APIError: The request failed.

        Returns:
            Async iterator over every calibration run.
        """
        async for item in iterate_pages(
            params or CalibrationRunListParams(),
            lambda page_params: self.list_calibration_runs(evaluator_id, page_params),
        ):
            yield item

    async def get_calibration_run(
        self, evaluator_id: uuid.UUID, run_id: uuid.UUID
    ) -> CalibrationRunResponse:
        """Get a calibration run of an evaluator.

        Args:
            evaluator_id: Id of the evaluator.
            run_id: Id of the calibration run.

        Raises:
            APIError: The request failed, including 404 for a missing run.

        Returns:
            Calibration run.
        """
        response = await self._client.request(
            "GET", f"/api/v1/evaluators/{evaluator_id}/calibration-runs/{run_id}"
        )
        return CalibrationRunResponse.model_validate(response.json())

    async def get_calibration_run_calibration(
        self,
        evaluator_id: uuid.UUID,
        run_id: uuid.UUID,
        name: str | None = None,
    ) -> EvaluatorCalibrationResponse:
        """Compare a run's version with the expected results the run copied.

        Args:
            evaluator_id: Id of the evaluator.
            run_id: Id of the calibration run.
            name: Evaluation name, None covers every name.

        Raises:
            APIError: The request failed, including 404 for a missing run.

        Returns:
            Evaluator calibration against the run's snapshot.
        """
        response = await self._client.request(
            "GET",
            f"/api/v1/evaluators/{evaluator_id}/calibration-runs/{run_id}/calibration",
            params={"name": name} if name is not None else {},
        )
        return EvaluatorCalibrationResponse.model_validate(response.json())

    async def list_calibration_run_label_changes(
        self, evaluator_id: uuid.UUID, run_id: uuid.UUID
    ) -> CalibrationLabelChangesResponse:
        """List how a run's expected results differ from the previous run's.

        Args:
            evaluator_id: Id of the evaluator.
            run_id: Id of the calibration run.

        Raises:
            APIError: The request failed, including 404 for a missing run.

        Returns:
            Label changes in expectation id order.
        """
        response = await self._client.request(
            "GET",
            f"/api/v1/evaluators/{evaluator_id}/calibration-runs/{run_id}"
            "/label-changes",
        )
        return CalibrationLabelChangesResponse.model_validate(response.json())

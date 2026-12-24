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
"""Experiment run evaluation aggregation use cases."""

import uuid
from collections import defaultdict
from typing import Any

from kitaru.api_models.v1.evaluation import EvaluationDataType
from kitaru.server.application.interfaces.evaluation_repository import (
    EvaluationRepository,
)
from kitaru.server.application.interfaces.experiment_run_repository import (
    ExperimentRunRepository,
)
from kitaru.server.application.interfaces.replay_repository import ReplayRepository
from kitaru.server.application.interfaces.session_repository import SessionRepository
from kitaru.server.application.models.auth import AuthContext
from kitaru.server.domain.base import ValidationError
from kitaru.server.domain.evaluation import Evaluation
from kitaru.server.domain.evaluation_aggregate import (
    MAX_STR_VALUE_LENGTH,
    EvaluationAggregate,
    EvaluationAggregateGroup,
    EvaluationStats,
    ReplayEvaluations,
    is_countable_str_value,
)
from kitaru.server.domain.replay import Replay
from kitaru.server.domain.session import Session

MAX_VALUE_REPLAYS = 50
MAX_AGGREGATE_GROUPS = 100

GroupKey = tuple[str, uuid.UUID | None, EvaluationDataType]


def _validate_group_by(value: str) -> None:
    """Validate an evaluation aggregate ``group_by`` selector.

    Args:
        value: Raw ``group_by`` selector.

    Raises:
        ValidationError: The selector is not ``"tag"`` or ``"metadata.<key>"``.
    """
    if value == "tag":
        return
    if value.startswith("metadata."):
        key = value.removeprefix("metadata.")
        if (
            key
            and key.strip() == key
            and all(segment.strip() for segment in key.split("."))
        ):
            return
    raise ValidationError("group_by must be 'tag' or 'metadata.<key>'")


def _format_bucket_value(value: Any, *, group_by: str) -> str | None:
    """Normalize a metadata value into a discrete string bucket key.

    Args:
        value: Raw metadata value extracted from a session.
        group_by: Selector used to read the metadata value.

    Raises:
        ValidationError: The value is not a scalar or is a string that does
            not fit the discrete label rule.

    Returns:
        String bucket key, or None when the value is None.
    """
    if value is None:
        return None
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, (int, float)):
        return str(value)
    if isinstance(value, str):
        if not is_countable_str_value(value):
            raise ValidationError(
                f"{group_by} contains a string value that cannot be used as a "
                f"group key; values must be at most {MAX_STR_VALUE_LENGTH} "
                "printable single-line characters and not JSON objects or arrays"
            )
        return value
    raise ValidationError(
        f"{group_by} contains a non-scalar value ({type(value).__name__}) that "
        "cannot be used as a group key"
    )


def _get_metadata_bucket_key(
    metadata: dict[str, Any], path: str, *, group_by: str
) -> str | None:
    """Resolve a metadata key or dotted path into a bucket key.

    Checks for a literal top-level key matching ``path`` first, then walks
    dot-separated nested dictionaries.

    Args:
        metadata: Session metadata mapping.
        path: Key or dotted path after the ``metadata.`` prefix.
        group_by: Selector used to read the metadata value.

    Raises:
        ValidationError: The resolved value is not a valid bucket label.

    Returns:
        Normalized bucket key, or None when missing or null.
    """
    if path in metadata:
        return _format_bucket_value(metadata[path], group_by=group_by)
    current: Any = metadata
    for segment in path.split("."):
        if not isinstance(current, dict) or segment not in current:
            return None
        current = current[segment]
    return _format_bucket_value(current, group_by=group_by)


def _get_session_bucket_keys(
    session: Session | None, group_by: str
) -> list[str | None]:
    """Resolve every bucket key that a baseline session belongs to.

    Args:
        session: Loaded baseline session, or None when absent.
        group_by: Validated ``"tag"`` or ``"metadata.<key>"`` selector.

    Raises:
        ValidationError: A resolved metadata value is not a valid bucket label.

    Returns:
        One or more bucket keys; ``[None]`` when the attribute is absent.
    """
    if session is None:
        return [None]
    if group_by == "tag":
        names = sorted({tag.name for tag in session.tags})
        return list(names) if names else [None]
    path = group_by.removeprefix("metadata.")
    return [_get_metadata_bucket_key(session.metadata, path, group_by=group_by)]


def _group_evaluations_by_key(
    replays: list[Replay],
    session_evaluations: dict[uuid.UUID, dict[GroupKey, Evaluation]],
) -> tuple[dict[GroupKey, list[Evaluation]], dict[GroupKey, list[Evaluation]]]:
    """Index deduplicated baseline evaluations and result evaluations by key.

    Args:
        replays: Replays contributing to an aggregate or group.
        session_evaluations: Evaluations indexed by session id and group key.

    Returns:
        Tuple of baseline evaluation lists and result evaluation lists keyed
        by ``GroupKey``.
    """
    baseline_ids = list(dict.fromkeys(replay.baseline_session_id for replay in replays))
    baseline_groups: dict[GroupKey, list[Evaluation]] = defaultdict(list)
    for session_id in baseline_ids:
        for key, evaluation in session_evaluations.get(session_id, {}).items():
            baseline_groups[key].append(evaluation)

    result_groups: dict[GroupKey, list[Evaluation]] = defaultdict(list)
    for replay in replays:
        if replay.result_session_id is None:
            continue
        for key, evaluation in session_evaluations.get(
            replay.result_session_id, {}
        ).items():
            result_groups[key].append(evaluation)

    return baseline_groups, result_groups


class ExperimentRunEvaluationService:
    """Aggregate pinned evaluation evidence for an experiment run."""

    def __init__(
        self,
        repository: ExperimentRunRepository,
        replay_repository: ReplayRepository,
        evaluation_repository: EvaluationRepository,
        session_repository: SessionRepository,
    ) -> None:
        """Initialize the service.

        Args:
            repository: Experiment run repository.
            replay_repository: Replay repository.
            evaluation_repository: Evaluation repository.
            session_repository: Session repository for baseline metadata and
                tags.
        """
        self._repository = repository
        self._replays = replay_repository
        self._evaluations = evaluation_repository
        self._sessions = session_repository

    async def list_evaluation_aggregates(
        self,
        experiment_run_id: uuid.UUID,
        group_by: str | None = None,
        *,
        actor: AuthContext,
    ) -> list[EvaluationAggregate]:
        """Aggregate evaluations linked to every replay in a run.

        Args:
            experiment_run_id: Id of the experiment run.
            group_by: Optional baseline session grouping selector, either
                ``"tag"`` or ``"metadata.<key>"``.
            actor: Caller context.

        Raises:
            ExperimentRunNotFound: No run has this id.
            ValidationError: ``group_by`` is invalid, encounters a non-label
                metadata value, or produces too many distinct groups.

        Returns:
            Groups sorted by name, data type, and evaluator version id, each
            with whole-run statistics, the 50 most recent replay pairs, and
            optional per-group statistics.
        """
        _ = actor
        if group_by is not None:
            _validate_group_by(group_by)

        await self._repository.get(experiment_run_id)
        replays = await self._replays.list_by_experiment_run(experiment_run_id)
        replays.sort(key=lambda replay: replay.id)
        baseline_session_ids = list(
            dict.fromkeys(replay.baseline_session_id for replay in replays)
        )

        grouped_replays: list[tuple[str | None, list[Replay]]] | None = None
        if group_by is not None:
            sessions = await self._sessions.get_many(
                baseline_session_ids, include_payloads=False
            )
            buckets: dict[str | None, list[Replay]] = defaultdict(list)
            for replay in replays:
                session = sessions.get(replay.baseline_session_id)
                for bucket_key in _get_session_bucket_keys(session, group_by):
                    buckets[bucket_key].append(replay)
            if len(buckets) > MAX_AGGREGATE_GROUPS:
                raise ValidationError(
                    f"group_by produced {len(buckets)} distinct groups, "
                    f"exceeding the maximum of {MAX_AGGREGATE_GROUPS}"
                )
            grouped_replays = sorted(
                buckets.items(),
                key=lambda item: (item[0] is None, item[0] or ""),
            )

        linked = await self._evaluations.list_replay_evaluations(
            [replay.id for replay in replays]
        )

        # One evaluator config per run and pinned adoption yield at most one
        # evaluation per session and group. Task writes reject duplicate names.
        session_evaluations: dict[uuid.UUID, dict[GroupKey, Evaluation]] = defaultdict(
            dict
        )
        evaluator_info: dict[uuid.UUID | None, tuple[str | None, int | None]] = {}
        for _, item in linked:
            evaluation = item.evaluation
            key = (
                evaluation.name,
                evaluation.evaluator_version_id,
                evaluation.data_type,
            )
            session_evaluations[evaluation.session_id][key] = evaluation
            evaluator_info[evaluation.evaluator_version_id] = (
                item.evaluator_name,
                item.evaluator_version,
            )

        baseline_groups, result_groups = _group_evaluations_by_key(
            replays, session_evaluations
        )
        indexed_buckets: (
            list[
                tuple[
                    str | None,
                    dict[GroupKey, list[Evaluation]],
                    dict[GroupKey, list[Evaluation]],
                ]
            ]
            | None
        ) = None
        if grouped_replays is not None:
            indexed_buckets = [
                (
                    bucket_key,
                    *_group_evaluations_by_key(bucket_replays, session_evaluations),
                )
                for bucket_key, bucket_replays in grouped_replays
            ]

        recent = replays[-MAX_VALUE_REPLAYS:]
        aggregates: list[EvaluationAggregate] = []
        for key in sorted(
            set(baseline_groups) | set(result_groups),
            key=lambda group_key: (
                group_key[0],
                group_key[2],
                str(group_key[1]) if group_key[1] is not None else "",
            ),
        ):
            name, evaluator_version_id, data_type = key
            evaluator_name, evaluator_version = evaluator_info.get(
                evaluator_version_id, (None, None)
            )
            baseline_stats, result_stats = EvaluationStats.aggregate_pair(
                data_type,
                baseline_groups.get(key, []),
                result_groups.get(key, []),
            )
            groups: list[EvaluationAggregateGroup] | None = None
            if indexed_buckets is not None:
                groups = []
                for bucket_key, bucket_baseline, bucket_result in indexed_buckets:
                    group_baseline_stats, group_result_stats = (
                        EvaluationStats.aggregate_pair(
                            data_type,
                            bucket_baseline.get(key, []),
                            bucket_result.get(key, []),
                        )
                    )
                    groups.append(
                        EvaluationAggregateGroup(
                            key=bucket_key,
                            baseline=group_baseline_stats,
                            result=group_result_stats,
                        )
                    )
            aggregates.append(
                EvaluationAggregate(
                    name=name,
                    evaluator_version_id=evaluator_version_id,
                    evaluator_name=evaluator_name,
                    evaluator_version=evaluator_version,
                    data_type=data_type,
                    baseline=baseline_stats,
                    result=result_stats,
                    replays=[
                        ReplayEvaluations(
                            replay_id=replay.id,
                            baseline=session_evaluations.get(
                                replay.baseline_session_id, {}
                            ).get(key),
                            result=session_evaluations.get(
                                replay.result_session_id, {}
                            ).get(key)
                            if replay.result_session_id is not None
                            else None,
                        )
                        for replay in recent
                    ],
                    groups=groups,
                )
            )
        return aggregates

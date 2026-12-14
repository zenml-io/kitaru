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
"""PostgreSQL backfill and downgrade tests for migration 029."""

import json
import uuid

import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from conftest import db_settings, drop_test_database, postgres_available
from kitaru.api_models.v1.insight import (
    BinnedArtifact,
    CategoricalArtifact,
    EvidenceArtifact,
    StatGridArtifact,
    TextArtifact,
)
from kitaru.server.adapters.db.repositories.account_repository import (
    SQLAccountRepository,
)
from kitaru.server.adapters.db.repositories.agent_repository import SQLAgentRepository
from kitaru.server.adapters.db.repositories.insight_repository import (
    SQLInsightRepository,
)
from kitaru.server.database.migrations.alembic import Alembic
from kitaru.server.database.service import DatabaseService
from kitaru.server.domain.account import Account
from kitaru.server.domain.agent import Agent

STRUCTURED_REPORTS_REVISION = "029_structured_insight_reports"
PREVIOUS_REVISION = "028_session_sort_indexes"


async def test_upgrade_groups_invocation_siblings_and_downgrade_restores_rows() -> None:
    """Group invocation siblings into one structured report and cleanly downgrade."""
    if not await postgres_available():
        pytest.skip("PostgreSQL is not reachable")
    settings = db_settings()
    await DatabaseService.create_db(settings)
    engine = create_async_engine(DatabaseService.generate_database_uri(settings))
    try:
        alembic = Alembic(engine)
        await alembic.upgrade(PREVIOUS_REVISION)
        factory = async_sessionmaker(
            bind=engine, class_=AsyncSession, expire_on_commit=False
        )
        invocation_id = uuid.uuid4()
        session_a = uuid.uuid4()
        node_a = uuid.uuid4()
        grouped_first_id = uuid.uuid4()
        grouped_second_id = uuid.uuid4()
        standalone_binned_id = uuid.uuid4()
        standalone_single_cat_id = uuid.uuid4()

        async with factory() as session:
            owner = await SQLAccountRepository(session).create(Account(name="owner"))
            agent = await SQLAgentRepository(session).create(
                Agent(owner_id=owner.id, name="assistant")
            )
            insert_sql = text(
                "INSERT INTO insight (id, owner_id, agent_id, invocation_id, name, "
                "title, description, type, data, metadata, created, updated) VALUES "
                "(:id, :owner_id, :agent_id, :invocation_id, :name, :title, "
                ":description, :type, CAST(:data AS jsonb), CAST(:metadata AS jsonb), "
                "now(), now())"
            )
            # Sibling with position=1 inserted before position=0 to verify sorting.
            await session.execute(
                insert_sql,
                {
                    "id": grouped_second_id,
                    "owner_id": owner.id,
                    "agent_id": agent.id,
                    "invocation_id": invocation_id,
                    "name": "tool-errors",
                    "title": "Tool errors concentrate in search",
                    "description": "Search timed out in 9 sessions.",
                    "type": "categorical",
                    "data": json.dumps(
                        {
                            "type": "categorical",
                            "unit": "sessions",
                            "values": [
                                {"label": f"tool-{i}", "value": 10 - i}
                                for i in range(10)
                            ],
                        }
                    ),
                    "metadata": json.dumps(
                        {
                            "kitaru.insights/v1": {
                                "position": 1,
                                "contributing_session_ids": [str(session_a)],
                            }
                        }
                    ),
                },
            )
            await session.execute(
                insert_sql,
                {
                    "id": grouped_first_id,
                    "owner_id": owner.id,
                    "agent_id": agent.id,
                    "invocation_id": invocation_id,
                    "name": "policy-skip",
                    "title": "Refunds skip the policy check",
                    "description": "31 sessions skipped check_refund_policy.",
                    "type": "text",
                    "data": json.dumps(
                        {"type": "text", "content": "Detailed narrative."}
                    ),
                    "metadata": json.dumps(
                        {
                            "kitaru.insights/v1": {
                                "position": 0,
                                "check_first": "Confirm order edits happened first.",
                                "cta_label": "Investigate refunds",
                                "investigation_prompt": "Inspect refund sessions.",
                                "contributing_session_ids": [str(session_a)],
                                "evidence": [
                                    {
                                        "session_id": str(session_a),
                                        "node_id": str(node_a),
                                        "signal": "issue_refund",
                                    }
                                ],
                                "coverage": {
                                    "sessions_analyzed": 214,
                                    "sessions_available": 250,
                                    "caveats": ["stopped at 250"],
                                },
                                "context": {"source_import": {"provider": "Langfuse"}},
                            }
                        }
                    ),
                },
            )
            # Standalone binned insight (no invocation_id).
            await session.execute(
                insert_sql,
                {
                    "id": standalone_binned_id,
                    "owner_id": owner.id,
                    "agent_id": agent.id,
                    "invocation_id": None,
                    "name": "latency",
                    "title": "Latency spread",
                    "description": None,
                    "type": "binned",
                    "data": json.dumps(
                        {
                            "type": "binned",
                            "unit": "seconds",
                            "bins": [
                                {"lower_bound": None, "upper_bound": 5, "count": 10},
                                {"lower_bound": 5, "upper_bound": None, "count": 3},
                            ],
                        }
                    ),
                    "metadata": json.dumps({}),
                },
            )
            # Standalone 1-item categorical insight -> promoted to StatGridArtifact.
            await session.execute(
                insert_sql,
                {
                    "id": standalone_single_cat_id,
                    "owner_id": owner.id,
                    "agent_id": agent.id,
                    "invocation_id": None,
                    "name": "only-one",
                    "title": "Single category",
                    "description": "Only one value observed.",
                    "type": "categorical",
                    "data": json.dumps(
                        {
                            "type": "categorical",
                            "unit": "sessions",
                            "values": [{"label": "failed", "value": 4}],
                        }
                    ),
                    "metadata": json.dumps({}),
                },
            )
            await session.commit()

        await alembic.upgrade(STRUCTURED_REPORTS_REVISION)
        assert await alembic.current_revisions() == [STRUCTURED_REPORTS_REVISION]
        await alembic.upgrade("head")

        async with factory() as session:
            repo = SQLInsightRepository(session)
            # Grouped pair collapsed into the position=0 row with 2 ordered findings.
            report = await repo.get(grouped_first_id)
            assert report.status == "new"
            assert report.source_provider == "Langfuse"
            assert report.summary == "31 sessions skipped check_refund_policy."
            assert report.coverage is not None
            assert report.coverage.sessions_analyzed == 214
            assert report.coverage.sessions_available == 250
            assert report.coverage.caveats == ["stopped at 250"]
            assert report.highlight is not None
            assert report.highlight.finding_id == "policy-skip"
            assert [finding.id for finding in report.findings] == [
                "policy-skip",
                "tool-errors",
            ]
            first_finding, second_finding = report.findings
            assert isinstance(first_finding.artifacts[0], TextArtifact)
            assert isinstance(first_finding.artifacts[1], EvidenceArtifact)
            assert first_finding.check_first == "Confirm order edits happened first."
            assert first_finding.action is not None
            assert first_finding.action.label == "Investigate refunds"
            # 10 legacy categories folded to 8 (top 7 + "Other") to satisfy Zuri's cap.
            assert isinstance(second_finding.artifacts[0], CategoricalArtifact)
            assert len(second_finding.artifacts[0].values) == 8
            assert second_finding.artifacts[0].values[-1].label == "Other"

            # Standalone binned row preserved as BinnedArtifact.
            binned = await repo.get(standalone_binned_id)
            assert len(binned.findings) == 1
            assert isinstance(binned.findings[0].artifacts[0], BinnedArtifact)

            # Single-item legacy categorical promoted to StatGridArtifact.
            single_cat = await repo.get(standalone_single_cat_id)
            assert isinstance(single_cat.findings[0].artifacts[0], StatGridArtifact)

            count = await session.scalar(text("SELECT count(*) FROM insight"))
            assert count == 3

        await alembic.downgrade(PREVIOUS_REVISION)
        assert await alembic.current_revisions() == [PREVIOUS_REVISION]
        async with engine.connect() as connection:
            downgraded = {
                row.id: (row.type, row.description)
                for row in (
                    await connection.execute(
                        text("SELECT id, type, description FROM insight")
                    )
                ).all()
            }
        assert set(downgraded) == {
            grouped_first_id,
            standalone_binned_id,
            standalone_single_cat_id,
        }
        assert downgraded[grouped_first_id] == (
            "text",
            "31 sessions skipped check_refund_policy.",
        )
        assert downgraded[standalone_binned_id] == ("binned", None)
        assert downgraded[standalone_single_cat_id] == (
            "text",
            "Only one value observed.",
        )
    finally:
        await engine.dispose()
        await drop_test_database(settings)


async def test_upgrade_preserves_overflow_findings_bins_and_normalizes_labels() -> None:
    """Verify overflow rows, >12 bins, messy labels, and strict downgrade."""
    if not await postgres_available():
        pytest.skip("PostgreSQL is not reachable")
    settings = db_settings()
    await DatabaseService.create_db(settings)
    engine = create_async_engine(DatabaseService.generate_database_uri(settings))
    try:
        alembic = Alembic(engine)
        await alembic.upgrade(PREVIOUS_REVISION)
        factory = async_sessionmaker(
            bind=engine, class_=AsyncSession, expire_on_commit=False
        )
        overflow_invocation_id = uuid.uuid4()
        messy_cat_id = uuid.uuid4()
        large_hist_id = uuid.uuid4()

        async with factory() as session:
            owner = await SQLAccountRepository(session).create(Account(name="owner"))
            agent = await SQLAgentRepository(session).create(
                Agent(owner_id=owner.id, name="assistant")
            )
            insert_sql = text(
                "INSERT INTO insight (id, owner_id, agent_id, invocation_id, name, "
                "title, description, type, data, metadata, created, updated) VALUES "
                "(:id, :owner_id, :agent_id, :invocation_id, :name, :title, "
                ":description, :type, CAST(:data AS jsonb), CAST(:metadata AS jsonb), "
                "now(), now())"
            )
            # 35 legacy siblings under one invocation_id -> chunked into 30 + 5.
            for idx in range(35):
                await session.execute(
                    insert_sql,
                    {
                        "id": uuid.uuid4(),
                        "owner_id": owner.id,
                        "agent_id": agent.id,
                        "invocation_id": overflow_invocation_id,
                        "name": f"card-{idx}",
                        "title": f"Card {idx}",
                        "description": f"Summary {idx}",
                        "type": "text",
                        "data": json.dumps({"type": "text", "content": f"Body {idx}"}),
                        "metadata": json.dumps(
                            {"kitaru.insights/v1": {"position": idx}}
                        ),
                    },
                )
            # >8 categories with empty label AND existing "Other" in first 7.
            await session.execute(
                insert_sql,
                {
                    "id": messy_cat_id,
                    "owner_id": owner.id,
                    "agent_id": agent.id,
                    "invocation_id": None,
                    "name": "messy-cats",
                    "title": "Messy categories",
                    "description": "Empty and duplicate Other labels.",
                    "type": "categorical",
                    "data": json.dumps(
                        {
                            "type": "categorical",
                            "unit": "calls",
                            "values": [
                                {"label": "", "value": 10},
                                {"label": "Other", "value": 5},
                                *[{"label": f"cat-{i}", "value": 1} for i in range(8)],
                            ],
                        }
                    ),
                    "metadata": json.dumps({}),
                },
            )
            # 16-bin legacy histogram -> coalesced to 12 bins preserving total count.
            await session.execute(
                insert_sql,
                {
                    "id": large_hist_id,
                    "owner_id": owner.id,
                    "agent_id": agent.id,
                    "invocation_id": None,
                    "name": "large-hist",
                    "title": "Sixteen bins",
                    "description": "Wide distribution.",
                    "type": "binned",
                    "data": json.dumps(
                        {
                            "type": "binned",
                            "unit": "ms",
                            "bins": [
                                {
                                    "lower_bound": None if i == 0 else i * 10,
                                    "upper_bound": None if i == 15 else (i + 1) * 10,
                                    "count": i + 1,
                                }
                                for i in range(16)
                            ],
                        }
                    ),
                    "metadata": json.dumps({}),
                },
            )
            await session.commit()

        await alembic.upgrade(STRUCTURED_REPORTS_REVISION)
        await alembic.upgrade("head")
        async with factory() as session:
            repo = SQLInsightRepository(session)
            all_ids = [
                row.id
                for row in (
                    await session.execute(
                        text(
                            "SELECT id FROM insight WHERE invocation_id = :inv "
                            "ORDER BY created ASC, id ASC"
                        ),
                        {"inv": overflow_invocation_id},
                    )
                ).all()
            ]
            assert len(all_ids) == 2
            chunk_sizes = sorted(
                [len((await repo.get(rid)).findings) for rid in all_ids]
            )
            assert chunk_sizes == [5, 30]

            messy = await repo.get(messy_cat_id)
            cat_art = messy.findings[0].artifacts[0]
            assert isinstance(cat_art, CategoricalArtifact)
            labels = [v.label for v in cat_art.values]
            assert len(labels) == 8
            assert len(set(labels)) == 8
            assert all(label.strip() for label in labels)
            assert labels[-1] == "Other"
            assert sum(v.value for v in cat_art.values) == 23

            hist = await repo.get(large_hist_id)
            bin_art = hist.findings[0].artifacts[0]
            assert isinstance(bin_art, BinnedArtifact)
            assert len(bin_art.bins) == 12
            assert bin_art.bins[0].lower_bound is None
            assert bin_art.bins[-1].upper_bound is None
            assert sum(b.count for b in bin_art.bins) == sum(range(1, 17))

        # Downgrade must strip v2-only keys (style, presentation) for strict v1 models.
        await alembic.downgrade(PREVIOUS_REVISION)
        async with engine.connect() as connection:
            restored = {
                row.id: row.data
                for row in (
                    await connection.execute(text("SELECT id, data FROM insight"))
                ).all()
            }
        assert set(restored[messy_cat_id].keys()) == {"type", "unit", "values"}
        assert set(restored[large_hist_id].keys()) == {"type", "unit", "bins"}
        for rid in all_ids:
            assert set(restored[rid].keys()) == {"type", "content"}
    finally:
        await engine.dispose()
        await drop_test_database(settings)

import type { EvaluatorVersionResponse } from "@zenml-io/kitaru";

export function createEvaluatorVersionFixture(
  versionId: string,
  evaluatorId: string,
  blobId: string,
): EvaluatorVersionResponse {
  return {
    created: "2026-08-14T00:00:00Z",
    display_version: "1.0",
    id: versionId,
    evaluator_id: evaluatorId,
    method: "deterministic",
    source: { blob_id: blobId, entrypoint: "evaluate", type: "script" },
    spec: {
      spec_version: 1,
      results: [
        {
          name: "policy_correct",
          types: ["bool"],
          verdict: "always",
          method: "code",
          required: true,
          description: "Policy check.",
        },
      ],
    },
    spec_origin: "declared",
    state: "accepted",
    updated: "2026-08-14T00:00:00Z",
    version: 1,
  };
}

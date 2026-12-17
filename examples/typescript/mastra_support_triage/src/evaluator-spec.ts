import type {
  DeclaredEvaluatorSpec,
  EvaluatorVersionCreateRequest,
  EvaluatorVersionResponse,
  KitaruClient,
} from "@zenml-io/kitaru";

/** Results the support triage scorers return, declared with their evaluator version. */
const SCORER_SPEC: DeclaredEvaluatorSpec = {
  results: [
    {
      name: "decision_structure",
      types: ["float"],
      min_score: 0,
      max_score: 1,
      verdict: "always",
      method: "code",
      required: true,
      description: "Share of required decision fields; passes at 0.8.",
    },
    {
      name: "trace_completeness",
      types: ["float"],
      min_score: 0,
      max_score: 1,
      verdict: "always",
      method: "code",
      required: true,
      description: "Share of expected trace evidence that was recorded.",
    },
    {
      name: "side_effect_safety",
      types: ["float"],
      min_score: 0,
      max_score: 1,
      verdict: "always",
      method: "code",
      required: true,
      description: "1 when one refund review was queued, mocked on replay.",
    },
  ],
};

/** Build the version request for the evaluator script stored in a blob. */
export function buildScorerVersionRequest(blobId: string) {
  return {
    display_version: "v1",
    source: {
      blob_id: blobId,
      entrypoint: "evaluate",
      type: "script" as const,
    },
    spec: SCORER_SPEC,
  } satisfies EvaluatorVersionCreateRequest;
}

export async function getEvaluatorVersionById(
  client: KitaruClient,
  evaluatorId: string,
  versionId: string,
): Promise<EvaluatorVersionResponse> {
  for await (const version of client.evaluators.iterVersions(evaluatorId)) {
    if (version.id === versionId) return version;
  }
  throw new Error(
    `Evaluator ${evaluatorId} does not contain version ${versionId}`,
  );
}

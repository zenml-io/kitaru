import type {
  DeclaredEvaluatorSpec,
  EvaluatorVersionCreateRequest,
} from "@zenml-io/kitaru";

/** Results the policy evaluator returns, declared with its evaluator version. */
const POLICY_EVALUATOR_SPEC: DeclaredEvaluatorSpec = {
  results: [
    {
      name: "policy_correct",
      types: ["bool"],
      verdict: "always",
      method: "code",
      required: true,
      description: "Reported and accepted actions match the reviewed outcome.",
    },
  ],
};

/** Build the version request for the evaluator script stored in a blob. */
export function buildPolicyEvaluatorVersionRequest(blobId: string) {
  return {
    display_version: "1.0",
    source: {
      blob_id: blobId,
      entrypoint: "evaluate",
      type: "script" as const,
    },
    spec: POLICY_EVALUATOR_SPEC,
  } satisfies EvaluatorVersionCreateRequest;
}

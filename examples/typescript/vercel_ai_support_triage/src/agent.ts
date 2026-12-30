import { openai } from "@ai-sdk/openai";
import type { AdapterClient } from "@zenml-io/kitaru/adapter";
import type { KitaruCostInput } from "@zenml-io/kitaru-vercel-ai";
import { createKitaruToolLoopAgent } from "@zenml-io/kitaru-vercel-ai";
import { type LanguageModel, stepCountIs } from "ai";

import { createDeterministicModel } from "./deterministic-model.js";
import { supportTools } from "./tools.js";

export const REQUESTED_MODEL_ID = "openai/gpt-6-luna";

export const SUPPORT_INSTRUCTIONS = `
You are a support-triage agent. For every case:
1. Call lookupAccount with the account ID from the request.
2. Call lookupOrder with the order ID from the request.
3. If the order is delayed and chargeCount is greater than one, call
   queueRefundReview exactly once with only the orderId.
4. Return a concise JSON decision with decision, evidence, risk, and nextAction.
Never claim that an action was queued unless the tool returned queued=true.
`.trim();

// Published gpt-6-luna list prices in US dollars per million tokens. Kitaru
// stores whatever cost the adapter sends and never prices a call itself, so a
// session has no cost estimate without a calculator like this one. The sibling
// mastra_support_triage example carries the same two prices and the same
// estimateSupportCost helper; each example stays copy-pasteable on its own, so
// update both whenever OpenAI reprices the model.
const INPUT_USD_PER_MILLION = 0.1;
const OUTPUT_USD_PER_MILLION = 0.5;

function configuredModel(replay = false): LanguageModel {
  if (process.env.KITARU_VERCEL_AI_TEST_MODEL === "1") {
    return createDeterministicModel(replay);
  }
  return openai("gpt-6-luna");
}

export function resolveModel(modelId: string): LanguageModel {
  if (modelId !== REQUESTED_MODEL_ID) {
    throw new Error(`Unsupported model override: ${modelId}`);
  }
  return configuredModel(true);
}

export function estimateSupportCost({
  tokens,
}: KitaruCostInput): number | null {
  if (!tokens) {
    return null;
  }
  const input = tokens.input_tokens ?? 0;
  const output = tokens.output_tokens ?? 0;
  const dollars =
    (input * INPUT_USD_PER_MILLION + output * OUTPUT_USD_PER_MILLION) /
    1_000_000;
  // Binary floating point turns a price like 0.00019215 into a long tail of
  // digits that the dashboard would show verbatim.
  return Number(dollars.toFixed(10));
}

export function createSupportAgent(client?: AdapterClient) {
  return createKitaruToolLoopAgent(
    {
      id: "support-triage",
      instructions: SUPPORT_INSTRUCTIONS,
      maxOutputTokens: 2000,
      model: configuredModel(),
      stopWhen: stepCountIs(5),
      tools: supportTools,
    },
    {
      agentId: requiredEnvironment("KITARU_AGENT_ID"),
      agentVersionId: process.env.KITARU_AGENT_VERSION_ID,
      allowedReplayModels: [REQUESTED_MODEL_ID],
      client,
      costCalculator: estimateSupportCost,
      requestedModelId: REQUESTED_MODEL_ID,
      resolveModel,
      sessionName: "Vercel AI SDK support triage",
    },
  );
}

export function requiredEnvironment(name: string): string {
  const value = process.env[name];
  if (!value) {
    throw new Error(`${name} is required`);
  }
  return value;
}

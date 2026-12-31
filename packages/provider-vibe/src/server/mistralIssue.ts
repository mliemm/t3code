// https://docs.mistral.ai/resources/error-glossary
export function mistralIssue(status: unknown, code: unknown) {
  if (status === 401 || status === 403 || code === "invalid_api_key") return "auth";
  switch (typeof code === "number" ? String(code) : code) {
    case "model_unauthorized":
    case "completion_unauthorized":
      return "auth";
    case "2304":
      return "vibe";
    case "2303":
    case "insufficient_quota":
    case "quota_exceeded":
      return "quota";
    case "2300":
    case "2309":
    case "2310":
    case "2311":
    case "2312":
    case "2313":
      return "spending";
    case "2308":
      return "credits";
    case "2306":
    case "2314":
      return "plan";
    case "2302":
      return "invoice";
    case "model_billing_denied":
    case "completion_billing_denied":
      return "billing";
    case "3505":
    case "3801":
      return "capacity";
    case "1300":
    case "rate_limit_exceeded":
      return "throttle";
  }
  return status === 402 ? "billing" : status === 429 ? "throttle" : undefined;
}

export const MISTRAL_ISSUE_MESSAGES = {
  auth: "Mistral rejected the key or its permissions. Check https://console.mistral.ai/api-keys",
  billing:
    "Mistral blocked this request for billing. Check payments at https://admin.mistral.ai/organization/billing",
  capacity: "Mistral has no capacity for this request. Try again later.",
  credits:
    "Mistral reports that prepaid credits ran out. Top up at https://admin.mistral.ai/organization/billing",
  invoice:
    "A Mistral payment failed. Review outstanding invoices at https://admin.mistral.ai/organization/billing",
  plan: "This Mistral plan does not include API access. Review https://admin.mistral.ai/subscription/upgrade",
  quota: "Mistral’s API allowance ran out. Check https://admin.mistral.ai/organization/usage",
  spending:
    "A Mistral spending limit was reached. Check https://admin.mistral.ai/organization/spending-limits",
  throttle:
    "Mistral rate limited this request. Try again later. Review https://admin.mistral.ai/plateforme/limits",
  vibe: "Mistral’s Vibe allowance ran out. Check https://admin.mistral.ai/organization/usage",
} satisfies Record<NonNullable<ReturnType<typeof mistralIssue>>, string>;

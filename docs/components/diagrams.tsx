import type { CSSProperties, ReactNode } from "react";

// Shared primitives ---------------------------------------------------------

type Tone =
  "default" | "accent" | "muted" | "warn" | "success" | "danger" | "info";

const toneBorder = (tone: Tone) => {
  switch (tone) {
    case "accent":
      return "color-mix(in oklab, var(--color-fd-primary) 55%, transparent)";
    case "warn":
      return "color-mix(in oklab, #f59e0b 55%, transparent)";
    case "success":
      return "color-mix(in oklab, #10b981 55%, transparent)";
    case "danger":
      return "color-mix(in oklab, #ef4444 55%, transparent)";
    case "info":
      return "color-mix(in oklab, #6366f1 55%, transparent)";
    case "muted":
      return "var(--color-fd-border)";
    default:
      return "var(--color-fd-border)";
  }
};
const toneFill = (tone: Tone) => {
  switch (tone) {
    case "accent":
      return "color-mix(in oklab, var(--color-fd-primary) 10%, transparent)";
    case "warn":
      return "color-mix(in oklab, #f59e0b 10%, transparent)";
    case "success":
      return "color-mix(in oklab, #10b981 10%, transparent)";
    case "danger":
      return "color-mix(in oklab, #ef4444 10%, transparent)";
    case "info":
      return "color-mix(in oklab, #6366f1 10%, transparent)";
    case "muted":
      return "color-mix(in oklab, var(--color-fd-muted-foreground) 5%, transparent)";
    default:
      return "var(--color-fd-card)";
  }
};
const toneText = (tone: Tone) =>
  tone === "muted"
    ? "var(--color-fd-muted-foreground)"
    : "var(--color-fd-foreground)";

const mono = "var(--font-mono, ui-monospace, SFMono-Regular, Menlo, monospace)";

function DiagramFrame({
  children,
  compact,
}: {
  children: ReactNode;
  compact?: boolean;
}) {
  return (
    <figure
      style={{
        margin: "28px 0",
        padding: compact ? "20px 16px" : "28px 20px",
        border: "1px solid var(--color-fd-border)",
        borderRadius: 14,
        background:
          "color-mix(in oklab, var(--color-fd-muted-foreground) 3%, transparent)",
        overflowX: "auto",
      }}
    >
      {children}
    </figure>
  );
}

function Node({
  title,
  subtitle,
  bullets,
  tone = "default",
  isMono,
  minWidth = 180,
  fullWidth,
  conceptual,
}: {
  title: ReactNode;
  subtitle?: ReactNode;
  bullets?: string[];
  tone?: Tone;
  isMono?: boolean;
  minWidth?: number;
  fullWidth?: boolean;
  conceptual?: boolean;
}) {
  return (
    <div
      style={{
        display: "flex",
        flexDirection: "column",
        alignItems: "flex-start",
        gap: 4,
        padding: "10px 14px",
        minWidth: fullWidth ? undefined : minWidth,
        width: fullWidth ? "100%" : undefined,
        border: `1px ${conceptual ? "dashed" : "solid"} ${toneBorder(tone)}`,
        background: conceptual ? "transparent" : toneFill(tone),
        color: toneText(tone),
        borderRadius: 10,
        fontSize: 13,
        lineHeight: 1.35,
        opacity: conceptual ? 0.75 : 1,
      }}
    >
      <span
        style={{
          fontFamily: isMono ? mono : "inherit",
          fontWeight: 600,
          color: "var(--color-fd-foreground)",
          fontSize: 13.5,
        }}
      >
        {title}
      </span>
      {subtitle ? (
        <span
          style={{
            fontSize: 11.5,
            color: "var(--color-fd-muted-foreground)",
            fontWeight: 400,
          }}
        >
          {subtitle}
        </span>
      ) : null}
      {bullets && bullets.length > 0 ? (
        <ul
          style={{
            margin: "6px 0 0",
            padding: 0,
            listStyle: "none",
            display: "flex",
            flexDirection: "column",
            gap: 2,
            fontSize: 11.5,
            color: "var(--color-fd-muted-foreground)",
          }}
        >
          {bullets.map((b) => (
            <li
              key={b}
              style={{
                display: "flex",
                gap: 6,
                alignItems: "flex-start",
              }}
            >
              <span
                aria-hidden
                style={{
                  color: "var(--color-fd-muted-foreground)",
                  fontFamily: mono,
                  fontSize: 10,
                  lineHeight: 1.6,
                }}
              >
                ·
              </span>
              <span style={{ fontFamily: mono, fontSize: 11 }}>{b}</span>
            </li>
          ))}
        </ul>
      ) : null}
    </div>
  );
}

function HArrow({ label }: { label?: string }) {
  return (
    <div
      style={{
        display: "flex",
        flexDirection: "column",
        alignItems: "center",
        color: "var(--color-fd-muted-foreground)",
        fontSize: 11,
        lineHeight: 1,
        padding: "0 4px",
        minWidth: 40,
      }}
    >
      <svg width="44" height="12" viewBox="0 0 44 12" aria-hidden>
        <path
          d="M0 6 H38 M34 2 L38 6 L34 10"
          fill="none"
          stroke="currentColor"
          strokeWidth="1.4"
          strokeLinecap="round"
          strokeLinejoin="round"
        />
      </svg>
      {label ? (
        <span
          style={{
            marginTop: 4,
            fontFamily: mono,
            color: "var(--color-fd-muted-foreground)",
          }}
        >
          {label}
        </span>
      ) : null}
    </div>
  );
}

function Caption({ children }: { children: ReactNode }) {
  return (
    <figcaption
      style={{
        marginTop: 14,
        textAlign: "center",
        fontSize: 12.5,
        color: "var(--color-fd-muted-foreground)",
        fontStyle: "italic",
      }}
    >
      {children}
    </figcaption>
  );
}

const col: CSSProperties = {
  display: "flex",
  flexDirection: "column",
  gap: 10,
};

// ============================================================
// Returns agent tutorial diagrams
// ============================================================

function NumberedStep({
  number,
  title,
  children,
}: {
  number: number;
  title: string;
  children: ReactNode;
}) {
  return (
    <div
      style={{
        display: "grid",
        gridTemplateColumns: "42px 1fr",
        gap: 12,
        alignItems: "center",
      }}
    >
      <span
        style={{
          display: "grid",
          placeItems: "center",
          width: 38,
          height: 38,
          border: `1px solid ${toneBorder("accent")}`,
          borderRadius: "50%",
          background: "var(--color-fd-card)",
          color: "var(--color-fd-primary)",
          fontSize: 14,
          fontWeight: 700,
        }}
      >
        {number}
      </span>
      <Node title={title} subtitle={children} tone="muted" fullWidth />
    </div>
  );
}

export function ReturnsAgentOverviewDiagram() {
  return (
    <DiagramFrame>
      <div style={{ ...col, gap: 12, minWidth: 640 }}>
        <NumberedStep number={1} title="Read the ticket">
          Identify a return, refund, delivery problem, or missing order.
        </NumberedStep>
        <NumberedStep number={2} title="Look up the order">
          <code>lookup_order</code> returns the product, category, price,
          delivery state, and earlier actions.
        </NumberedStep>
        <div
          style={{
            display: "grid",
            gridTemplateColumns: "1fr 1fr",
            gap: 10,
            marginLeft: 54,
          }}
        >
          <Node
            title="Delivery problem"
            subtitle={
              <>
                <code>check_shipping</code> returns the carrier status.
              </>
            }
            tone="info"
            fullWidth
          />
          <Node
            title="Return or refund"
            subtitle={
              <>
                <code>get_return_policy</code> returns the category rules.
              </>
            }
            tone="warn"
            fullWidth
          />
        </div>
        <NumberedStep number={3} title="Choose a resolution">
          Select a refund, replacement, escalation, or rejection from the
          evidence returned by the tools.
        </NumberedStep>
        <NumberedStep number={4} title="Act, then reply">
          Run <code>issue_refund</code>, <code>create_replacement</code>, or{" "}
          <code>escalate_to_human</code> when required, then return a structured
          resolution and customer reply.
        </NumberedStep>
      </div>
      <Caption>
        The agent decides what to do, while its tool calls and results record
        what it looked up and which action actually succeeded.
      </Caption>
    </DiagramFrame>
  );
}

export function ReturnsTraceEvidenceDiagram() {
  return (
    <DiagramFrame compact>
      <div
        style={{
          display: "flex",
          alignItems: "center",
          justifyContent: "center",
          minWidth: 760,
        }}
      >
        <Node
          title="Customer ticket"
          subtitle="The request the agent received"
          tone="muted"
          minWidth={140}
        />
        <HArrow />
        <Node
          title="Lookup evidence"
          subtitle="Order, policy, or shipping results"
          tone="info"
          minWidth={165}
        />
        <HArrow />
        <Node
          title="Terminal action"
          subtitle="Accepted, rejected, or not attempted"
          tone="warn"
          minWidth={165}
        />
        <HArrow />
        <Node
          title="Final resolution"
          subtitle="Structured outcome and customer reply"
          tone="success"
          minWidth={170}
        />
      </div>
      <Caption>
        Read the complete sequence. A customer reply can claim an action
        happened, but only the recorded tool result shows whether it succeeded.
      </Caption>
    </DiagramFrame>
  );
}

import React from "react";
import { TextDecoder as NodeTextDecoder, TextEncoder as NodeTextEncoder } from "node:util";
import { act, fireEvent, render, screen, waitFor } from "@testing-library/react";
import "@testing-library/jest-dom/jest-globals";
import { beforeEach, describe, expect, it, jest } from "@jest/globals";
import { buildReactFlowElements } from "../lib/graphLayout";
import { setStoredApiKey, streamQueryGraphRAG } from "../lib/api";
import { SettingsView } from "../components/SettingsView";
import { GraphView } from "../components/GraphView";
import { InvestigationsView } from "../components/InvestigationsView";
import { EvaluationsAIView } from "../components/EvaluationsAIView";
import Home from "../app/page";

function mockJsonResponse(body: unknown, status = 200): Response {
  return {
    ok: status >= 200 && status < 300,
    status,
    json: async () => body,
  } as unknown as Response;
}

describe("ChronoGraph Frontend", () => {
  beforeEach(() => {
    jest.restoreAllMocks();
  });

  it("builds positioned React Flow nodes and highlighted edges", () => {
    const { nodes, edges } = buildReactFlowElements(
      [
        { id: "Person:alice", label: "Alice", type: "Person", degree: 2 },
        { id: "Technology:aws", label: "AWS", type: "Technology", degree: 3 },
      ],
      [
        {
          id: "e1",
          source: "Person:alice",
          target: "Technology:aws",
          relation: "RAISED_CONCERN",
          timestamp: "2023-01-12T10:00:00Z",
          source_id: "slack-001",
        },
      ],
      "Person:alice"
    );

    expect(nodes).toHaveLength(2);
    expect(nodes[0].type).toBe("entityNode");
    expect(edges).toHaveLength(1);
    expect(edges[0].label).toContain("RAISED_CONCERN");
    expect(edges[0].animated).toBe(true);
  });

  it("renders all 7 navigation views, real telemetry, chat query fallback, and graph explorer", async () => {
    const fetchMock = jest.fn(async (input: RequestInfo | URL) => {
      const url = String(input);
      if (url.includes("/api/health")) {
        return mockJsonResponse({
          status: "ok",
          neo4j_available: false,
          neo4j_error: null,
          demo_mode: true,
          ollama_available: true,
          ollama_model: "llama3:instruct",
          ollama_models: ["llama3:instruct"],
          ollama_error: null,
          extraction_mode: "auto",
          synthesis_mode: "auto",
          totals: {
            source_records: 26,
            synthetic_records: 26,
            extracted_entities: 24,
            graph_relationships: 42,
            historical_events: 12,
          },
        });
      }
      if (url.includes("/api/analytics")) {
        return mockJsonResponse({
          totals: {
            source_records: 26,
            synthetic_records: 26,
            extracted_entities: 24,
            graph_relationships: 42,
            historical_events: 12,
            communities: 2,
          },
          entities_by_type: { Technology: 10, Person: 7 },
          relationships_by_type: { ADVOCATED_FOR: 6 },
          sources_by_type: { slack: 9, github: 8, jira: 9 },
          monthly_activity: [{ month: "2023-01", count: 2 }],
          communities: [{ community_id: 0, size: 12, members: ["Alice", "GCP"] }],
          recent_ingestions: [],
          latest_investigations: [],
        });
      }
      if (url.includes("/api/conversations")) {
        return mockJsonResponse({ conversations: [] });
      }
      if (url.includes("/api/query/stream")) {
        return mockJsonResponse({ detail: "fallback test" }, 500);
      }
      if (url.includes("/api/query")) {
        return mockJsonResponse({
          answer: "### Confirmed Facts\n- Bob proposed evaluating GCP [slack-002].",
          evidence: [
            {
              source_id: "slack-002",
              source_type: "slack",
              timestamp: "2023-03-04T09:30:00Z",
              text: "Bob proposed evaluating GCP.",
              entities: ["Bob", "GCP"],
              relationships: [],
              relevance_reason: "Graph match: Bob -[ADVOCATED_FOR]-> GCP",
            },
          ],
          citations: [
            {
              source_id: "slack-002",
              source_type: "slack",
              timestamp: "2023-03-04T09:30:00Z",
              excerpt: "Bob proposed evaluating GCP.",
              entities: ["Bob", "GCP"],
              connection: "Bob ADVOCATED_FOR GCP",
            },
          ],
          subgraph: { nodes: [], edges: [] },
          follow_up_questions: ["What happened after the GCP migration decision was approved?"],
          session_id: "chat-test-1",
          graph_available: false,
          llm_available: false,
          synthesis_mode: "heuristic_fallback",
          note: "Demo mode",
        });
      }
      if (url.includes("/api/sources/slack-002")) {
        return mockJsonResponse({
          source_id: "slack-002",
          source_type: "slack",
          source_name: "Slack (#platform-architecture)",
          original_ref: "#platform-architecture/slack-002",
          synthetic: true,
          timestamp: "2023-03-04T09:30:00Z",
          title: "Slack message in #platform-architecture",
          text: "Bob proposed evaluating GCP.",
          event_type: "PROPOSED",
          people: ["Bob"],
          technologies: ["GCP"],
          decisions: [],
          events: [],
          entities: ["Bob", "GCP"],
          relationships: [],
        });
      }
      if (url.includes("/api/sources")) {
        return mockJsonResponse({
          sources: [
            {
              source_id: "slack-002",
              source_type: "slack",
              source_name: "Slack (#platform-architecture)",
              original_ref: "#platform-architecture/slack-002",
              synthetic: true,
              timestamp: "2023-03-04T09:30:00Z",
              title: "Slack message in #platform-architecture",
              text: "Bob proposed evaluating GCP.",
              event_type: "PROPOSED",
              people: ["Bob"],
              technologies: ["GCP"],
              decisions: [],
              events: [],
              entities: ["Bob", "GCP"],
              relationships: [],
            },
            {
              source_id: "github-live-1",
              source_type: "github",
              source_name: "GitHub (acme/infra)",
              original_ref: "https://github.com/acme/infra/pull/7",
              synthetic: false,
              timestamp: "2023-09-01T10:00:00Z",
              title: "PR #7: GKE cutover",
              text: "Chen merged Terraform GKE cutover PR.",
              event_type: "COMMITTED_CODE",
              people: ["Chen"],
              technologies: ["GKE"],
              decisions: [],
              events: [],
              entities: ["Chen", "GKE"],
              relationships: [],
            },
          ],
          total: 2,
        });
      }
      if (url.includes("/api/graph")) {
        return mockJsonResponse({
          nodes: [
            { id: "Person:bob", label: "Bob", type: "Person", degree: 1 },
            { id: "Technology:gcp", label: "GCP", type: "Technology", degree: 1 },
          ],
          edges: [
            {
              id: "e-bob-gcp",
              source: "Person:bob",
              target: "Technology:gcp",
              relation: "ADVOCATED_FOR",
              timestamp: "2023-03-04T09:30:00Z",
              source_id: "slack-002",
            },
          ],
          graph_available: false,
          demo_mode: true,
        });
      }
      if (url.includes("/api/timeline")) {
        return mockJsonResponse({
          events: [
            {
              source_id: "slack-001",
              source_type: "slack",
              timestamp: "2023-01-12T10:00:00Z",
              title: "Slack · #platform",
              text: "Alice raised concerns about rising AWS costs.",
              event_type: "RAISED_CONCERN",
              people: ["Alice"],
              technologies: ["AWS"],
              decisions: [],
              events: [],
              entities: ["Alice", "AWS"],
              relationships: [],
            },
          ],
          total: 1,
          graph_available: false,
        });
      }
      if (url.includes("/api/connectors/github/test")) {
        return mockJsonResponse({
          ok: true,
          provider: "github",
          login: "chronograph-sync",
        });
      }
      if (url.includes("/api/connectors/github/sync")) {
        return mockJsonResponse({
          provider: "github",
          run_id: "run-gh-1",
          records_fetched: 1,
          records_valid: 1,
          records_duplicates: 0,
          records_failed: 0,
          records_stored_in_neo4j: 0,
          entities_extracted: 2,
          relationships_extracted: 1,
          cursor_before: null,
          cursor_after: "2024-02-01T00:00:00Z",
          demo_mode: true,
          warnings: [],
          errors: [],
        });
      }
      if (url.includes("/api/connectors")) {
        return mockJsonResponse({
          connectors: [
            {
              provider: "slack",
              configured: false,
              token_configured: false,
              channels_configured: [],
              last_sync_at: null,
              cursor: null,
              last_error: null,
            },
            {
              provider: "github",
              configured: true,
              token_configured: true,
              repos_configured: ["acme/infra"],
              last_sync_at: null,
              cursor: null,
              last_error: null,
            },
            {
              provider: "jira",
              configured: false,
              token_configured: false,
              projects_configured: [],
              last_sync_at: null,
              cursor: null,
              last_error: null,
            },
          ],
        });
      }
      if (url.includes("/api/settings")) {
        return mockJsonResponse({
          config: {
            app_name: "ChronoGraph API",
            app_version: "1.0.0",
            app_env: "development",
            neo4j_uri: "bolt://localhost:7687",
            neo4j_username: "neo4j",
            neo4j_password_configured: true,
            ollama_base_url: "http://localhost:11434",
            ollama_model: "llama3:instruct",
            ollama_timeout_seconds: 60,
            extraction_mode: "auto",
            synthesis_mode: "auto",
            cors_origins: ["http://localhost:3000"],
            api_auth_enabled: false,
            rate_limit_requests_per_minute: 60,
            data_dir: "/app/data",
          },
          status: {
            neo4j_available: false,
            neo4j_error: "Offline",
            demo_mode: true,
            ollama_available: true,
            active_ollama_model: "llama3:instruct",
            available_ollama_models: ["llama3:instruct"],
            ollama_error: null,
          },
        });
      }
      return mockJsonResponse({});
    });

    global.fetch = fetchMock as unknown as typeof fetch;

    render(<Home />);

    for (const navLabel of [
      "Dashboard",
      "AI Chat",
      "Knowledge Graph",
      "Timeline Explorer",
      "Source Explorer",
      "Analytics",
      "Settings",
    ]) {
      expect(screen.getAllByText(navLabel).length).toBeGreaterThan(0);
    }

    await waitFor(() => {
      expect(screen.getByText("26")).toBeInTheDocument();
      expect(screen.getByText("24")).toBeInTheDocument();
      expect(screen.getByText("42")).toBeInTheDocument();
      expect(
        screen.getByText(/Synthetic Demo Dataset Active \(26 of 26 records\)/i)
      ).toBeInTheDocument();
    });

    // AI Chat interaction
    fireEvent.click(screen.getByText("AI Chat"));
    const suggestedBtn = await screen.findByText("Why did the company migrate from AWS to GCP?");
    fireEvent.click(suggestedBtn);
    await waitFor(() => {
      expect(screen.getByText("Source Citations (1)")).toBeInTheDocument();
      expect(screen.getAllByText("slack-002").length).toBeGreaterThan(0);
    });

    // Open Original Record from citation jumps to Source Explorer
    const openRecBtn = screen.getByTitle("Open original record");
    fireEvent.click(openRecBtn);
    await waitFor(() => {
      expect(screen.getByText("Synthetic Sample")).toBeInTheDocument();
      expect(screen.getByText("github-live-1")).toBeInTheDocument();
    });

    // Clicking a source record renders its external link without re-fetching /api/sources
    const sourcesCallsBefore = fetchMock.mock.calls.filter(
      (c) => String(c[0]).endsWith("/api/sources")
    ).length;
    fireEvent.click(screen.getByText("github-live-1"));
    await waitFor(() => {
      const link = screen.getByRole("link", {
        name: /github\.com\/acme\/infra\/pull\/7/i,
      });
      expect(link).toHaveAttribute("target", "_blank");
      expect(link).toHaveAttribute("rel", "noopener noreferrer");
    });
    const sourcesCallsAfter = fetchMock.mock.calls.filter(
      (c) => String(c[0]).endsWith("/api/sources")
    ).length;
    expect(sourcesCallsAfter).toBe(sourcesCallsBefore);

    // Knowledge Graph view renders new schema entity types
    fireEvent.click(screen.getByText("Knowledge Graph"));
    await waitFor(() => {
      expect(screen.getByText("Problem")).toBeInTheDocument();
      expect(screen.getByText("Organization")).toBeInTheDocument();
    });

    // Timeline Explorer
    fireEvent.click(screen.getByText("Timeline Explorer"));
    await waitFor(() => {
      expect(screen.getAllByText("slack-001").length).toBeGreaterThan(0);
    });

    // Settings view (verifying credential masking & Enterprise SaaS Connectors UI)
    fireEvent.click(screen.getByText("Settings"));
    await waitFor(() => {
      expect(screen.getByText("•••••••• (configured)")).toBeInTheDocument();
      expect(screen.getByText("Enterprise SaaS Connectors")).toBeInTheDocument();
      expect(screen.getByText("GitHub REST API")).toBeInTheDocument();
      expect(screen.getByText("acme/infra")).toBeInTheDocument();
    });

    const testBtns = screen.getAllByRole("button", { name: "Test Auth" });
    fireEvent.click(testBtns[1]);
    await waitFor(() => {
      expect(
        screen.getByText(/Verified connection \(chronograph-sync\)/i)
      ).toBeInTheDocument();
    });

    const syncBtns = screen.getAllByRole("button", { name: "Incremental Sync" });
    fireEvent.click(syncBtns[1]);
    await waitFor(() => {
      expect(
        screen.getByText(/Synced 1 new \(0 duplicates\), extracted 2 entities & 1 relationships/i)
      ).toBeInTheDocument();
    });
  });

  it("maps Organization and Problem schema nodes in graphLayout and attaches X-API-Key + AbortSignal on SSE stream", async () => {
    const { nodes } = buildReactFlowElements(
      [
        { id: "Organization:acme", label: "Acme", type: "Organization", degree: 1 },
        { id: "Problem:latency", label: "Latency", type: "Problem", degree: 1 },
      ],
      [],
      null
    );
    expect(nodes[0].position.x).toBe(60);
    expect(nodes[1].position.x).toBe(345);

    setStoredApiKey("phase2-secret-key");
    if (typeof globalThis.TextEncoder === "undefined") {
      globalThis.TextEncoder = NodeTextEncoder as unknown as typeof TextEncoder;
    }
    if (typeof globalThis.TextDecoder === "undefined") {
      globalThis.TextDecoder = NodeTextDecoder as unknown as typeof TextDecoder;
    }
    const encoder = new globalThis.TextEncoder();
    let reads = 0;
    const fetchMock = jest.fn(async () => ({
      ok: true,
      status: 200,
      body: {
        getReader: () => ({
          read: async () => {
            reads += 1;
            if (reads === 1) {
              return {
                done: false,
                value: encoder.encode('data: {"type":"final","answer":"Verified SSE","citations":[]}\n\n'),
              };
            }
            return { done: true, value: undefined };
          },
        }),
      },
    }));
    global.fetch = fetchMock as unknown as typeof fetch;

    const controller = new AbortController();
    let finalAnswer = "";
    await streamQueryGraphRAG(
      { question: "Who proposed GCP?", as_of: "2023-07-01" },
      {
        onFinal: (data) => {
          finalAnswer = String(data.answer || "");
        },
      },
      controller.signal
    );

    expect(finalAnswer).toBe("Verified SSE");
    expect(fetchMock).toHaveBeenCalledTimes(1);
    const [, init] = fetchMock.mock.calls[0] as unknown as [string, RequestInit];
    const headers = init.headers as Record<string, string>;
    expect(headers["X-API-Key"]).toBe("phase2-secret-key");
    expect(init.signal).toBe(controller.signal);
    expect(JSON.parse(String(init.body))).toMatchObject({ as_of: "2023-07-01" });
    setStoredApiKey("");
  });

  it("synchronizes SettingsView connector extraction mode and reports updated records + target cursors", async () => {
    const fetchMock = jest.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      const url = String(input);
      if (url.includes("/api/settings")) {
        return mockJsonResponse({
          config: {
            app_name: "ChronoGraph API",
            app_version: "1.0.0",
            app_env: "development",
            neo4j_uri: "bolt://localhost:7687",
            neo4j_username: "neo4j",
            neo4j_password_configured: true,
            ollama_base_url: "http://localhost:11434",
            ollama_model: "llama3.2:3b",
            ollama_timeout_seconds: 60,
            extraction_mode: "auto",
            synthesis_mode: "auto",
            cors_origins: ["http://localhost:3000"],
            api_auth_enabled: false,
            rate_limit_requests_per_minute: 120,
            data_dir: "/app/data",
          },
          status: {
            neo4j_available: true,
            neo4j_error: null,
            demo_mode: false,
            ollama_available: true,
            active_ollama_model: "llama3.2:3b",
            available_ollama_models: ["llama3.2:3b"],
            ollama_error: null,
          },
        });
      }
      if (url.includes("/api/connectors/github/sync")) {
        const body = JSON.parse(String(init?.body || "{}"));
        expect(body.use_llm_extraction).toBe(true);
        return mockJsonResponse({
          provider: "github",
          run_id: "run-gh-2",
          records_fetched: 2,
          records_valid: 1,
          records_updated: 1,
          records_duplicates: 0,
          records_failed: 0,
          records_stored_in_neo4j: 2,
          entities_extracted: 3,
          relationships_extracted: 2,
          cursor_before: null,
          cursor_after: "2024-02-02T00:00:00Z",
          target_cursors_after: { "acme/infra": "2024-02-02T00:00:00Z", "acme/web": "2024-02-01T00:00:00Z" },
          demo_mode: false,
          warnings: [],
          errors: [],
        });
      }
      if (url.includes("/api/connectors")) {
        return mockJsonResponse({
          connectors: [
            {
              provider: "github",
              configured: true,
              token_configured: true,
              repos_configured: ["acme/infra", "acme/web"],
              last_sync_at: "2024-02-02T00:00:00Z",
              cursor: "2024-02-02T00:00:00Z",
              target_cursors: { "acme/infra": "2024-02-02T00:00:00Z", "acme/web": "2024-02-01T00:00:00Z" },
              last_error: null,
            },
          ],
        });
      }
      return mockJsonResponse({});
    });
    global.fetch = fetchMock as unknown as typeof fetch;

    render(<SettingsView />);
    await waitFor(() => {
      expect(screen.getByText(/2 tracked/i)).toBeInTheDocument();
    });

    fireEvent.click(screen.getByRole("button", { name: "Incremental Sync" }));
    await waitFor(() => {
      expect(
        screen.getByText(/Synced 1 new, 1 updated \(0 duplicates\), extracted 3 entities & 2 relationships/i)
      ).toBeInTheDocument();
    });
  });

  it("debounces GraphView search requests and passes AbortSignal cleanly", async () => {
    jest.useFakeTimers();
    try {
      const signals: AbortSignal[] = [];
      const fetchMock = jest.fn(async (_input: RequestInfo | URL, init?: RequestInit) => {
        if (init?.signal) signals.push(init.signal);
        return mockJsonResponse({
          nodes: [{ id: "Person:bob", label: "Bob", type: "Person", degree: 1 }],
          edges: [],
          graph_available: false,
          demo_mode: true,
        });
      });
      global.fetch = fetchMock as unknown as typeof fetch;

      let unmountFn!: () => void;
      await act(async () => {
        const rendered = render(<GraphView />);
        unmountFn = rendered.unmount;
      });
      await waitFor(() => {
        expect(fetchMock).toHaveBeenCalledTimes(1);
      });

      const searchInput = screen.getByPlaceholderText(/Filter nodes or evidence/i);
      fireEvent.change(searchInput, { target: { value: "G" } });
      fireEvent.change(searchInput, { target: { value: "GCP" } });

      // Debounce avoids firing intermediate requests before 250ms elapses.
      expect(fetchMock).toHaveBeenCalledTimes(1);
      await act(async () => {
        jest.advanceTimersByTime(300);
      });

      await waitFor(() => {
        expect(fetchMock).toHaveBeenCalledTimes(2);
      });
      expect(String(fetchMock.mock.calls[1][0])).toContain("search=GCP");

      unmountFn();
      expect(signals[signals.length - 1]?.aborted).toBe(true);
    } finally {
      jest.useRealTimers();
    }
  });

  it("allows entering Session X-API-Key and retrying when SettingsView receives HTTP 401", async () => {
    setStoredApiKey("");
    const fetchMock = jest.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      const url = String(input);
      const headers = (init?.headers || {}) as Record<string, string>;
      if (url.includes("/api/settings")) {
        if (headers["X-API-Key"] !== "prod-ui-secret-key") {
          return mockJsonResponse({ detail: "Invalid or missing ChronoGraph API key." }, 401);
        }
        return mockJsonResponse({
          config: {
            app_name: "ChronoGraph API",
            app_version: "1.0.0",
            app_env: "production",
            neo4j_uri: "bolt://localhost:7687",
            neo4j_username: "neo4j",
            neo4j_password_configured: true,
            ollama_base_url: "http://localhost:11434",
            ollama_model: "llama3.2:3b",
            ollama_timeout_seconds: 120,
            extraction_mode: "auto",
            synthesis_mode: "auto",
            cors_origins: ["http://localhost:3000"],
            api_auth_enabled: true,
            rate_limit_requests_per_minute: 120,
            data_dir: "/app/data",
          },
          status: {
            neo4j_available: true,
            neo4j_error: null,
            demo_mode: false,
            ollama_available: true,
            active_ollama_model: "llama3.2:3b",
            available_ollama_models: ["llama3.2:3b"],
            ollama_error: null,
          },
        });
      }
      if (url.includes("/api/connectors")) {
        return mockJsonResponse({ connectors: [] });
      }
      return mockJsonResponse({});
    });
    global.fetch = fetchMock as unknown as typeof fetch;

    render(<SettingsView />);
    await waitFor(() => {
      expect(screen.getByText(/Invalid or missing ChronoGraph API key/i)).toBeInTheDocument();
    });

    const keyInput = screen.getByLabelText(/Session X-API-Key Header/i);
    fireEvent.change(keyInput, { target: { value: "prod-ui-secret-key" } });
    fireEvent.click(screen.getByRole("button", { name: "Retry" }));

    await waitFor(() => {
      expect(screen.getByText(/Enabled \(X-API-Key required/i)).toBeInTheDocument();
    });
    setStoredApiKey("");
  });

  it("renders InvestigationsView cases, status updates, and analyst collaboration notes", async () => {
    const fetchMock = jest.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      const url = String(input);
      const method = (init?.method || "GET").toUpperCase();
      if (url.includes("/api/investigations/inv-1/notes") && method === "POST") {
        return mockJsonResponse(
          {
            note_id: "note-1",
            investigation_id: "inv-1",
            org_id: "default-org",
            workspace_id: "default-workspace",
            author_user_id: "analyst-1",
            author_type: "user",
            note_type: "finding",
            body: "Verified egress reduction metrics.",
            cited_source_ids: ["slack-001"],
            created_at: "2026-12-22T05:00:00Z",
          },
          201
        );
      }
      if (url.endsWith("/api/investigations/inv-1") && method === "GET") {
        return mockJsonResponse({
          investigation_id: "inv-1",
          org_id: "default-org",
          workspace_id: "default-workspace",
          title: "AWS to GCP Egress Forensics",
          description: "Audit decision chain",
          question: "Why migrate AWS to GCP?",
          status: "open",
          severity: "high",
          tags: ["gcp"],
          citation_count: 1,
          evidence_count: 1,
          conflict_count: 0,
          note_count: 0,
          version: 1,
          synthesis_mode: "heuristic_fallback",
          answer_snapshot: "Confirmed NAT egress spike [slack-001]",
          citations: [
            {
              source_id: "slack-001",
              source_type: "slack",
              timestamp: "2023-03-10T10:00:00Z",
              excerpt: "NAT Gateway egress exceeded budget",
              entities: ["AWS"],
              connection: "Primary driver",
            },
          ],
          evidence: [],
          subgraph: { nodes: [{ id: "Technology:gcp", label: "GCP", type: "Technology" }], edges: [] },
          conflicts: [],
          timeline_events: [
            {
              source_id: "slack-001",
              source_type: "slack",
              timestamp: "2023-03-10T10:00:00Z",
              summary: "NAT Gateway egress exceeded budget",
            },
          ],
          notes: [],
          created_at: "2026-12-22T04:00:00Z",
          updated_at: "2026-12-22T04:00:00Z",
        });
      }
      if (url.includes("/api/investigations")) {
        return mockJsonResponse({
          investigations: [
            {
              investigation_id: "inv-1",
              org_id: "default-org",
              workspace_id: "default-workspace",
              title: "AWS to GCP Egress Forensics",
              description: "Audit decision chain",
              question: "Why migrate AWS to GCP?",
              status: "open",
              severity: "high",
              tags: ["gcp"],
              citation_count: 1,
              evidence_count: 1,
              conflict_count: 0,
              note_count: 0,
              version: 1,
              synthesis_mode: "heuristic_fallback",
              created_at: "2026-12-22T04:00:00Z",
              updated_at: "2026-12-22T04:00:00Z",
            },
          ],
          total: 1,
        });
      }
      return mockJsonResponse({});
    });
    global.fetch = fetchMock as unknown as typeof fetch;

    render(<InvestigationsView />);
    await waitFor(() => {
      expect(screen.getByText("Enterprise Investigation Workspace")).toBeInTheDocument();
      expect(screen.getByText("AWS to GCP Egress Forensics")).toBeInTheDocument();
    });
    await waitFor(() => {
      expect(screen.getByText(/Confirmed NAT egress spike/i)).toBeInTheDocument();
    });

    fireEvent.click(screen.getByRole("button", { name: /Collaboration Notes/i }));
    const noteInput = screen.getByPlaceholderText(/Document finding, alternative hypothesis/i);
    fireEvent.change(noteInput, { target: { value: "Verified egress reduction metrics." } });
    fireEvent.click(screen.getByRole("button", { name: "Add Note" }));
    await waitFor(() => {
      expect(screen.getByText("Verified egress reduction metrics.")).toBeInTheDocument();
    });
  });

  it("renders EvaluationsAIView provider circuit status, quota controls, and runs GraphRAG evaluation", async () => {
    const fetchMock = jest.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      const url = String(input);
      if (url.includes("/api/ai/status")) {
        return mockJsonResponse({
          default_provider: "ollama",
          fallback_chain: ["ollama", "openai_compatible", "heuristic"],
          timeout_seconds: 60,
          max_retries: 2,
          org_id: "default-org",
          workspace_id: "default-workspace",
          providers: {
            ollama: { provider: "ollama", available: false, configured: true, ready: false, model: "llama3.2:3b" },
          },
          circuit_breakers: {
            ollama: { state: "closed", failure_count: 0, failure_threshold: 3, recovery_timeout_seconds: 30 },
          },
          quota: {
            org_id: "default-org",
            workspace_id: "default-workspace",
            daily_request_limit: 1000,
            daily_token_limit: 500000,
            monthly_token_limit: 10000000,
            allowed_providers: ["ollama", "openai_compatible", "heuristic"],
            default_provider: "ollama",
            enforce_hard_limit: true,
          },
          usage: {
            org_id: "default-org",
            workspace_id: "default-workspace",
            today: { requests: 4, tokens: 120, request_limit: 1000, token_limit: 500000, remaining_requests: 996, remaining_tokens: 499880 },
            month: { tokens: 120, token_limit: 10000000, remaining_tokens: 9999880 },
            totals: { sampled_events: 4, prompt_tokens: 80, completion_tokens: 40, total_tokens: 120, avg_latency_ms: 42.5, fallbacks: 0, estimated_cost_usd: 0, by_status: {}, by_provider: {} },
          },
        });
      }
      if (url.includes("/api/ai/usage")) {
        return mockJsonResponse({ events: [] });
      }
      if (url.includes("/api/evaluations/datasets")) {
        return mockJsonResponse({
          datasets: [
            {
              dataset_name: "chronograph_core_forensics_v1",
              dataset_version: "1.0.0",
              description: "Core benchmark",
              case_count: 12,
              record_count: 7,
              uses_sample_corpus: false,
            },
          ],
          total: 1,
        });
      }
      if (url.includes("/api/evaluations/run") && init?.method === "POST") {
        return mockJsonResponse({
          eval_run_id: "eval-ui-1",
          dataset_name: "chronograph_core_forensics_v1",
          dataset_version: "1.0.0",
          retrieval_mode: "hybrid",
          synthesis_mode: "heuristic",
          case_count: 12,
          passed_count: 12,
          metrics: {
            case_count: 12,
            passed_count: 12,
            pass_rate: 1.0,
            mean_precision: 0.57,
            mean_recall: 1.0,
            mean_mrr: 0.79,
            temporal_accuracy: 1.0,
            citation_precision: 1.0,
            mean_faithfulness: 1.0,
            hallucination_resistance: 1.0,
            mean_latency_ms: 55.0,
            p50_latency_ms: 55.0,
            p95_latency_ms: 78.0,
          },
          results: [],
          duration_ms: 600,
          created_at: "2026-12-22T05:00:00Z",
        });
      }
      if (url.includes("/api/evaluations")) {
        return mockJsonResponse({ runs: [], total: 0 });
      }
      return mockJsonResponse({});
    });
    global.fetch = fetchMock as unknown as typeof fetch;

    render(<EvaluationsAIView />);
    await waitFor(() => {
      expect(screen.getByText(/AI Gateway, Quotas & GraphRAG Evaluation/i)).toBeInTheDocument();
      expect(screen.getByText("42.5 ms")).toBeInTheDocument();
    });

    fireEvent.click(screen.getByRole("button", { name: "Run Evaluation" }));
    await waitFor(() => {
      expect(screen.getByText(/Evaluation eval-ui-1 completed: 12\/12 passed/i)).toBeInTheDocument();
      expect(screen.getByText("78 ms")).toBeInTheDocument();
    });
  });
});

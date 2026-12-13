import { describe, it, expect } from "vitest";
import { render, screen } from "@testing-library/react";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { formatJsonLossless } from "@/bindings";
import { useAppStore } from "@/stores/appStore";
import App from "@/App";

describe("Kafka UI Desktop Frontend", () => {
  it("preserves 64-bit integers in JSON payloads using lossless-json", () => {
    const raw = '{"orderId":9007199254740993,"amount":42}';
    const pretty = formatJsonLossless(raw);
    expect(pretty).toContain("9007199254740993");
  });

  it("manages multi-tab state cleanly in Zustand store", () => {
    const store = useAppStore.getState();
    store.openTab({
      clusterId: "c1",
      clusterName: "prod-eu",
      environment: "prod",
      kind: "topics",
      title: "Topics",
    });
    const afterOpen = useAppStore.getState();
    expect(afterOpen.tabs.length).toBe(1);
    expect(afterOpen.activeClusterId).toBe("c1");

    afterOpen.closeTab(afterOpen.tabs[0].id);
    expect(useAppStore.getState().tabs.length).toBe(0);
  });

  it("renders welcome desktop shell without crashing when outside Tauri", () => {
    const qc = new QueryClient({ defaultOptions: { queries: { retry: false } } });
    render(
      <QueryClientProvider client={qc}>
        <App />
      </QueryClientProvider>
    );
    expect(screen.getByText("Kafka UI Desktop")).toBeInTheDocument();
  });
});

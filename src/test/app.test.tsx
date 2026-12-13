import { describe, it, expect, beforeEach } from "vitest";
import { fireEvent, render, screen } from "@testing-library/react";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { formatJsonLossless } from "@/bindings";
import { useAppStore } from "@/stores/appStore";
import { TabBar } from "@/components/layout/TabBar";
import App from "@/App";

describe("Kafka UI Desktop Frontend", () => {
  beforeEach(() => {
    useAppStore.setState({
      tabs: [],
      activeTabId: null,
      activeClusterId: null,
      locale: "en",
      toast: null,
    });
  });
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

  it("supports batch tab close actions in Zustand store", () => {
    const store = useAppStore.getState();
    store.openTab({
      clusterId: "c1",
      clusterName: "prod-eu",
      environment: "prod",
      kind: "overview",
      title: "Overview",
    });
    store.openTab({
      clusterId: "c1",
      clusterName: "prod-eu",
      environment: "prod",
      kind: "topics",
      title: "Topics",
    });
    store.openTab({
      clusterId: "c2",
      clusterName: "dev-us",
      environment: "dev",
      kind: "brokers",
      title: "Brokers",
    });
    store.openTab({
      clusterId: "c2",
      clusterName: "dev-us",
      environment: "dev",
      kind: "schemas",
      title: "Schema Registry",
    });

    const initialTabs = useAppStore.getState().tabs;
    expect(initialTabs.length).toBe(4);

    // Close tabs to the left of index 1 ("Topics") -> removes "Overview"
    useAppStore.getState().closeTabsToLeft(initialTabs[1].id);
    expect(useAppStore.getState().tabs.map((tb) => tb.title)).toEqual([
      "Topics",
      "Brokers",
      "Schema Registry",
    ]);

    // Close tabs to the right of "Brokers" -> removes "Schema Registry" and falls back activeTabId
    const brokersTab = useAppStore.getState().tabs[1];
    useAppStore.getState().closeTabsToRight(brokersTab.id);
    expect(useAppStore.getState().tabs.map((tb) => tb.title)).toEqual(["Topics", "Brokers"]);
    expect(useAppStore.getState().activeTabId).toBe(brokersTab.id);

    // Close all tabs belonging to cluster c2 -> keeps only c1 ("Topics")
    useAppStore.getState().closeClusterTabs("c2");
    expect(useAppStore.getState().tabs.map((tb) => tb.title)).toEqual(["Topics"]);
    expect(useAppStore.getState().activeClusterId).toBe("c1");

    // Re-open another tab and verify closeOtherTabs & closeAllTabs
    useAppStore.getState().openTab({
      clusterId: "c1",
      clusterName: "prod-eu",
      environment: "prod",
      kind: "brokers",
      title: "Brokers",
    });
    const firstTab = useAppStore.getState().tabs[0];
    useAppStore.getState().closeOtherTabs(firstTab.id);
    expect(useAppStore.getState().tabs.map((tb) => tb.id)).toEqual([firstTab.id]);

    useAppStore.getState().closeAllTabs();
    expect(useAppStore.getState().tabs.length).toBe(0);
    expect(useAppStore.getState().activeTabId).toBeNull();
  });

  it("opens tab context menu on right-click and executes close actions", () => {
    const store = useAppStore.getState();
    store.openTab({
      clusterId: "c1",
      clusterName: "local",
      environment: "local",
      kind: "overview",
      title: "Overview",
    });
    store.openTab({
      clusterId: "c1",
      clusterName: "local",
      environment: "local",
      kind: "topics",
      title: "Topics",
    });
    store.openTab({
      clusterId: "c1",
      clusterName: "local",
      environment: "local",
      kind: "brokers",
      title: "Brokers",
    });

    render(<TabBar />);

    const overviewTab = screen.getByRole("tab", { name: /Overview/i });
    fireEvent.contextMenu(overviewTab, { clientX: 120, clientY: 24 });

    expect(screen.getByRole("menu")).toBeInTheDocument();
    expect(screen.getByRole("menuitem", { name: "Close Tabs to the Left" })).toBeDisabled();
    expect(screen.getByRole("menuitem", { name: "Close Tabs to the Right" })).toBeEnabled();

    fireEvent.click(screen.getByRole("menuitem", { name: "Close Other Tabs" }));
    expect(screen.queryByRole("menu")).not.toBeInTheDocument();
    expect(useAppStore.getState().tabs.map((tb) => tb.title)).toEqual(["Overview"]);
  });
});

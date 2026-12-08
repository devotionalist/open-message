import { useCallback, useEffect, useMemo, useState } from "react";
import { fetchTopology, type TopoNode, type Topology } from "./api";
import { TopologyGraph } from "./TopologyGraph";

export function TopologyPage() {
  const [topo, setTopo] = useState<Topology | null>(null);
  const [err, setErr] = useState<string>("");
  const [loading, setLoading] = useState(false);
  const [selectedId, setSelectedId] = useState<string | null>(null);

  const load = useCallback(async () => {
    setLoading(true);
    setErr("");
    try {
      setTopo(await fetchTopology());
    } catch (e) {
      setErr(String(e));
    } finally {
      setLoading(false);
    }
  }, []);

  useEffect(() => {
    void load();
    const t = setInterval(() => void load(), 5000);
    return () => clearInterval(t);
  }, [load]);

  const selected: TopoNode | null = useMemo(() => {
    if (!topo || !selectedId) return null;
    return topo.nodes.find((n) => n.id === selectedId) ?? null;
  }, [topo, selectedId]);

  return (
    <div>
      <div className="panel" style={{ display: "flex", gap: "1rem", alignItems: "center" }}>
        <div>
          <h2 style={{ margin: 0 }}>集群拓扑</h2>
          <p className="muted" style={{ margin: "0.25rem 0 0" }}>
            可拖拽拓扑图（React Flow）：拖节点 / 拖动画布 / 滚轮缩放。Broker 来自 Meta
            NodeStore；Proxy / Bookie / Oxia 为 env 装饰。点击节点查看详情。
          </p>
        </div>
        <button
          className="secondary"
          onClick={() => void load()}
          disabled={loading}
          style={{ marginLeft: "auto" }}
        >
          {loading ? "刷新中…" : "立即刷新"}
        </button>
      </div>
      {err && <p className="error">{err}</p>}

      <div className="panel topo-panel">
        {topo ? (
          <TopologyGraph
            nodes={topo.nodes}
            edges={topo.edges}
            selectedId={selectedId}
            onSelect={setSelectedId}
          />
        ) : (
          !err && <p className="muted">加载中…</p>
        )}
      </div>

      {selected && (
        <div className="panel">
          <h2>
            节点详情 <span className="badge gap">{selected.kind}</span>
          </h2>
          <div className="topo-detail">
            <div>
              <span className="muted">id</span>
              <div>{selected.id}</div>
            </div>
            <div>
              <span className="muted">label</span>
              <div>{selected.label}</div>
            </div>
            <div>
              <span className="muted">status</span>
              <div>{selected.status ?? "—"}</div>
            </div>
            <div>
              <span className="muted">health</span>
              <div>
                {selected.healthOk === true
                  ? "ok"
                  : selected.healthOk === false
                    ? "fail"
                    : "—"}
              </div>
            </div>
            <div>
              <span className="muted">addr</span>
              <div>{selected.addr ?? "—"}</div>
            </div>
            <div>
              <span className="muted">admin</span>
              <div>{selected.adminBase ?? "—"}</div>
            </div>
            <div>
              <span className="muted">source</span>
              <div>{selected.source}</div>
            </div>
          </div>
          {selected.stats && (
            <>
              <h2 style={{ marginTop: "1rem" }}>stats</h2>
              <pre className="pre">{JSON.stringify(selected.stats, null, 2)}</pre>
            </>
          )}
        </div>
      )}

      {topo && (
        <p className="muted">
          nodes={topo.nodes.length} edges={topo.edges.length} generatedAt=
          {topo.generatedAtUnixMs}
        </p>
      )}
    </div>
  );
}

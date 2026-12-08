import {
  Background,
  Controls,
  Handle,
  MarkerType,
  MiniMap,
  Position,
  ReactFlow,
  ReactFlowProvider,
  useEdgesState,
  useNodesState,
  useReactFlow,
  type Edge,
  type Node,
  type NodeProps,
} from "@xyflow/react";
import { useEffect, useRef } from "react";
import type { TopoEdge, TopoNode } from "./api";
import "@xyflow/react/dist/style.css";

const LAYER_ORDER = ["proxy", "broker", "meta", "bookie"] as const;
/** Horizontal distance between node origins (node ~200px wide). */
const H_GAP = 300;
/** Vertical distance between layer origins (node ~110px tall). */
const V_GAP = 200;
const PAD_X = 80;
const PAD_Y = 80;

export type ClusterNodeData = {
  topo: TopoNode;
  kindClass: string;
  statusClass: string;
  statusLabel: string;
  accent: string;
};

type ClusterNodeType = Node<ClusterNodeData, "cluster">;

const KIND_COLOR: Record<string, string> = {
  proxy: "#5b8def",
  broker: "#3ecf8e",
  meta: "#c084fc",
  bookie: "#e6a23c",
};

const EDGE_STYLE: Record<string, { stroke: string; strokeDasharray?: string }> = {
  forwards: { stroke: "#5b8def" },
  stores: { stroke: "#e6a23c" },
  meta: { stroke: "#c084fc", strokeDasharray: "6 4" },
};

function kindColor(kind: string): string {
  return KIND_COLOR[kind] ?? "#8b9bb0";
}

function statusClass(n: TopoNode): string {
  if (n.kind !== "broker") return "idle";
  if (n.healthOk === false) return "bad";
  if (n.status === "Serving") return "ok";
  if (n.status === "Draining") return "warn";
  if (n.status === "Stopped") return "bad";
  return "warn";
}

function statusLabel(n: TopoNode): string {
  if (n.kind === "broker") {
    if (n.healthOk === false) return "unhealthy";
    return n.status || "unknown";
  }
  return n.source;
}

function ClusterNode({ data, selected }: NodeProps<ClusterNodeType>) {
  const n = data.topo;
  return (
    <div
      className={`rf-cluster-node kind-${data.kindClass} status-${data.statusClass} ${selected ? "selected" : ""}`}
      style={{ ["--node-accent" as string]: data.accent }}
    >
      <Handle type="target" position={Position.Top} className="rf-handle" />
      <div className="rf-cluster-kind">
        <span className="rf-kind-pill">{n.kind}</span>
        <span className={`rf-status-dot status-${data.statusClass}`} title={data.statusLabel} />
      </div>
      <div className="rf-cluster-title">{n.label}</div>
      <div className="rf-cluster-sub">{data.statusLabel}</div>
      {n.addr ? <div className="rf-cluster-addr">{n.addr}</div> : null}
      <Handle type="source" position={Position.Bottom} className="rf-handle" />
    </div>
  );
}

const nodeTypes = { cluster: ClusterNode };

/** Layered grid: skip empty kinds so rows don't collapse onto each other. */
function initialPositions(nodes: TopoNode[]): Map<string, { x: number; y: number }> {
  const map = new Map<string, { x: number; y: number }>();
  const rows = LAYER_ORDER.map((kind) => nodes.filter((n) => n.kind === kind)).filter(
    (row) => row.length > 0,
  );
  const maxCount = Math.max(1, ...rows.map((r) => r.length));
  const rowSpan = (maxCount - 1) * H_GAP;

  rows.forEach((row, ri) => {
    const span = (row.length - 1) * H_GAP;
    const startX = PAD_X + (rowSpan - span) / 2;
    const y = PAD_Y + ri * V_GAP;
    row.forEach((n, ci) => {
      map.set(n.id, { x: startX + ci * H_GAP, y });
    });
  });

  const leftover = nodes.filter((n) => !map.has(n.id));
  leftover.forEach((n, i) => {
    map.set(n.id, {
      x: PAD_X + i * H_GAP,
      y: PAD_Y + rows.length * V_GAP,
    });
  });
  return map;
}

function nodeSetKey(nodes: TopoNode[]): string {
  return nodes
    .map((n) => n.id)
    .sort()
    .join("|");
}

function toFlowNodes(
  nodes: TopoNode[],
  positions: Map<string, { x: number; y: number }>,
  selectedId: string | null,
): ClusterNodeType[] {
  const fallback = initialPositions(nodes);
  return nodes.map((n) => {
    const pos = positions.get(n.id) ?? fallback.get(n.id) ?? { x: 0, y: 0 };
    return {
      id: n.id,
      type: "cluster" as const,
      position: pos,
      selected: selectedId === n.id,
      draggable: true,
      data: {
        topo: n,
        kindClass: n.kind,
        statusClass: statusClass(n),
        statusLabel: statusLabel(n),
        accent: kindColor(n.kind),
      },
    };
  });
}

function toFlowEdges(edges: TopoEdge[]): Edge[] {
  return edges.map((e, i) => {
    const style = EDGE_STYLE[e.relation] ?? { stroke: "#8b9bb0" };
    return {
      id: `${e.from}->${e.to}-${i}`,
      source: e.from,
      target: e.to,
      label: e.relation,
      type: "smoothstep",
      animated: true,
      markerEnd: {
        type: MarkerType.ArrowClosed,
        width: 16,
        height: 16,
        color: style.stroke,
      },
      style: {
        stroke: style.stroke,
        strokeWidth: 2,
        strokeDasharray: style.strokeDasharray,
      },
      labelStyle: { fill: style.stroke, fontSize: 11, fontWeight: 600 },
      labelBgStyle: { fill: "#121820", fillOpacity: 0.95 },
      labelBgPadding: [4, 6] as [number, number],
      labelBgBorderRadius: 4,
    };
  });
}

type Props = {
  nodes: TopoNode[];
  edges: TopoEdge[];
  selectedId: string | null;
  onSelect: (id: string | null) => void;
};

function TopologyFlowInner({ nodes, edges, selectedId, onSelect }: Props) {
  const posRef = useRef<Map<string, { x: number; y: number }>>(new Map());
  const setKeyRef = useRef<string>("");
  const { fitView } = useReactFlow();
  const [rfNodes, setRfNodes, onNodesChange] = useNodesState<ClusterNodeType>([]);
  const [rfEdges, setRfEdges, onEdgesChange] = useEdgesState<Edge>([]);

  useEffect(() => {
    const key = nodeSetKey(nodes);
    const layout = initialPositions(nodes);
    const membershipChanged = key !== setKeyRef.current;
    // New membership → full re-layout so defaults never stay piled.
    if (membershipChanged) {
      posRef.current = layout;
      setKeyRef.current = key;
    } else {
      const known = posRef.current;
      for (const n of nodes) {
        if (!known.has(n.id)) {
          known.set(n.id, layout.get(n.id) ?? { x: PAD_X, y: PAD_Y });
        }
      }
      for (const id of [...known.keys()]) {
        if (!nodes.some((n) => n.id === id)) known.delete(id);
      }
    }
    setRfNodes(toFlowNodes(nodes, posRef.current, selectedId));
    setRfEdges(toFlowEdges(edges));
    if (membershipChanged && nodes.length > 0) {
      const t = window.setTimeout(() => {
        void fitView({ padding: 0.3, duration: 220, minZoom: 0.35, maxZoom: 1.15 });
      }, 40);
      return () => window.clearTimeout(t);
    }
    return undefined;
  }, [nodes, edges, selectedId, setRfNodes, setRfEdges, fitView]);

  return (
    <div className="topo-flow">
      <ReactFlow
        nodes={rfNodes}
        edges={rfEdges}
        onNodesChange={(changes) => {
          onNodesChange(changes);
          for (const ch of changes) {
            if (ch.type === "position" && ch.position && ch.id) {
              posRef.current.set(ch.id, {
                x: ch.position.x,
                y: ch.position.y,
              });
            }
          }
        }}
        onEdgesChange={onEdgesChange}
        nodeTypes={nodeTypes}
        minZoom={0.25}
        maxZoom={1.8}
        nodesDraggable
        nodesConnectable={false}
        elementsSelectable
        panOnDrag
        zoomOnScroll
        onNodeClick={(_, node) => onSelect(node.id)}
        onPaneClick={() => onSelect(null)}
        proOptions={{ hideAttribution: true }}
      >
        <Background gap={18} size={1} color="#2c3847" />
        <Controls showInteractive={false} />
        <MiniMap
          pannable
          zoomable
          nodeColor={(n) => {
            const d = n.data as ClusterNodeData | undefined;
            return d?.accent ?? "#8b9bb0";
          }}
          maskColor="rgba(15,20,25,0.7)"
        />
      </ReactFlow>
      <div className="topo-legend" aria-hidden>
        <span>
          <i className="lg-swatch kind-proxy" />
          proxy
        </span>
        <span>
          <i className="lg-swatch kind-broker" />
          broker
        </span>
        <span>
          <i className="lg-swatch kind-meta" />
          meta
        </span>
        <span>
          <i className="lg-swatch kind-bookie" />
          bookie
        </span>
        <span className="lg-sep" />
        <span>
          <i className="lg-line forwards" />
          forwards
        </span>
        <span>
          <i className="lg-line stores" />
          stores
        </span>
        <span>
          <i className="lg-line meta" />
          meta
        </span>
      </div>
    </div>
  );
}

export function TopologyGraph(props: Props) {
  if (props.nodes.length === 0) {
    return (
      <div className="topo-empty muted">
        暂无拓扑节点（Broker 未注册到 Meta，或 Meta 不可达）
      </div>
    );
  }
  return (
    <ReactFlowProvider>
      <TopologyFlowInner {...props} />
    </ReactFlowProvider>
  );
}

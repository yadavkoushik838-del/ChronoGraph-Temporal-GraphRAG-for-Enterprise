import type { Edge, Node } from "@xyflow/react";
import type { GraphEdgeDTO, GraphNodeDTO } from "./types";

const TYPE_COLUMN: Record<string, number> = {
  Person: 0,
  Team: 0,
  Organization: 0,
  Decision: 1,
  Event: 1,
  Problem: 1,
  Project: 2,
  Technology: 3,
  Date: 4,
};

export function buildReactFlowElements(
  rawNodes: GraphNodeDTO[],
  rawEdges: GraphEdgeDTO[],
  selectedNodeId: string | null,
  highlightNodeIds: Set<string> = new Set()
): { nodes: Node[]; edges: Edge[] } {
  // Group nodes into clean layered columns by semantic type, sorted by degree descending
  const columns: Record<number, GraphNodeDTO[]> = { 0: [], 1: [], 2: [], 3: [], 4: [] };
  for (const node of rawNodes) {
    const col = TYPE_COLUMN[node.type] ?? 2;
    columns[col].push(node);
  }

  Object.values(columns).forEach((list) =>
    list.sort((a, b) => (b.degree || 0) - (a.degree || 0))
  );

  const colSpacing = 285;
  const rowSpacing = 98;
  const nodes: Node[] = [];

  for (const [colKey, list] of Object.entries(columns)) {
    const colIdx = Number(colKey);
    const totalHeight = list.length * rowSpacing;
    const startY = Math.max(40, 320 - totalHeight / 2);

    list.forEach((node, rowIdx) => {
      const jitterX = (rowIdx % 2) * 28;
      nodes.push({
        id: node.id,
        type: "entityNode",
        position: {
          x: 60 + colIdx * colSpacing + jitterX,
          y: startY + rowIdx * rowSpacing,
        },
        data: {
          label: node.label,
          entityType: node.type,
          degree: node.degree ?? 0,
          sourceCount: Number(node.properties?.source_count ?? 0),
          highlighted: Boolean(node.highlighted || highlightNodeIds.has(node.id)),
          selected: node.id === selectedNodeId,
        },
      });
    });
  }

  const edges: Edge[] = rawEdges.map((e) => {
    const isHighlighted = Boolean(
      e.highlighted ||
        (selectedNodeId && (e.source === selectedNodeId || e.target === selectedNodeId)) ||
        (highlightNodeIds.has(e.source) && highlightNodeIds.has(e.target))
    );
    const shortDate = e.timestamp ? e.timestamp.slice(0, 10) : "";
    return {
      id: e.id,
      source: e.source,
      target: e.target,
      label: shortDate ? `${e.relation} (${shortDate})` : e.relation,
      animated: isHighlighted,
      style: {
        stroke: isHighlighted ? "#38bdf8" : "#334d80",
        strokeWidth: isHighlighted ? 2.2 : 1.3,
        opacity: isHighlighted ? 1 : 0.72,
      },
      labelStyle: {
        fill: isHighlighted ? "#e0f2fe" : "#94a3b8",
        fontSize: 10,
        fontWeight: isHighlighted ? 600 : 500,
      },
      labelBgStyle: {
        fill: "#0a1224",
        fillOpacity: 0.9,
      },
      labelBgPadding: [5, 3],
      labelBgBorderRadius: 4,
      data: {
        relation: e.relation,
        timestamp: e.timestamp,
        source_id: e.source_id,
        evidence: e.evidence,
      },
    };
  });

  return { nodes, edges };
}

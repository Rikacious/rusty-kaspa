#!/usr/bin/env python3

import argparse
import json


def node_style(block):
    color = block.get("color", "Unknown")

    if block.get("is_withheld"):
        return 'fillcolor="purple", fontcolor="white"'

    if block.get("is_hourglass"):
        return 'fillcolor="gold", fontcolor="black"'

    if color == "Blue":
        return 'fillcolor="dodgerblue", fontcolor="white"'

    if color == "Red":
        return 'fillcolor="tomato", fontcolor="white"'

    return 'fillcolor="gray", fontcolor="white"'


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("json_path", help="dag_frames_real.json")
    parser.add_argument("--output", default="dag_graphviz.dot")
    parser.add_argument("--selected-only", action="store_true")
    parser.add_argument("--hide-labels", action="store_true")
    parser.add_argument("--max-blocks", type=int, default=None)
    args = parser.parse_args()

    with open(args.json_path, "r") as f:
        frames = json.load(f)

    frame = frames[0]
    blocks = frame["blocks"]
    edges = frame["edges"]
    metrics = frame["metrics"]
    classification = frame["classification"]

    if args.max_blocks is not None:
        allowed_ids = set(b["block_id"] for b in blocks[: args.max_blocks])
        blocks = [b for b in blocks if b["block_id"] in allowed_ids]
        edges = [
            e for e in edges
            if e["from_parent"] in allowed_ids and e["to_child"] in allowed_ids
        ]

    if args.selected_only:
        edges = [e for e in edges if e.get("selected_parent_edge")]

    with open(args.output, "w") as out:
        out.write("digraph DAG {\n")
        out.write("  graph [\n")
        out.write("    rankdir=LR,\n")
        out.write("    bgcolor=\"#0b0f0d\",\n")
        out.write("    splines=true,\n")
        out.write("    overlap=false,\n")
        out.write("    nodesep=0.20,\n")
        out.write("    ranksep=0.35,\n")
        out.write("    outputorder=edgesfirst\n")
        out.write("  ];\n")

        out.write("  node [\n")
        out.write("    shape=circle,\n")
        out.write("    style=filled,\n")
        out.write("    width=0.18,\n")
        out.write("    height=0.18,\n")
        out.write("    fixedsize=true,\n")
        out.write("    fontsize=6,\n")
        out.write("    penwidth=0.4,\n")
        out.write("    color=\"white\"\n")
        out.write("  ];\n")

        out.write("  edge [\n")
        out.write("    color=\"#cccccc44\",\n")
        out.write("    arrowsize=0.25,\n")
        out.write("    penwidth=0.4\n")
        out.write("  ];\n\n")

        title = (
            f"region={classification['region']} | "
            f"blocks={metrics['total_blocks']} | "
            f"blue_ratio={metrics['blue_ratio']:.3f} | "
            f"red_ratio={metrics['red_ratio']:.3f} | "
            f"dag_width={metrics['dag_width']} | "
            f"avg_anticone={metrics['avg_anticone_size']:.2f}"
        )

        out.write(f'  labelloc="t";\n')
        out.write(f'  label="{title}";\n')
        out.write(f'  fontcolor="white";\n')
        out.write(f'  fontsize=18;\n\n')

        for block in blocks:
            block_id = block["block_id"]

            if args.hide_labels:
                label = ""
            else:
                label = str(block_id)

            style = node_style(block)

            out.write(
                f'  "{block_id}" [label="{label}", {style}];\n'
            )

        out.write("\n")

        for edge in edges:
            parent = edge["from_parent"]
            child = edge["to_child"]

            if edge.get("selected_parent_edge"):
                edge_style = 'color="#ffffffaa", penwidth=0.8'
            else:
                edge_style = 'color="#aaaaaa22", penwidth=0.3'

            if edge.get("withheld_edge"):
                edge_style += ', style=dashed, color="purple"'

            out.write(f'  "{parent}" -> "{child}" [{edge_style}];\n')

        out.write("}\n")

    print(f"Wrote {args.output}")


if __name__ == "__main__":
    main()

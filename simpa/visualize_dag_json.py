#!/usr/bin/env python3

import argparse
import json

REGION_COLORS = {
    "stable": "#0b2e13",
    "degraded": "#3a2f00",
    "collapse": "#3b0a0a",
    "unknown": "#0a0a0a",
}

REGION_TEXT_COLORS = {
    "stable": "#1b5e20",
    "degraded": "#e65100",
    "collapse": "#b71c1c",
    "unknown": "#424242",
}


def load_region_for_frame(regions_json_path, frame_index):
    """Return region annotation for the requested visualizer frame."""
    if not regions_json_path:
        return None

    with open(regions_json_path, "r") as f:
        data = json.load(f)

    if isinstance(data, dict):
        for key in ("frames", "annotations", "regions"):
            if key in data and isinstance(data[key], list):
                data = data[key]
                break

    if not isinstance(data, list) or not data:
        return None

    for item in data:
        if not isinstance(item, dict):
            continue
        try:
            if int(item.get("frame_index", -1)) == int(frame_index):
                return item
        except Exception:
            pass

    if 0 <= frame_index < len(data) and isinstance(data[frame_index], dict):
        return data[frame_index]

    candidates = []
    for item in data:
        if not isinstance(item, dict):
            continue
        try:
            candidates.append((int(item.get("frame_index", -1)), item))
        except Exception:
            pass

    candidates = [x for x in candidates if x[0] <= frame_index]
    if candidates:
        return sorted(candidates, key=lambda x: x[0])[-1][1]

    return None

from collections import defaultdict

import matplotlib.pyplot as plt


def node_color(block):
    if block.get("is_withheld"):
        return "purple"
    if block.get("is_hourglass"):
        return "gold"
    if block.get("color") == "Blue":
        return "dodgerblue"
    if block.get("color") == "Red":
        return "tomato"
    return "gray"


def build_layout(blocks, edges):
    by_id = {b["block_id"]: b for b in blocks}

    sorted_blocks = sorted(
        blocks,
        key=lambda b: (
            b.get("blue_score", 0),
            b.get("timestamp", 0),
            b.get("block_id", 0),
        ),
    )

    children_by_selected_parent = defaultdict(list)
    for b in blocks:
        sp = b.get("selected_parent")
        if sp is not None:
            children_by_selected_parent[sp].append(b["block_id"])

    lane_by_id = {}
    used_lanes_by_x = defaultdict(set)

    def reserve_lane(x_key, preferred):
        used = used_lanes_by_x[x_key]

        preferred = int(round(preferred))

        if preferred not in used:
            used.add(preferred)
            return preferred

        for offset in range(1, 10_000):
            up = preferred - offset
            down = preferred + offset

            if up not in used:
                used.add(up)
                return up

            if down not in used:
                used.add(down)
                return down

        used.add(preferred)
        return preferred

    for block in sorted_blocks:
        block_id = block["block_id"]
        blue_score = block.get("blue_score", 0)

        preferred_lane = 0

        selected_parent = block.get("selected_parent")
        if selected_parent in lane_by_id:
            preferred_lane = lane_by_id[selected_parent]
        else:
            parent_lanes = [
                lane_by_id[p]
                for p in block.get("parents", [])
                if p in lane_by_id
            ]
            if parent_lanes:
                preferred_lane = sum(parent_lanes) / len(parent_lanes)

        siblings = children_by_selected_parent.get(selected_parent, [])
        if len(siblings) > 1 and block_id in siblings:
            sibling_index = siblings.index(block_id)
            preferred_lane += sibling_index - (len(siblings) - 1) / 2

        if block.get("color") == "Red":
            preferred_lane += 10

        if block.get("is_withheld"):
            preferred_lane -= 10

        lane = reserve_lane(blue_score, preferred_lane)
        lane_by_id[block_id] = lane

    positions = {}

    min_blue = min(b.get("blue_score", 0) for b in blocks)
    max_blue = max(b.get("blue_score", 0) for b in blocks)

    if max_blue == min_blue:
        for i, block in enumerate(sorted_blocks):
            positions[block["block_id"]] = (i, lane_by_id[block["block_id"]])
    else:
        for block in blocks:
            positions[block["block_id"]] = (
                block.get("blue_score", 0),
                lane_by_id[block["block_id"]],
            )

    return positions


def plot_dag(json_path, output_path, frame_index=0, selected_only=True, max_edges=None, regions_json_path=None):
    with open(json_path, "r") as f:
        frames = json.load(f)

    frame = frames[frame_index]
    region_info = load_region_for_frame(regions_json_path, frame_index)
    region = "unknown"
    region_reason = ""
    if region_info:
        region = str(region_info.get("region", "unknown")).lower()
        region_reason = str(region_info.get("region_reason", region_info.get("reason", "")))
    blocks = frame["blocks"]
    edges = frame["edges"]

    by_id = {b["block_id"]: b for b in blocks}
    positions = build_layout(blocks, edges)

    if selected_only:
        edges_to_draw = [e for e in edges if e.get("selected_parent_edge")]
    else:
        edges_to_draw = edges

    if max_edges is not None:
        edges_to_draw = edges_to_draw[:max_edges]

    fig, ax = plt.subplots(figsize=(22, 12))

    for edge in edges_to_draw:
        parent = edge["from_parent"]
        child = edge["to_child"]

        if parent not in positions or child not in positions:
            continue

        x1, y1 = positions[parent]
        x2, y2 = positions[child]

        linewidth = 0.5 if edge.get("selected_parent_edge") else 0.2
        alpha = 0.35 if edge.get("selected_parent_edge") else 0.08
        linestyle = "--" if edge.get("withheld_edge") else "-"

        ax.plot(
            [x1, x2],
            [y1, y2],
            linewidth=linewidth,
            alpha=alpha,
            linestyle=linestyle,
        )

    xs = [positions[b["block_id"]][0] for b in blocks]
    ys = [positions[b["block_id"]][1] for b in blocks]
    colors = [node_color(b) for b in blocks]

    ax.scatter(
        xs,
        ys,
        s=10,
        c=colors,
        edgecolors="white",
        linewidths=0.2,
        zorder=3,
    )

    region = frame["classification"]["region"]
    metrics = frame["metrics"]

    title = (
        f"DAG topology from {json_path}\n"
        f"region={region}, "
        f"blocks={metrics['total_blocks']}, "
        f"blue_ratio={metrics['blue_ratio']:.3f}, "
        f"red_ratio={metrics['red_ratio']:.3f}, "
        f"dag_width={metrics['dag_width']}, "
        f"avg_anticone={metrics['avg_anticone_size']:.2f}"
    )

    ax.set_title(title)
    ax.set_xlabel("Blue score / topological progress")
    ax.set_ylabel("Branch lane")
    ax.grid(True, linewidth=0.2, alpha=0.25)

    ax.margins(0.03)

    plt.tight_layout()
    # Region overlay background.
    bg = REGION_COLORS.get(region, REGION_COLORS["unknown"])
    fg = REGION_TEXT_COLORS.get(region, REGION_TEXT_COLORS["unknown"])
    fig = plt.gcf()
    ax = plt.gca()
    fig.patch.set_facecolor(bg)
    ax.set_facecolor(bg)

    if regions_json_path:
        label = f"Region: {region.upper()}"
        if region_reason:
            label += f" — {region_reason}"
        ax.text(
            0.01,
            0.99,
            label,
            transform=ax.transAxes,
            ha="left",
            va="top",
            fontsize=11,
            fontweight="bold",
            color=fg,
            bbox=dict(boxstyle="round,pad=0.35", facecolor="#111111", edgecolor=fg, alpha=0.88),
        )

    # Dark theme styling
    ax.tick_params(colors="white")
    ax.xaxis.label.set_color("white")
    ax.yaxis.label.set_color("white")
    ax.title.set_color("white")
    if getattr(fig, "_suptitle", None) is not None:
        fig._suptitle.set_color("white")
    for t in fig.texts:
        t.set_color("white")
    for spine in ax.spines.values():
        spine.set_color("#888888")
    ax.grid(color="#333333", alpha=0.25)

    plt.savefig(output_path, dpi=220, facecolor=fig.get_facecolor())
    print(f"Wrote {output_path}")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("json_path", help="Path to dag_frames_real.json")
    parser.add_argument(
        "--output",
        default="dag_python_view.png",
        help="Output image path",
    )
    parser.add_argument(
        "--frame",
        type=int,
        default=0,
        help="Frame index to render",
    )
    parser.add_argument(
        "--all-edges",
        action="store_true",
        help="Draw all parent edges, not only selected-parent edges",
    )
    parser.add_argument(
        "--max-edges",
        type=int,
        default=None,
        help="Optional edge limit for faster preview",
    )

    parser.add_argument(
        "--regions-json",
        default=None,
        help="Optional *_regions_timeline.json file used to color frame background by stable/degraded/collapse region",
    )

    args = parser.parse_args()

    plot_dag(
        json_path=args.json_path,
        output_path=args.output,
        frame_index=args.frame,
        selected_only=not args.all_edges,
        max_edges=args.max_edges,
        regions_json_path=args.regions_json,
    )


if __name__ == "__main__":
    main()

#!/usr/bin/env python3
"""
Create Madison presentation graphics from bus_bunching_events.csv.

Run the analyzer first:
  python madison_bus_bunching_analysis.py

Then generate visuals:
  python make_madison_bus_bunching_visuals.py
"""

from __future__ import annotations

import argparse
import html
import json
import os
import sys
from pathlib import Path

import pandas as pd

try:
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
except ImportError as exc:  # pragma: no cover - depends on local environment.
    raise SystemExit(
        "matplotlib is required for graphics. Install it with: pip install matplotlib"
    ) from exc


PRIMARY = "#2f5d8c"
SECONDARY = "#c75146"
ACCENT = "#4f8a5b"
GOLD = "#c99a2e"
GRID = "#d9d9d9"
TEXT = "#222222"
DEFAULT_DATABRICKS_PROJECT_ROOT = "/Workspace/Shared/IP3/fta"
SCHOOL_TRIPPER_ROUTES = {"60", "61", "62", "63", "64"}


def is_databricks_runtime() -> bool:
    return bool(os.environ.get("DATABRICKS_RUNTIME_VERSION"))


def default_project_root() -> Path:
    configured = os.environ.get("IP3_PROJECT_ROOT") or os.environ.get("DATABRICKS_WORKSPACE_DIR")
    if configured:
        return Path(configured)
    if is_databricks_runtime():
        return Path(DEFAULT_DATABRICKS_PROJECT_ROOT)
    return Path(".")


def default_path(*parts: str) -> str:
    root = default_project_root()
    if str(root) in {"", "."}:
        return str(Path(*parts))
    return str(root.joinpath(*parts))


def parse_args_compat(parser: argparse.ArgumentParser) -> argparse.Namespace:
    args, unknown = parser.parse_known_args()
    if unknown and not is_databricks_runtime():
        parser.error(f"unrecognized arguments: {' '.join(unknown)}")
    return args


def cli_arg_was_provided(flag: str) -> bool:
    return any(arg == flag or arg.startswith(flag + "=") for arg in sys.argv[1:])


def apply_project_root_defaults(args: argparse.Namespace) -> argparse.Namespace:
    root = Path(args.project_root)
    if str(root) in {"", "."}:
        return args

    defaults = {
        "--events-csv": ("events_csv", root / "agency_exports" / "madison-metro" / "bus_bunching_events.csv"),
        "--output-dir": ("output_dir", root / "agency_exports" / "madison-metro" / "visuals"),
    }
    for flag, (attr, value) in defaults.items():
        if not cli_arg_was_provided(flag):
            setattr(args, attr, str(value))
    return args


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Generate bus bunching presentation visuals from event CSV output."
    )
    parser.add_argument(
        "--events-csv",
        default=default_path("agency_exports", "madison-metro", "bus_bunching_events.csv"),
        help="Event CSV produced by madison_bus_bunching_analysis.py. Default: %(default)s",
    )
    parser.add_argument(
        "--output-dir",
        default=default_path("agency_exports", "madison-metro", "visuals"),
        help="Folder for PNGs and summary CSVs. Default: %(default)s",
    )
    parser.add_argument(
        "--project-root",
        default=str(default_project_root()),
        help=(
            "Project root used for Databricks-friendly defaults. Can also be set "
            "with IP3_PROJECT_ROOT. Default: %(default)s"
        ),
    )
    parser.add_argument(
        "--top-routes",
        type=int,
        default=20,
        help="Number of routes to include in route charts. Default: %(default)s",
    )
    parser.add_argument(
        "--top-stops",
        type=int,
        default=30,
        help="Number of stops to include in stop charts. Default: %(default)s",
    )
    return apply_project_root_defaults(parse_args_compat(parser))


def clean_events(events_csv: Path) -> pd.DataFrame:
    if not events_csv.exists():
        raise FileNotFoundError(
            f"{events_csv} not found. Run bus_bunching_analysis.py first."
        )
    df = pd.read_csv(events_csv, dtype={"route_label": str, "stop_id": str})
    if df.empty:
        raise ValueError(f"{events_csv} has no events to visualize.")

    required = [
        "route_label",
        "direction_id",
        "stop_id",
        "stop_name",
        "event_date",
        "event_hour",
        "stop_lat",
        "stop_lon",
    ]
    missing = [col for col in required if col not in df.columns]
    if missing:
        raise ValueError(f"{events_csv} is missing columns: {', '.join(missing)}")

    df["route_direction"] = (
        df["route_label"].astype(str) + " dir " + df["direction_id"].astype(str)
    )
    route_label = df["route_label"].astype(str).str.strip()
    headway_source = (
        df["headway_source"].astype(str).str.lower().str.strip()
        if "headway_source" in df.columns
        else pd.Series([""] * len(df), index=df.index)
    )
    df = df[
        ~route_label.isin(SCHOOL_TRIPPER_ROUTES)
        & (route_label != "80")
        & (headway_source != "default")
    ].copy()
    if df.empty:
        raise ValueError(f"{events_csv} has no Madison operational-scope events to visualize.")
    df["hour_num"] = df["event_hour"].astype(str).str.slice(0, 2).astype(int)
    df["stop_lat_num"] = pd.to_numeric(df["stop_lat"], errors="coerce")
    df["stop_lon_num"] = pd.to_numeric(df["stop_lon"], errors="coerce")
    return df


def style_axis(ax, title: str, xlabel: str = "", ylabel: str = "") -> None:
    ax.set_title(title, fontsize=16, weight="bold", color=TEXT, pad=14)
    ax.set_xlabel(xlabel, fontsize=11, color=TEXT)
    ax.set_ylabel(ylabel, fontsize=11, color=TEXT)
    ax.tick_params(colors=TEXT, labelsize=10)
    ax.grid(axis="x", color=GRID, linewidth=0.8)
    ax.set_axisbelow(True)
    for spine in ["top", "right"]:
        ax.spines[spine].set_visible(False)
    ax.spines["left"].set_color("#888888")
    ax.spines["bottom"].set_color("#888888")


def save_barh(df: pd.DataFrame, label_col: str, value_col: str, title: str, path: Path) -> None:
    plot_df = df.sort_values(value_col, ascending=True)
    fig_height = max(5, len(plot_df) * 0.38)
    fig, ax = plt.subplots(figsize=(12, fig_height))
    bars = ax.barh(plot_df[label_col], plot_df[value_col], color=PRIMARY)
    style_axis(ax, title, xlabel="Stop-level observations")
    ax.bar_label(bars, padding=3, fontsize=9, color=TEXT)
    fig.tight_layout()
    fig.savefig(path, dpi=180, bbox_inches="tight")
    plt.close(fig)


def save_top_route_charts(df: pd.DataFrame, output_dir: Path, top_routes: int) -> None:
    routes = (
        df.groupby("route_label", as_index=False)
        .agg(events=("route_label", "size"), stops=("stop_id", "nunique"))
        .sort_values("events", ascending=False)
        .head(top_routes)
    )
    save_barh(
        routes,
        "route_label",
        "events",
        "Routes With The Most Bus Bunching",
        output_dir / "top_routes.png",
    )

    route_dirs = (
        df.groupby("route_direction", as_index=False)
        .agg(events=("route_direction", "size"))
        .sort_values("events", ascending=False)
        .head(top_routes)
    )
    save_barh(
        route_dirs,
        "route_direction",
        "events",
        "Route Directions With The Most Bus Bunching",
        output_dir / "top_route_directions.png",
    )


def save_stop_chart(df: pd.DataFrame, output_dir: Path, top_stops: int) -> None:
    stops = (
        df.groupby(["stop_id", "stop_name"], as_index=False)
        .agg(events=("stop_id", "size"), routes=("route_label", "nunique"))
        .sort_values("events", ascending=False)
        .head(top_stops)
    )
    stops["stop_label"] = stops["stop_name"] + " [" + stops["stop_id"] + "]"
    save_barh(
        stops,
        "stop_label",
        "events",
        "Stops And Intersections With The Most Bus Bunching",
        output_dir / "top_stops.png",
    )


def save_hour_chart(df: pd.DataFrame, output_dir: Path) -> None:
    hourly = (
        df.groupby("hour_num", as_index=False)
        .agg(events=("route_label", "size"), routes=("route_label", "nunique"))
        .sort_values("hour_num")
    )
    fig, ax = plt.subplots(figsize=(12, 6))
    bars = ax.bar(hourly["hour_num"], hourly["events"], color=SECONDARY)
    style_axis(ax, "Bus Bunching By Hour Of Day", xlabel="Hour", ylabel="Stop-level observations")
    ax.set_xticks(range(0, 24))
    ax.bar_label(bars, padding=3, fontsize=8, color=TEXT)
    fig.tight_layout()
    fig.savefig(output_dir / "bunching_by_hour.png", dpi=180, bbox_inches="tight")
    plt.close(fig)


def save_route_hour_heatmap(df: pd.DataFrame, output_dir: Path, top_routes: int) -> None:
    route_order = (
        df["route_label"].value_counts().head(top_routes).index.astype(str).tolist()
    )
    heat = (
        df[df["route_label"].isin(route_order)]
        .groupby(["route_label", "hour_num"])
        .size()
        .unstack(fill_value=0)
        .reindex(index=route_order, columns=range(0, 24), fill_value=0)
    )
    fig_height = max(6, len(route_order) * 0.42)
    fig, ax = plt.subplots(figsize=(14, fig_height))
    image = ax.imshow(heat.values, aspect="auto", cmap="YlOrRd")
    ax.set_title("When Top Routes Bunch Most", fontsize=16, weight="bold", color=TEXT, pad=14)
    ax.set_xlabel("Hour of day", fontsize=11, color=TEXT)
    ax.set_ylabel("Route", fontsize=11, color=TEXT)
    ax.set_xticks(range(0, 24))
    ax.set_yticks(range(len(route_order)))
    ax.set_yticklabels(route_order)
    ax.tick_params(colors=TEXT, labelsize=10)
    cbar = fig.colorbar(image, ax=ax)
    cbar.set_label("Stop-level observations")
    fig.tight_layout()
    fig.savefig(output_dir / "route_hour_heatmap.png", dpi=180, bbox_inches="tight")
    plt.close(fig)


def save_stop_location_scatter(df: pd.DataFrame, output_dir: Path, top_stops: int) -> None:
    geo = df.dropna(subset=["stop_lat_num", "stop_lon_num"])
    stops = (
        geo.groupby(["stop_id", "stop_name", "stop_lat_num", "stop_lon_num"], as_index=False)
        .agg(events=("stop_id", "size"), routes=("route_label", "nunique"))
        .sort_values("events", ascending=False)
        .head(top_stops)
    )
    if stops.empty:
        return

    sizes = 80 + (stops["events"] / stops["events"].max()) * 520
    fig, ax = plt.subplots(figsize=(10, 8))
    scatter = ax.scatter(
        stops["stop_lon_num"],
        stops["stop_lat_num"],
        s=sizes,
        c=stops["events"],
        cmap="viridis",
        alpha=0.82,
        edgecolor="white",
        linewidth=0.8,
    )
    for _, row in stops.head(10).iterrows():
        ax.annotate(
            str(row["stop_id"]),
            (row["stop_lon_num"], row["stop_lat_num"]),
            xytext=(4, 4),
            textcoords="offset points",
            fontsize=8,
            color=TEXT,
        )
    style_axis(
        ax,
        "Top Bus Bunching Locations",
        xlabel="Longitude",
        ylabel="Latitude",
    )
    ax.grid(axis="both", color=GRID, linewidth=0.8)
    cbar = fig.colorbar(scatter, ax=ax)
    cbar.set_label("Stop-level observations")
    fig.tight_layout()
    fig.savefig(output_dir / "top_stop_locations.png", dpi=180, bbox_inches="tight")
    plt.close(fig)


def get_top_geo_stops(df: pd.DataFrame, top_stops: int) -> pd.DataFrame:
    geo = df.dropna(subset=["stop_lat_num", "stop_lon_num"])
    return (
        geo.groupby(["stop_id", "stop_name", "stop_lat_num", "stop_lon_num"], as_index=False)
        .agg(events=("stop_id", "size"), routes=("route_label", "nunique"))
        .sort_values("events", ascending=False)
        .head(top_stops)
    )


def save_stop_location_map(df: pd.DataFrame, output_dir: Path, top_stops: int) -> None:
    stops = get_top_geo_stops(df, top_stops)
    if stops.empty:
        return

    max_events = float(stops["events"].max())
    features = []
    marker_rows = []
    for _, row in stops.iterrows():
        radius = 7 + 18 * (float(row["events"]) / max_events)
        popup_html = (
            f"<strong>{html.escape(str(row['stop_name']))}</strong><br>"
            f"Stop ID: {html.escape(str(row['stop_id']))}<br>"
            f"Stop-level observations: {int(row['events'])}<br>"
            f"Routes affected: {int(row['routes'])}"
        )
        feature = {
            "type": "Feature",
            "geometry": {
                "type": "Point",
                "coordinates": [float(row["stop_lon_num"]), float(row["stop_lat_num"])],
            },
            "properties": {
                "stop_id": str(row["stop_id"]),
                "stop_name": str(row["stop_name"]),
                "events": int(row["events"]),
                "routes": int(row["routes"]),
                "radius": radius,
                "popup_html": popup_html,
            },
        }
        features.append(feature)
        marker_rows.append(
            {
                "lat": float(row["stop_lat_num"]),
                "lon": float(row["stop_lon_num"]),
                "stop_id": str(row["stop_id"]),
                "events": int(row["events"]),
                "radius": radius,
                "popup_html": popup_html,
            }
        )

    geojson = {"type": "FeatureCollection", "features": features}
    (output_dir / "top_stop_locations.geojson").write_text(
        json.dumps(geojson, indent=2),
        encoding="utf-8",
    )

    center_lat = float(stops["stop_lat_num"].mean())
    center_lon = float(stops["stop_lon_num"].mean())
    markers_json = json.dumps(marker_rows)
    bounds_json = json.dumps(
        [
            [float(stops["stop_lat_num"].min()), float(stops["stop_lon_num"].min())],
            [float(stops["stop_lat_num"].max()), float(stops["stop_lon_num"].max())],
        ]
    )
    html_doc = f"""<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>Top Bus Bunching Locations</title>
  <link rel="stylesheet" href="https://unpkg.com/leaflet@1.9.4/dist/leaflet.css">
  <style>
    html, body, #map {{
      height: 100%;
      margin: 0;
      font-family: Arial, sans-serif;
    }}
    .title {{
      position: absolute;
      top: 16px;
      left: 56px;
      z-index: 1000;
      background: rgba(255, 255, 255, 0.94);
      border: 1px solid #d0d0d0;
      border-radius: 6px;
      padding: 10px 12px;
      box-shadow: 0 2px 8px rgba(0, 0, 0, 0.18);
      color: #222;
    }}
    .title h1 {{
      margin: 0 0 4px;
      font-size: 18px;
    }}
    .title div {{
      font-size: 12px;
    }}
    .legend {{
      position: absolute;
      right: 16px;
      bottom: 24px;
      z-index: 1000;
      background: rgba(255, 255, 255, 0.94);
      border: 1px solid #d0d0d0;
      border-radius: 6px;
      padding: 10px 12px;
      box-shadow: 0 2px 8px rgba(0, 0, 0, 0.18);
      color: #222;
      font-size: 12px;
      line-height: 1.4;
    }}
    .dot {{
      display: inline-block;
      width: 12px;
      height: 12px;
      border-radius: 50%;
      background: #c75146;
      border: 2px solid #ffffff;
      vertical-align: middle;
      margin-right: 6px;
    }}
  </style>
</head>
<body>
  <div id="map"></div>
  <div class="title">
    <h1>Top Bus Bunching Locations</h1>
    <div>Bubble size reflects event count. Click a stop for details.</div>
  </div>
  <div class="legend">
    <div><span class="dot"></span>More events = larger marker</div>
    <div>Top {len(stops)} stops/intersections</div>
  </div>
  <script src="https://unpkg.com/leaflet@1.9.4/dist/leaflet.js"></script>
  <script>
    const markers = {markers_json};
    const bounds = {bounds_json};
    const map = L.map('map').setView([{center_lat:.6f}, {center_lon:.6f}], 11);
    L.tileLayer('https://{{s}}.tile.openstreetmap.org/{{z}}/{{x}}/{{y}}.png', {{
      maxZoom: 19,
      attribution: '&copy; OpenStreetMap contributors'
    }}).addTo(map);

    markers.forEach((marker) => {{
      L.circleMarker([marker.lat, marker.lon], {{
        radius: marker.radius,
        color: '#ffffff',
        weight: 2,
        fillColor: '#c75146',
        fillOpacity: 0.78
      }})
        .bindPopup(marker.popup_html)
        .bindTooltip(`${{marker.stop_id}}: ${{marker.events}} events`, {{sticky: true}})
        .addTo(map);
    }});

    if (bounds[0][0] !== bounds[1][0] || bounds[0][1] !== bounds[1][1]) {{
      map.fitBounds(bounds, {{padding: [30, 30]}});
    }}
  </script>
</body>
</html>
"""
    (output_dir / "top_stop_locations_map.html").write_text(html_doc, encoding="utf-8")


def write_route_summary(df: pd.DataFrame, output_dir: Path) -> None:
    rows = []
    for route_label, route_df in df.groupby("route_label"):
        top_stop = (
            route_df.groupby(["stop_id", "stop_name"], as_index=False)
            .size()
            .sort_values("size", ascending=False)
            .iloc[0]
        )
        top_hour = (
            route_df.groupby("event_hour", as_index=False)
            .size()
            .sort_values("size", ascending=False)
            .iloc[0]
        )
        rows.append(
            {
                "route_label": route_label,
                "events": len(route_df),
                "stops": route_df["stop_id"].nunique(),
                "top_stop_id": top_stop["stop_id"],
                "top_stop_name": top_stop["stop_name"],
                "top_stop_events": int(top_stop["size"]),
                "top_hour": top_hour["event_hour"],
                "top_hour_events": int(top_hour["size"]),
            }
        )
    summary = pd.DataFrame(rows).sort_values("events", ascending=False)
    summary.to_csv(output_dir / "per_route_where_when_summary.csv", index=False)


def main() -> int:
    args = parse_args()
    events_csv = Path(args.events_csv)
    output_dir = Path(args.output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)

    df = clean_events(events_csv)
    save_top_route_charts(df, output_dir, args.top_routes)
    save_stop_chart(df, output_dir, args.top_stops)
    save_hour_chart(df, output_dir)
    save_route_hour_heatmap(df, output_dir, args.top_routes)
    save_stop_location_scatter(df, output_dir, args.top_stops)
    save_stop_location_map(df, output_dir, args.top_stops)
    write_route_summary(df, output_dir)

    print(f"Wrote visuals and summary tables to {output_dir}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

from __future__ import annotations

import csv
import hashlib
import html
import json
import math
import os
import re
import shutil
from collections import Counter, defaultdict
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from functools import lru_cache
from typing import Iterable
from zoneinfo import ZoneInfo


ROOT = Path(os.environ.get("IP3_SITE_ROOT", Path(__file__).resolve().parent)).resolve()
OUT = Path(os.environ.get("IP3_SITE_OUTPUT", ROOT / "FLH Website" / "IP3-bus-bunching"))
ASSETS = OUT / "assets"
DATA_DIR = ASSETS / "data"
AGENCIES_DIR = OUT / "agencies"
AGENCY_EXPORTS = ROOT / "agency_exports"
SNAPSHOT_ID = os.environ.get("IP3_SNAPSHOT_ID", hashlib.sha256(datetime.now(timezone.utc).isoformat().encode()).hexdigest()[:20])
EVENT_OUTPUTS = {"madison-metro": "Outputs/Madison/madison_bunching_events.csv", "appalcart": "Outputs/AppalCart/appalcart_bunching_events.csv"}
FORECAST_FILES = {"madison-metro": "madison_predictions.csv", "appalcart": "appalcart_predictions.csv"}
PREDICTION_HALF_LIFE_DAYS = 21
PREDICTION_REQUIRED_ACTIVE_WEEKS = 2
PREDICTION_MINIMUM_EVENTS = 2
PREDICTION_INACTIVE_DROP_DAYS = 28
MADISON_SCHOOL_ROUTES = {"60", "61", "62", "63", "64"}
MADISON_ROUTE_80 = "80"
MADISON_PILOT_ROUTES = {"A", "B"}
MADISON_TERMINAL_TERMS = {
    "B": ("fish hatchery", "caddis", "traceway", "troy", "green", "knutson"),
    "A": ("westfield", "mineral point"),
}
MADISON_PRIORITY_TERMS = ("capitol", "e washington", "east washington")


def partner_event_path(partner_key: str) -> Path:
    output = ROOT / EVENT_OUTPUTS[partner_key]
    return output if output.exists() else AGENCY_EXPORTS / partner_key / "bus_bunching_events.csv"


@lru_cache(maxsize=2)
def published_forecast(partner_key: str) -> dict | None:
    folder = ROOT / "Outputs" / "Predictions"
    manifest_path = folder / "forecast_manifest.json"
    path = folder / FORECAST_FILES[partner_key]
    if not manifest_path.exists() and not path.exists():
        return None
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    metadata = manifest["agencies"][partner_key]
    if metadata["filename"] != path.name or hashlib.sha256(path.read_bytes()).hexdigest() != metadata["sha256"]:
        raise ValueError(f"Forecast snapshot mismatch: {path}")
    items = []
    seen = set()
    with path.open(encoding="utf-8-sig", newline="") as stream:
        reader = csv.DictReader(stream)
        required = {"window_id", "window_start_utc", "window_end_utc", "issued_at_utc", "model_version", "route_label", "direction_id", "score", "predicted_episodes", "predicted_rate_per_100"}
        if not required.issubset(reader.fieldnames or []):
            raise ValueError(f"Missing forecast columns: {path}")
        rows = list(reader)
    if metadata["windows"] != len(rows):
        raise ValueError(f"Forecast row count mismatch: {path}")
    for row in rows:
        start = datetime.fromisoformat(row["window_start_utc"])
        end = datetime.fromisoformat(row["window_end_utc"])
        issued = datetime.fromisoformat(row["issued_at_utc"])
        if any(value.tzinfo is None for value in (start, end, issued)) or not issued < start < end:
            raise ValueError(f"Forecast timestamps are not prospective: {path}")
        if row["model_version"] != metadata["model_version"] or row["issued_at_utc"] != metadata["issued_at_utc"]:
            raise ValueError(f"Forecast version mismatch: {path}")
        if row["window_id"] in seen:
            raise ValueError(f"Duplicate forecast window: {path}")
        seen.add(row["window_id"])
        score = float(row["score"])
        expected = float(row["predicted_episodes"])
        rate = float(row["predicted_rate_per_100"])
        if not all(math.isfinite(value) for value in (score, expected, rate)) or not 0 <= score <= 100 or min(expected, rate) < 0:
            raise ValueError(f"Invalid forecast values: {path}")
        local = start.astimezone(ZoneInfo(next(partner["time_zone"] for partner in PARTNERS if partner["key"] == partner_key)))
        latitude = to_float(row.get("lat"), math.nan)
        longitude = to_float(row.get("lon"), math.nan)
        if not math.isfinite(latitude) or not math.isfinite(longitude) or abs(latitude) > 90 or abs(longitude) > 180:
            latitude = longitude = None
        item = {
            "day": display_prediction_date(local.date()), "date": local.date().isoformat(),
            "route": row["route_label"], "hour": local.strftime("%H:00"),
            "location": row.get("stop_name") or "Location varies", "stop_id": row.get("stop_id", ""),
            "stop_name": row.get("stop_name", ""), "lat": latitude, "lon": longitude,
            "direction_id": str(row.get("direction_id", "")).strip(),
            "priority": prediction_priority(round(score)), "score": round(score), "score_label": f"{round(score)}/100",
            "evidence": "Published forecast", "count": expected,
            "window_start_utc": row["window_start_utc"], "window_end_utc": row["window_end_utc"],
        }
        item["evidence"] = concise_evidence_label(item)
        items.append(item)
    return {"items": items, "metadata": metadata}


def forecast_items_for_date(partner: dict, target: date, limit: int, min_hour=None, only_hour=None) -> list[dict]:
    forecast = published_forecast(partner["key"])
    if forecast is None:
        return []
    items = [item for item in forecast["items"] if item["date"] == target.isoformat()
             and datetime.fromisoformat(item["window_end_utc"]) > agency_now(partner).astimezone(timezone.utc)
             and (only_hour is None or datetime.fromisoformat(item["window_start_utc"]) < agency_now(partner).astimezone(timezone.utc) + timedelta(hours=1))
             and (min_hour is None or int(item["hour"][:2]) >= min_hour)
             and (only_hour is None or int(item["hour"][:2]) == only_hour)]
    return sorted(items, key=lambda item: item["score"], reverse=True)[:limit]


PARTNERS = [
    {
        "key": "madison-metro",
        "agency_id": None,
        "title": "Madison Metro Transit",
        "subtitle": "Madison, Wisconsin",
        "label": "Agency dashboard",
        "description": "Current bus-bunching observations from the GTFS-RT export.",
        "time_zone": "America/Chicago",
        "time_label": "Central",
        "map_center": [43.0748, -89.3848],
    },
    {
        "key": "appalcart",
        "agency_id": None,
        "title": "AppalCART",
        "subtitle": "Boone, North Carolina",
        "label": "Agency dashboard",
        "time_zone": "America/New_York",
        "time_label": "Eastern",
        "map_center": [36.2168, -81.6746],
        "description": (
            "Current bus-bunching observations from the GTFS-RT export."
        ),
    },
]


ROUTE_TYPE_LABELS = {
    "0": "Streetcar/light rail",
    "1": "Subway/metro",
    "2": "Rail",
    "3": "Bus",
    "4": "Ferry",
}

ROUTE_COLOR_PALETTE = [
    "#2f6f9f",
    "#0f766e",
    "#b35c00",
    "#6d4c71",
    "#7a4f1d",
    "#4f6f2f",
    "#3655a3",
    "#9a4f6d",
]


def read_csv(path: Path):
    if not path.exists():
        return
    with path.open(newline="", encoding="utf-8-sig") as f:
        yield from csv.DictReader(f)


def fmt_int(value: int | float | None) -> str:
    if value is None:
        return "n/a"
    return f"{int(round(value)):,}"


def fmt_pct(value: float | None) -> str:
    if value is None or math.isnan(value):
        return "n/a"
    return f"{value:.1f}%"


def safe(value: object) -> str:
    return html.escape("" if value is None else str(value), quote=True)


def write(path: Path, content: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(content, encoding="utf-8")


def read_optional_csv(path: Path) -> list[dict[str, str]]:
    if not path.exists():
        return []
    with path.open(newline="", encoding="utf-8-sig") as f:
        return list(csv.DictReader(f))


def read_optional_json(path: Path) -> dict:
    if not path.exists():
        return {}
    return json.loads(path.read_text(encoding="utf-8"))


def read_optional_geojson(path: Path) -> dict:
    if not path.exists():
        return {"type": "FeatureCollection", "features": []}
    return json.loads(path.read_text(encoding="utf-8"))


def json_for_script(value: object) -> str:
    return json.dumps(value, ensure_ascii=True, separators=(",", ":")).replace("</", "<\\/")


def generation_now(tzinfo=None) -> datetime:
    override = os.environ.get("IP3_DASHBOARD_NOW", "").strip()
    if override:
        try:
            parsed = datetime.fromisoformat(override)
        except ValueError:
            parsed = datetime.now(tzinfo)
        else:
            if tzinfo is None:
                return parsed.replace(tzinfo=None)
            if parsed.tzinfo is not None:
                return parsed.astimezone(tzinfo)
            return parsed.replace(tzinfo=tzinfo)
        return parsed
    return datetime.now(tzinfo) if tzinfo else datetime.now()


def agency_now(partner: dict) -> datetime:
    return generation_now(ZoneInfo(partner["time_zone"]))


def read_weather_file(path: Path) -> list[dict[str, str]]:
    rows = read_optional_csv(path)
    return [row for row in rows if row.get("timestamp")]


def empty_stats() -> dict:
    return {
        "events": 0,
        "dates": set(),
        "routes": set(),
        "stops": set(),
        "date_counts": Counter(),
        "date_route_counts": Counter(),
        "date_stop_counts": Counter(),
        "route_counts": Counter(),
        "route_direction_counts": Counter(),
        "route_hour_counts": Counter(),
        "route_hour_stop_counts": Counter(),
        "route_hour_stop_direction_counts": Counter(),
        "weekday_route_hour_counts": Counter(),
        "weekday_route_hour_stop_counts": Counter(),
        "weekday_route_hour_stop_direction_counts": Counter(),
        "route_hour_dates": defaultdict(set),
        "weekday_route_hour_dates": defaultdict(set),
        "route_stop_counts": Counter(),
        "date_hour_counts": Counter(),
        "date_hour_routes": defaultdict(set),
        "date_route_hour_counts": Counter(),
        "date_route_hour_stop_counts": Counter(),
        "stop_counts": Counter(),
        "stop_routes": defaultdict(set),
        "stop_points": {},
        "hour_counts": Counter(),
        "severity_bins": Counter(),
        "audit": Counter(),
        "scope_note": "",
        "source": None,
        "source_label": None,
    }


def to_float(value: object, default: float = 0.0) -> float:
    try:
        if value in (None, ""):
            return default
        number = float(value)
    except (TypeError, ValueError):
        return default
    if math.isnan(number):
        return default
    return number


def to_int(value: object, default: int = 0) -> int:
    return int(round(to_float(value, float(default))))


def route_value(row: dict) -> str:
    return str(row.get("route_label") or row.get("Route") or "").strip()


def madison_terminal_approach(row: dict) -> bool:
    route = route_value(row)
    stop_name = str(row.get("stop_name") or "").lower()
    return any(term in stop_name for term in MADISON_TERMINAL_TERMS.get(route, ()))


def madison_priority_location(row: dict) -> bool:
    route = route_value(row)
    stop_name = str(row.get("stop_name") or "").lower()
    return route in MADISON_PILOT_ROUTES and any(term in stop_name for term in MADISON_PRIORITY_TERMS)


def madison_ab_overlap(row: dict) -> bool:
    return madison_priority_location(row)


def madison_row_scope(row: dict) -> str:
    route = route_value(row)
    if route in MADISON_SCHOOL_ROUTES:
        return "school_route_excluded"
    if route == MADISON_ROUTE_80:
        return "route_80_separated"
    if str(row.get("headway_source") or "").strip().lower() == "default":
        return "default_headway_excluded"
    return "operational"


def concise_evidence_label(item: dict) -> str:
    route = str(item.get("route") or "")
    location = str(item.get("location") or item.get("stop_name") or "").lower()
    count = to_float(item.get("count"), 0)
    priority = str(item.get("priority") or "")
    if route in MADISON_PILOT_ROUTES and any(term in location for term in MADISON_PRIORITY_TERMS):
        return "Pilot focus"
    if count >= PREDICTION_MINIMUM_EVENTS:
        return "Recurring pattern"
    if priority == "High":
        return "Recently observed"
    return "Monitor"


def load_site_artifacts() -> dict:
    kcm_dir = DATA_DIR / "kcm"
    return {
        "kcm": {
            "summary": read_optional_json(kcm_dir / "summary.json"),
            "daily_trend": read_optional_csv(kcm_dir / "daily_trend.csv"),
            "route_hour_heatmap": read_optional_csv(kcm_dir / "route_hour_heatmap.csv"),
            "weekday_hour_heatmap": read_optional_csv(kcm_dir / "weekday_hour_heatmap.csv"),
            "severity_distribution": read_optional_csv(kcm_dir / "severity_distribution.csv"),
            "weather_overlay": read_optional_csv(kcm_dir / "weather_overlay.csv"),
            "top_corridors": read_optional_geojson(kcm_dir / "top_corridors.geojson"),
        }
    }


def add_event_row(stats: dict, row: dict, routes: dict | None = None) -> None:
    stats["events"] += 1
    event_date = row.get("event_date") or ""
    if event_date:
        stats["dates"].add(event_date)
        stats["date_counts"][event_date] += 1
    weekday = ""
    parsed_event_date = None
    if event_date:
        try:
            parsed_event_date = datetime.strptime(event_date, "%Y-%m-%d").date()
            weekday = parsed_event_date.strftime("%A")
        except ValueError:
            weekday = ""
    route_label = str(row.get("route_label") or row.get("Route") or "").strip()
    route_id = str(row.get("route_id") or "").strip()
    if route_label:
        stats["routes"].add(route_label)
        stats["route_counts"][route_label] += 1
        if event_date:
            stats["date_route_counts"][(event_date, route_label)] += 1
    elif route_id and routes and route_id in routes:
        label = routes[route_id].get("route_short_name") or route_id
        stats["routes"].add(label)
        stats["route_counts"][label] += 1
        if event_date:
            stats["date_route_counts"][(event_date, label)] += 1

    stop_id = str(row.get("stop_id") or "").strip()
    stop_name = str(row.get("stop_name") or "").strip()
    if stop_id:
        stats["stops"].add(stop_id)
    if stop_id or stop_name:
        stop_key = (stop_id, stop_name or stop_id)
        stats["stop_counts"][stop_key] += 1
        if event_date:
            stats["date_stop_counts"][(event_date, stop_id, stop_name or stop_id)] += 1
        if route_label:
            stats["stop_routes"][stop_key].add(route_label)
        lat = row.get("stop_lat")
        lon = row.get("stop_lon")
        if lat not in (None, "") and lon not in (None, ""):
            stats["stop_points"][stop_key] = {
                "lat": to_float(lat),
                "lon": to_float(lon),
                "name": stop_name or stop_id,
                "stop_id": stop_id,
            }

    hour = str(row.get("event_hour") or "").strip()
    if hour:
        if len(hour) == 1:
            hour = f"0{hour}:00"
        elif len(hour) == 2:
            hour = f"{hour}:00"
        stats["hour_counts"][hour] += 1
        if route_label:
            stats["route_hour_counts"][(route_label, hour)] += 1
            if parsed_event_date:
                stats["route_hour_dates"][(route_label, hour)].add(parsed_event_date.isoformat())
            if stop_id or stop_name:
                stats["route_hour_stop_counts"][(route_label, hour, stop_id, stop_name or stop_id)] += 1
            if weekday:
                stats["weekday_route_hour_counts"][(weekday, route_label, hour)] += 1
                if parsed_event_date:
                    stats["weekday_route_hour_dates"][(weekday, route_label, hour)].add(parsed_event_date.isoformat())
                if stop_id or stop_name:
                    stats["weekday_route_hour_stop_counts"][(weekday, route_label, hour, stop_id, stop_name or stop_id)] += 1
        if event_date:
            stats["date_hour_counts"][(event_date, hour)] += 1
            if route_label:
                stats["date_hour_routes"][(event_date, hour)].add(route_label)
                stats["date_route_hour_counts"][(event_date, route_label, hour)] += 1
                if stop_id or stop_name:
                    stats["date_route_hour_stop_counts"][(event_date, route_label, hour, stop_id, stop_name or stop_id)] += 1

    direction = str(row.get("direction_id") or "").strip()
    if route_label and direction:
        stats["route_direction_counts"][(route_label, direction)] += 1
    if route_label and hour and (stop_id or stop_name) and direction:
        stop_name_or_id = stop_name or stop_id
        stats["route_hour_stop_direction_counts"][(route_label, hour, stop_id, stop_name_or_id, direction)] += 1
        stats["weekday_route_hour_stop_direction_counts"][
            (weekday, route_label, hour, stop_id, stop_name_or_id, direction)
        ] += 1
    if route_label and (stop_id or stop_name):
        stats["route_stop_counts"][(route_label, stop_id, stop_name or stop_id)] += 1

    actual = to_float(row.get("min_actual_headway_minutes"), default=math.nan)
    threshold = to_float(row.get("bunch_threshold_minutes"), default=math.nan)
    if not math.isnan(actual) and not math.isnan(threshold):
        compression = max(0.0, threshold - actual)
        if compression < 1:
            bin_label = "0-1 min"
        elif compression < 2:
            bin_label = "1-2 min"
        elif compression < 4:
            bin_label = "2-4 min"
        elif compression < 6:
            bin_label = "4-6 min"
        else:
            bin_label = "6+ min"
        stats["severity_bins"][bin_label] += 1


def load_event_export(path: Path, routes: dict | None = None, partner_key: str | None = None, scope: str = "operational") -> dict:
    stats = empty_stats()
    stats["source"] = str(path)
    stats["source_label"] = "event_csv"
    if partner_key == "madison-metro":
        stats["scope_note"] = (
            "Madison operational view excludes school tripper routes 60-64, separates Route 80, "
            "and removes default-headway rows from prioritization."
        )
    if not path.exists():
        return stats
    with path.open(newline="", encoding="utf-8-sig") as f:
        for row in csv.DictReader(f):
            if partner_key == "madison-metro":
                row_scope = madison_row_scope(row)
                stats["audit"][row_scope] += 1
                if scope == "operational" and row_scope != "operational":
                    continue
                if scope == "route_80" and row_scope != "route_80_separated":
                    continue
                if scope == "all" and row_scope == "school_route_excluded":
                    continue
            add_event_row(stats, row, routes)
    return stats


def event_summary_for_browser(stats: dict) -> dict:
    separator = "\u001f"
    summary = {
        "total": stats["events"],
        "routes": sorted(stats["routes"]),
        "stops": sorted(stats["stops"]),
        "dates": sorted(stats["dates"]),
        "routeCounts": list(stats["route_counts"].items()),
        "hourCounts": list(stats["hour_counts"].items()),
        "stopCounts": [],
    }
    for (stop_id, stop_name), count in stats["stop_counts"].items():
        point = stats["stop_points"].get((stop_id, stop_name)) or {}
        summary["stopCounts"].append([
            separator.join((stop_id, stop_name)),
            {
                "stopId": stop_id,
                "stopName": stop_name,
                "count": count,
                "routes": sorted(stats["stop_routes"][(stop_id, stop_name)]),
                "lat": point.get("lat"),
                "lon": point.get("lon"),
            },
        ])
    for browser_key, stats_key in (
        ("routeHourCounts", "route_hour_counts"),
        ("routeHourStops", "route_hour_stop_counts"),
        ("routeHourStopDirections", "route_hour_stop_direction_counts"),
        ("weekdayRouteHourCounts", "weekday_route_hour_counts"),
        ("weekdayRouteHourStops", "weekday_route_hour_stop_counts"),
        ("weekdayRouteHourStopDirections", "weekday_route_hour_stop_direction_counts"),
    ):
        summary[browser_key] = [
            [separator.join(key), count] for key, count in stats[stats_key].items()
        ]
    for browser_key, stats_key in (
        ("routeHourDates", "route_hour_dates"),
        ("weekdayRouteHourDates", "weekday_route_hour_dates"),
    ):
        summary[browser_key] = [
            [separator.join(key), sorted(values)] for key, values in stats[stats_key].items()
        ]
    return summary


def parse_standard_report(path: Path) -> dict:
    stats = empty_stats()
    stats["source"] = str(path)
    stats["source_label"] = "text_report"
    if not path.exists():
        return stats
    lines = path.read_text(encoding="utf-8", errors="replace").splitlines()
    section = None
    current_route = None
    for raw_line in lines:
        line = raw_line.rstrip()
        stripped = line.strip()
        if not stripped:
            continue
        if stripped in {
            "Top Routes and Directions",
            "Top Stops and Intersections",
            "Top Dates and Hours",
            "Top Route/Direction/Stop Hotspots",
        }:
            section = stripped
            continue
        if stripped.startswith("Unique bus bunching events:"):
            stats["events"] = to_int(stripped.split(":", 1)[1].replace(",", ""))
            continue
        if stripped.startswith("Date range by predicted arrivals:"):
            _, value = stripped.split(":", 1)
            parts = [part.strip() for part in value.split(" to ")]
            stats["dates"].update(part for part in parts if part)
            continue
        if stripped.startswith("Routes affected:"):
            continue
        if stripped.startswith("Route ") and "(Total Bunching Events Flagged:" in stripped:
            match = re.search(r"Route\s+(.+?)\s+\(Total Bunching Events Flagged:\s*([\d,]+)\)", stripped)
            if match:
                route = match.group(1).strip()
                current_route = route
                count = to_int(match.group(2).replace(",", ""))
                stats["routes"].add(route)
                stats["route_counts"][route] += count
                stats["events"] += count
            continue
        time_match = re.search(r"Time:\s*(\d{4}-\d{2}-\d{2})\s+(\d{1,2}):", stripped)
        if time_match:
            stats["dates"].add(time_match.group(1))
            stats["date_counts"][time_match.group(1)] += 1
            continue
        stop_match = re.search(r"Stop\s+(\S+)\s+\((.+?)\)\s*:\s*([\d,]+)\s+times", stripped)
        if stop_match:
            stop_id, stop_name, count_text = stop_match.groups()
            count = to_int(count_text.replace(",", ""))
            stop_key = (stop_id, stop_name)
            stats["stops"].add(stop_id)
            stats["stop_counts"][stop_key] += count
            if current_route:
                stats["stop_routes"][stop_key].add(current_route)
                stats["route_stop_counts"][(current_route, stop_id, stop_name)] += count
            continue
        hour_match = re.search(r"at\s+(\d{1,2}:00)\s*:\s*([\d,]+)\s+times", stripped)
        if hour_match:
            hour, count_text = hour_match.groups()
            if len(hour) == 4:
                hour = "0" + hour
            count = to_int(count_text.replace(",", ""))
            stats["hour_counts"][hour] += count
            if current_route:
                stats["route_hour_counts"][(current_route, hour)] += count
            continue
        if section == "Top Routes and Directions":
            parts = stripped.split()
            if len(parts) >= 4 and parts[1].isdigit() and parts[2].replace(",", "").isdigit():
                route = parts[0]
                count = to_int(parts[2].replace(",", ""))
                stats["routes"].add(route)
                stats["route_counts"][route] += count
            elif len(parts) >= 5 and parts[0].isalpha() and parts[1] == "Line" and parts[2].isdigit():
                route = f"{parts[0]} {parts[1]}"
                count = to_int(parts[3].replace(",", ""))
                stats["routes"].add(route)
                stats["route_counts"][route] += count
            continue
        if section == "Top Stops and Intersections":
            parts = stripped.split()
            if len(parts) >= 6 and parts[0].isdigit() and parts[1].replace(",", "").isdigit():
                stop_id = parts[0]
                count = to_int(parts[1].replace(",", ""))
                routes_affected = to_int(parts[2].replace(",", ""))
                lat_idx = None
                for idx in range(3, len(parts)):
                    if re.match(r"^-?\d+\.\d+$", parts[idx]):
                        lat_idx = idx
                        break
                stop_name = " ".join(parts[3:lat_idx]) if lat_idx else " ".join(parts[3:])
                stop_key = (stop_id, stop_name)
                stats["stops"].add(stop_id)
                stats["stop_counts"][stop_key] += count
                for route_num in range(routes_affected):
                    stats["stop_routes"][stop_key].add(f"route {route_num + 1}")
                if lat_idx and lat_idx + 1 < len(parts):
                    stats["stop_points"][stop_key] = {
                        "lat": to_float(parts[lat_idx]),
                        "lon": to_float(parts[lat_idx + 1]),
                        "name": stop_name,
                        "stop_id": stop_id,
                    }
            continue
        if section == "Top Dates and Hours":
            parts = stripped.split()
            if len(parts) >= 3 and re.match(r"^\d{4}-\d{2}-\d{2}$", parts[0]):
                stats["dates"].add(parts[0])
                hour = parts[1]
                if len(hour) == 4:
                    hour = "0" + hour
                count = to_int(parts[2].replace(",", ""))
                stats["date_counts"][parts[0]] += count
                stats["hour_counts"][hour] += count
                stats["date_hour_counts"][(parts[0], hour)] += count
    return stats


def load_partner_exports(routes: dict) -> dict[str, dict]:
    partner_stats = {}
    for partner in PARTNERS:
        folder = AGENCY_EXPORTS / partner["key"]
        event_path = partner_event_path(partner["key"])
        report_path = folder / "bus_bunching_report.txt"
        if event_path.exists():
            partner_stats[partner["key"]] = load_event_export(event_path, routes, partner["key"])
        elif report_path.exists():
            partner_stats[partner["key"]] = parse_standard_report(report_path)
    return partner_stats


def load_weather_exports() -> dict[str, dict]:
    weather = {}
    for partner in PARTNERS:
        folder = AGENCY_EXPORTS / partner["key"]
        history = read_weather_file(folder / "weather_history.csv")
        forecast = read_weather_file(folder / "weather_forecast.csv")
        if history or forecast:
            weather[partner["key"]] = {
                "history": history,
                "forecast": forecast,
            }
    return weather


def count_csv_rows(path: Path) -> int:
    if not path.exists():
        return 0
    with path.open(newline="", encoding="utf-8-sig") as f:
        reader = csv.reader(f)
        next(reader, None)
        return sum(1 for _ in reader)


def load_gtfs_profile(gtfs_dir: Path) -> dict:
    if not gtfs_dir.exists():
        return {}
    agency_rows = list(read_csv(gtfs_dir / "agency.txt")) if (gtfs_dir / "agency.txt").exists() else []
    agency = agency_rows[0] if agency_rows else {}
    route_type_counts = Counter()
    route_count = 0
    routes_path = gtfs_dir / "routes.txt"
    if routes_path.exists():
        for row in read_csv(routes_path):
            route_count += 1
            route_type_counts[row.get("route_type", "")] += 1
    return {
        "agency_name": agency.get("agency_name", ""),
        "agency_url": agency.get("agency_url", ""),
        "agency_timezone": agency.get("agency_timezone", ""),
        "routes": route_count,
        "route_types": route_type_counts,
        "trips": count_csv_rows(gtfs_dir / "trips.txt"),
        "stops": count_csv_rows(gtfs_dir / "stops.txt"),
        "scheduled_stop_arrivals": count_csv_rows(gtfs_dir / "stop_times.txt"),
        "source": str(gtfs_dir),
    }


def load_gtfs_profiles() -> dict[str, dict]:
    profiles = {}
    for partner in PARTNERS:
        profile = load_gtfs_profile(partner_gtfs_dir(partner["key"]))
        if profile:
            profiles[partner["key"]] = profile
    return profiles


def partner_gtfs_dir(partner_key: str) -> Path:
    canonical = AGENCY_EXPORTS / partner_key / "gtfs"
    if canonical.exists():
        return canonical
    root_fallbacks = {
        "madison-metro": ROOT / "mmt_gtfs",
        "appalcart": ROOT / "appalcart_gtfs",
    }
    fallback = root_fallbacks.get(partner_key)
    if fallback and fallback.exists():
        return fallback
    return canonical


def route_display_label(row: dict) -> str:
    return (
        str(row.get("route_short_name") or "").strip()
        or str(row.get("route_long_name") or "").strip()
        or str(row.get("route_id") or "").strip()
        or "Route"
    )


def route_color(value: object, index: int) -> str:
    text = str(value or "").strip().lstrip("#")
    if re.fullmatch(r"[0-9A-Fa-f]{6}", text):
        color = f"#{text.upper()}"
        if color != "#FFFFFF":
            return color
    return ROUTE_COLOR_PALETTE[index % len(ROUTE_COLOR_PALETTE)]


def event_period(value: object) -> str:
    text = str(value or "").strip()
    match = re.match(r"^(\d{1,2})", text)
    if not match:
        return "Unknown"
    hour = int(match.group(1))
    if 6 <= hour < 10:
        return "AM peak"
    if 10 <= hour < 15:
        return "Midday"
    if 15 <= hour < 19:
        return "PM peak"
    if 19 <= hour < 24:
        return "Evening"
    return "Overnight"


def downsample_points(points: list[tuple[float, float]], limit: int = 320) -> list[list[float]]:
    if len(points) <= limit:
        return [[lat, lon] for lat, lon in points]
    step = max(1, math.ceil(len(points) / limit))
    sampled = points[::step]
    if sampled[-1] != points[-1]:
        sampled.append(points[-1])
    return [[lat, lon] for lat, lon in sampled]


def route_overlay_available(partner_key: str) -> bool:
    gtfs_dir = partner_gtfs_dir(partner_key)
    required = [
        partner_event_path(partner_key),
        gtfs_dir / "routes.txt",
        gtfs_dir / "trips.txt",
        gtfs_dir / "shapes.txt",
    ]
    return all(path.exists() for path in required)


def build_route_overlay_payload(partner_key: str, include_madison_route80: bool = False) -> dict:
    gtfs_dir = partner_gtfs_dir(partner_key)
    events_path = partner_event_path(partner_key)
    routes_path = gtfs_dir / "routes.txt"
    trips_path = gtfs_dir / "trips.txt"
    shapes_path = gtfs_dir / "shapes.txt"
    if not route_overlay_available(partner_key):
        return {
            "available": False,
            "route_segments": [],
            "event_bins": [],
            "route_options": [],
            "period_options": [],
            "summary": {},
        }

    routes: dict[str, dict] = {}
    route_ids_by_label: dict[str, list[str]] = defaultdict(list)
    for index, row in enumerate(read_csv(routes_path)):
        route_id = str(row.get("route_id") or "").strip()
        if not route_id:
            continue
        label = route_display_label(row)
        routes[route_id] = {
            "label": label,
            "name": str(row.get("route_long_name") or "").strip(),
            "color": route_color(row.get("route_color"), index),
        }
        route_ids_by_label[label].append(route_id)

    affected_route_ids: set[str] = set()
    observed_labels: set[str] = set()
    dates: set[str] = set()
    event_bins: Counter[tuple[tuple[str, str, float, float], str, str]] = Counter()
    stop_meta: dict[tuple[str, str, float, float], dict] = {}
    total_events = 0

    audit = Counter()
    for row in read_csv(events_path):
        if partner_key == "madison-metro":
            row_scope = madison_row_scope(row)
            audit[row_scope] += 1
            if row_scope in {"school_route_excluded", "default_headway_excluded"}:
                continue
            if row_scope == "route_80_separated" and not include_madison_route80:
                continue
            if row_scope not in {"operational", "route_80_separated"}:
                continue
        total_events += 1
        route_id = str(row.get("route_id") or "").strip()
        route_label = str(row.get("route_label") or "").strip()
        if route_id in routes:
            route_label = routes[route_id]["label"]
            affected_route_ids.add(route_id)
        elif route_label in route_ids_by_label:
            route_id = route_ids_by_label[route_label][0]
            affected_route_ids.add(route_id)
        if route_label:
            observed_labels.add(route_label)
        if row.get("event_date"):
            dates.add(str(row.get("event_date")))

        lat = to_float(row.get("stop_lat"), default=math.nan)
        lon = to_float(row.get("stop_lon"), default=math.nan)
        if math.isnan(lat) or math.isnan(lon):
            continue
        stop_id = str(row.get("stop_id") or "").strip()
        stop_name = str(row.get("stop_name") or stop_id or "Stop").strip()
        stop_key = (stop_id, stop_name, round(lat, 6), round(lon, 6))
        stop_meta[stop_key] = {
            "stop_id": stop_id,
            "stop_name": stop_name,
            "lat": lat,
            "lon": lon,
        }
        event_bins[(stop_key, route_label or "Route unknown", event_period(row.get("event_hour")))] += 1

    shape_counts: Counter[tuple[str, str, str]] = Counter()
    for row in read_csv(trips_path):
        route_id = str(row.get("route_id") or "").strip()
        shape_id = str(row.get("shape_id") or "").strip()
        if route_id in affected_route_ids and shape_id:
            shape_counts[(route_id, str(row.get("direction_id") or "").strip(), shape_id)] += 1

    chosen_shapes: dict[str, dict] = {}
    by_route_direction: dict[tuple[str, str], list[tuple[str, int]]] = defaultdict(list)
    for (route_id, direction_id, shape_id), count in shape_counts.items():
        by_route_direction[(route_id, direction_id)].append((shape_id, count))
    for route_id in sorted(affected_route_ids, key=lambda value: routes.get(value, {}).get("label", value)):
        chosen_for_route = 0
        for (shape_route_id, direction_id), choices in sorted(by_route_direction.items()):
            if shape_route_id != route_id or chosen_for_route >= 2:
                continue
            shape_id, _count = max(choices, key=lambda item: item[1])
            chosen_shapes[shape_id] = {"route_id": route_id, "direction_id": direction_id}
            chosen_for_route += 1

    selected_shape_ids = set(chosen_shapes)
    shape_points: dict[str, list[tuple[int, float, float]]] = defaultdict(list)
    if selected_shape_ids:
        for row in read_csv(shapes_path):
            shape_id = str(row.get("shape_id") or "").strip()
            if shape_id not in selected_shape_ids:
                continue
            lat = to_float(row.get("shape_pt_lat"), default=math.nan)
            lon = to_float(row.get("shape_pt_lon"), default=math.nan)
            if math.isnan(lat) or math.isnan(lon):
                continue
            sequence = to_int(row.get("shape_pt_sequence"))
            shape_points[shape_id].append((sequence, lat, lon))

    route_segments = []
    for shape_id, meta in chosen_shapes.items():
        ordered = sorted(shape_points.get(shape_id, []), key=lambda item: item[0])
        if len(ordered) < 2:
            continue
        route_id = meta["route_id"]
        route_info = routes.get(route_id, {})
        route_segments.append({
            "route": route_info.get("label", route_id),
            "routeId": route_id,
            "direction": meta.get("direction_id", ""),
            "color": route_info.get("color", "#2f6f9f"),
            "points": downsample_points([(lat, lon) for _seq, lat, lon in ordered]),
        })

    location_totals: Counter[tuple[str, str, float, float]] = Counter()
    for (stop_key, _route_label, _period), count in event_bins.items():
        location_totals[stop_key] += count
    keep_locations = set(location_totals)
    marker_bins = []
    periods = set()
    for (stop_key, route_label, period), count in event_bins.items():
        if stop_key not in keep_locations:
            continue
        meta = stop_meta[stop_key]
        periods.add(period)
        marker_bins.append({
            "key": f"{meta['stop_id']}|{meta['lat']:.6f}|{meta['lon']:.6f}",
            "stopId": meta["stop_id"],
            "stopName": meta["stop_name"],
            "lat": meta["lat"],
            "lon": meta["lon"],
            "route": route_label,
            "period": period,
            "events": count,
        })

    period_order = ["AM peak", "Midday", "PM peak", "Evening", "Overnight", "Unknown"]
    route_options = sorted(observed_labels, key=lambda value: (len(value), value))
    period_options = [period for period in period_order if period in periods]
    sorted_dates = sorted(dates)
    date_range = "No observations yet"
    if len(sorted_dates) >= 2:
        date_range = f"{sorted_dates[0]} to {sorted_dates[-1]}"
    elif sorted_dates:
        date_range = sorted_dates[0]

    return {
        "available": bool(route_segments and marker_bins),
        "route_segments": route_segments,
        "event_bins": marker_bins,
        "route_options": route_options,
        "period_options": period_options,
        "summary": {
            "events": total_events,
            "routes": len(route_options),
            "stops": len(location_totals),
            "dateRange": date_range,
            "routeSegments": len(route_segments),
            "shownStops": len(keep_locations),
            "audit": dict(audit),
        },
    }


def load_data():
    agencies = {}
    for row in read_csv(ROOT / "google_transit" / "agency.txt"):
        agencies[row["agency_id"]] = row

    routes = {}
    agency_routes = defaultdict(set)
    route_type_counts = defaultdict(Counter)
    for row in read_csv(ROOT / "google_transit" / "routes.txt"):
        routes[row["route_id"]] = row
        agency_routes[row["agency_id"]].add(row["route_id"])
        route_type_counts[row["agency_id"]][row.get("route_type", "")] += 1

    trip_agency = {}
    agency_trips = Counter()
    for row in read_csv(ROOT / "google_transit" / "trips.txt"):
        agency_id = routes.get(row["route_id"], {}).get("agency_id")
        if agency_id:
            trip_agency[row["trip_id"]] = agency_id
            agency_trips[agency_id] += 1

    agency_stop_arrivals = Counter()
    agency_stops_served = defaultdict(set)
    for row in read_csv(ROOT / "google_transit" / "stop_times.txt"):
        agency_id = trip_agency.get(row["trip_id"])
        if agency_id:
            agency_stop_arrivals[agency_id] += 1
            agency_stops_served[agency_id].add(row["stop_id"])

    event_stats = defaultdict(empty_stats)

    for row in read_csv(ROOT / "bus_bunching_events.csv"):
        agency_id = routes.get(row["route_id"], {}).get("agency_id", "unknown")
        stats = event_stats[agency_id]
        stats["events"] += 1
        stats["dates"].add(row["event_date"])
        stats["routes"].add(row["route_label"])
        stats["stops"].add(row["stop_id"])
        stats["route_counts"][row["route_label"]] += 1
        stop_key = (row["stop_id"], row["stop_name"])
        stats["stop_counts"][stop_key] += 1
        stats["stop_routes"][stop_key].add(row["route_label"])
        stats["hour_counts"][row["event_hour"]] += 1
        if row.get("stop_lat") and row.get("stop_lon"):
            stats["stop_points"][stop_key] = {
                "lat": float(row["stop_lat"]),
                "lon": float(row["stop_lon"]),
                "name": row["stop_name"],
                "stop_id": row["stop_id"],
            }

    model = {
        "rows": 0,
        "dates": set(),
        "scheduled_arrivals": 0,
        "cleaned_cases": 0,
        "routes": set(),
    }
    model_path = ROOT / "parameter_model_final" / "model_ready_dataset.csv"
    if model_path.exists():
        for row in read_csv(model_path):
            model["rows"] += 1
            model["dates"].add(row["Service date"])
            model["routes"].add(row["Route"])
            model["scheduled_arrivals"] += int(float(row["Scheduled stop arrivals"] or 0))
            model["cleaned_cases"] += int(float(row["Deduped bunching episodes"] or 0))

    scored = {
        "validation_cases": 0,
        "validation_arrivals": 0,
        "top_decile_cases": 0,
        "top_decile_arrivals": 0,
    }
    scored_path = ROOT / "bus_bunching_model_final" / "bus_bunching_model_scored.csv"
    if scored_path.exists():
        for row in read_csv(scored_path):
            if row.get("Validation split", "").lower() == "validation":
                cases = int(float(row["Deduped bunching episodes"] or 0))
                arrivals = int(float(row["Scheduled stop arrivals"] or 0))
                scored["validation_cases"] += cases
                scored["validation_arrivals"] += arrivals
                if row.get("Risk decile") == "10":
                    scored["top_decile_cases"] += cases
                    scored["top_decile_arrivals"] += arrivals

    return {
        "agencies": agencies,
        "routes": routes,
        "agency_routes": agency_routes,
        "route_type_counts": route_type_counts,
        "agency_trips": agency_trips,
        "agency_stop_arrivals": agency_stop_arrivals,
        "agency_stops_served": agency_stops_served,
        "event_stats": event_stats,
        "partner_stats": load_partner_exports(routes),
        "weather_exports": load_weather_exports(),
        "gtfs_profiles": load_gtfs_profiles(),
        "model": model,
        "scored": scored,
        "site_artifacts": load_site_artifacts(),
    }


def css() -> str:
    return """
:root {
  --navy: #1f2d3a;
  --blue: #2f6f9f;
  --blue-dark: #1f547a;
  --ink: #1f2933;
  --muted: #607080;
  --paper: #ffffff;
  --soft: #f6f7f9;
  --border: #d6dde3;
  --green: #2d7d59;
  --amber: #b35c00;
  --aqua: #0f766e;
  --plum: #6d4c71;
  --shadow: none;
}

* { box-sizing: border-box; }

body {
  min-height: 100vh;
  margin: 0;
  color: var(--ink);
  background: var(--soft);
  font-family: "Public Sans", "Segoe UI", Arial, sans-serif;
  line-height: 1.55;
}

a { color: inherit; }

.top-header {
  color: var(--ink);
  background: #ffffff;
  border-top: 4px solid var(--blue);
  border-bottom: 1px solid var(--border);
}

.header-inner,
.section-inner {
  width: min(1180px, calc(100% - 2rem));
  margin: 0 auto;
}

.header-inner {
  display: flex;
  min-height: 76px;
  align-items: center;
  justify-content: space-between;
  gap: 16px;
}

.brand-group {
  display: flex;
  align-items: center;
  gap: 14px;
}

.brand-title {
  font-size: 1.05rem;
  font-weight: 750;
}

.brand-subtitle {
  margin-top: 2px;
  color: var(--muted);
  font-size: 0.82rem;
}

.nav-link {
  color: var(--blue);
  font-size: 0.9rem;
  font-weight: 700;
  text-decoration: none;
}

.nav-link:hover { text-decoration: underline; }

.hero {
  color: var(--ink);
  background: #ffffff;
  border-bottom: 1px solid var(--border);
}

.hero .section-inner {
  display: grid;
  min-height: 0;
  padding: 2rem 0;
  align-items: start;
  gap: 2rem;
}

.hero-content { max-width: 870px; }

.eyebrow {
  margin: 0 0 0.75rem;
  color: var(--muted);
  font-size: 0.78rem;
  font-weight: 800;
  letter-spacing: 0.14em;
  text-transform: uppercase;
}

h1 {
  margin: 0;
  font-size: clamp(1.75rem, 3vw, 2.35rem);
  line-height: 1.15;
}

.hero p:last-child {
  max-width: 780px;
  margin: 0.65rem 0 0;
  color: var(--muted);
  font-size: 1rem;
}

main { padding: 1.5rem 0 3rem; }

.section {
  margin-top: 1.5rem;
}

.section:first-child { margin-top: 0; }

.section-heading {
  margin-bottom: 1rem;
}

.section-heading h2 {
  margin: 0;
  color: var(--navy);
  font-size: clamp(1.45rem, 3vw, 2rem);
}

.section-heading p {
  max-width: 820px;
  margin: 0.35rem 0 0;
  color: var(--muted);
}

.agency-grid {
  display: grid;
  grid-template-columns: repeat(2, minmax(0, 1fr));
  gap: 1rem;
}

.agency-card,
.panel,
.metric,
.definition,
.bar-chart,
.map-panel,
.table-panel {
  background: var(--paper);
  border: 1px solid var(--border);
  border-radius: 4px;
  box-shadow: none;
}

.agency-card {
  display: flex;
  min-height: 150px;
  padding: 1rem;
  flex-direction: column;
  text-decoration: none;
  border-top: 4px solid var(--blue);
  transition: transform 160ms ease, box-shadow 160ms ease, border-color 160ms ease;
}

.agency-card:hover {
  transform: none;
  border-top-color: var(--blue-dark);
  box-shadow: var(--shadow);
}

.agency-card:focus-visible {
  outline: 3px solid rgba(29, 112, 184, 0.35);
  outline-offset: 4px;
}

.card-kicker,
.status {
  font-size: 0.72rem;
  font-weight: 800;
  letter-spacing: 0.08em;
  text-transform: uppercase;
}

.card-kicker { color: var(--muted); }

.status {
  display: inline-flex;
  width: fit-content;
  padding: 0.28rem 0.48rem;
  color: #0b4f32;
  background: #e8f4ee;
  border-radius: 3px;
}

.status.pending { color: #6f3b00; background: #fff1d6; }
.status.profile { color: #4b3a52; background: #efe7f1; }

.card-top {
  display: flex;
  justify-content: space-between;
  gap: 0.75rem;
  align-items: flex-start;
}

.agency-card h3 {
  margin: 1.1rem 0 0.4rem;
  color: var(--navy);
  font-size: 1.28rem;
  line-height: 1.25;
}

.agency-card p {
  margin: 0;
  color: var(--muted);
  font-size: 0.93rem;
}

.card-stats {
  display: grid;
  grid-template-columns: repeat(2, minmax(0, 1fr));
  gap: 0.6rem;
  margin: 1.1rem 0;
}

.mini-stat strong {
  display: block;
  color: var(--ink);
  font-size: 1.05rem;
}

.mini-stat span {
  color: var(--muted);
  font-size: 0.76rem;
}

.card-action {
  display: flex;
  margin-top: auto;
  align-items: center;
  justify-content: space-between;
  color: var(--blue);
  font-weight: 750;
}

.arrow { transition: transform 160ms ease; }
.agency-card:hover .arrow { transform: translateX(4px); }

.metrics-grid {
  display: grid;
  grid-template-columns: repeat(4, minmax(0, 1fr));
  gap: 1rem;
}

.metric {
  padding: 0.9rem;
  min-height: 104px;
}

.metric span {
  display: block;
  color: var(--muted);
  font-size: 0.78rem;
  font-weight: 750;
  letter-spacing: 0.06em;
  text-transform: uppercase;
}

.metric strong {
  display: block;
  margin-top: 0.35rem;
  color: var(--navy);
  font-size: clamp(1.35rem, 2.4vw, 1.75rem);
  line-height: 1.05;
}

.metric small {
  display: block;
  margin-top: 0.45rem;
  color: var(--muted);
}

.two-col {
  display: grid;
  grid-template-columns: minmax(0, 1.15fr) minmax(300px, 0.85fr);
  gap: 1rem;
  align-items: start;
}

.panel { padding: 1.25rem; }

.panel h2,
.panel h3,
.bar-chart h3,
.table-panel h3,
.map-panel h3,
.chart-panel h3 {
  margin: 0 0 0.65rem;
  color: var(--navy);
}

.panel p {
  color: var(--muted);
  margin: 0.45rem 0 0;
}

.definition-grid {
  display: grid;
  grid-template-columns: repeat(3, minmax(0, 1fr));
  gap: 1rem;
}

.definition {
  padding: 1rem;
}

.definition h3 {
  margin: 0 0 0.4rem;
  color: var(--navy);
}

.definition p {
  margin: 0;
  color: var(--muted);
  font-size: 0.94rem;
}

.bar-chart,
.table-panel,
.map-panel,
.chart-panel {
  padding: 1rem;
}

.table-panel {
  max-width: 100%;
  overflow-x: auto;
}

.prediction-feature {
  padding: 1.25rem;
  background: #ffffff;
  border: 2px solid rgba(47, 111, 159, 0.28);
  border-left: 6px solid var(--blue);
}

.prediction-feature .eyebrow {
  margin-bottom: 0.4rem;
  color: var(--blue-dark);
}

.prediction-feature h2 {
  margin: 0;
  color: var(--navy);
  font-size: clamp(1.55rem, 3vw, 2.1rem);
}

.prediction-feature p {
  max-width: 880px;
  margin: 0.55rem 0 0;
  color: var(--ink);
}

.prediction-feature .snapshot-grid {
  margin-top: 1rem;
}

.prediction-tables {
  grid-template-columns: 1fr;
  align-items: stretch;
}

.tab-list {
  display: inline-flex;
  flex-wrap: wrap;
  gap: 0.35rem;
  padding: 0.35rem;
  background: #e9f0f3;
  border: 1px solid var(--border);
  border-radius: 6px;
}

.tab-button {
  min-height: 2.5rem;
  padding: 0.58rem 0.85rem;
  color: var(--ink);
  background: transparent;
  border: 1px solid transparent;
  border-radius: 4px;
  font: inherit;
  font-weight: 750;
  cursor: pointer;
}

.tab-button[aria-selected="true"] {
  color: var(--navy);
  background: #ffffff;
  border-color: var(--border);
  box-shadow: 0 1px 2px rgba(16, 47, 78, 0.08);
}

.tab-panel[hidden] {
  display: none;
}

.prediction-map-layout {
  display: grid;
  grid-template-columns: minmax(0, 2fr) minmax(260px, 1fr);
  gap: 1rem;
  align-items: stretch;
}

.prediction-map-card {
  padding: 1rem;
}

.prediction-map {
  display: block;
  width: 100%;
  height: min(58vh, 560px);
  min-height: 380px;
  background: #eef4f7;
  border: 1px solid var(--border);
  border-radius: 8px;
}

.prediction-map-fallback[hidden] {
  display: none;
}

.prediction-route-controls {
  margin-bottom: 1rem;
}

.prediction-route-controls label {
  display: inline-flex;
  min-height: 2.5rem;
  align-items: center;
  gap: 0.5rem;
  cursor: pointer;
}

.prediction-route-controls input {
  width: 1rem;
  height: 1rem;
  accent-color: var(--blue);
}

.prediction-route-controls fieldset {
  min-width: 0;
  margin: 0.5rem 0 0;
  padding: 0.5rem 0.75rem;
  border: 1px solid var(--border);
  border-radius: 6px;
}

.prediction-route-controls fieldset[hidden] {
  display: none;
}

.prediction-route-options {
  display: flex;
  flex-wrap: wrap;
  gap: 0 1rem;
}

.route-color-key {
  width: 1.25rem;
  border-top: 3px solid;
}

.prediction-map-list {
  display: grid;
  gap: 0.6rem;
  margin: 0.75rem 0 0;
  padding: 0;
  list-style: none;
}

.prediction-map-list li {
  padding: 0.7rem;
  background: #f7fafc;
  border: 1px solid var(--border);
  border-radius: 6px;
}

.priority-chip {
  display: inline-flex;
  width: fit-content;
  margin-bottom: 0.3rem;
  padding: 0.18rem 0.42rem;
  color: #ffffff;
  background: var(--blue);
  border-radius: 3px;
  font-size: 0.73rem;
  font-weight: 800;
  letter-spacing: 0.04em;
  text-transform: uppercase;
}

.priority-chip.high { background: #a93d33; }
.priority-chip.medium { background: #9a5b00; }
.priority-chip.monitor { background: var(--blue); }

.visual-image {
  display: block;
  width: 100%;
  height: auto;
  border: 1px solid var(--border);
  background: #ffffff;
}

.visual-link {
  display: inline-flex;
  width: fit-content;
  margin-top: 0.8rem;
  padding: 0.62rem 0.85rem;
  align-items: center;
  justify-content: center;
  color: #ffffff;
  background: var(--blue);
  border: 1px solid var(--blue-dark);
  border-radius: 4px;
  font-weight: 700;
  line-height: 1.2;
  text-decoration: none;
}

.visual-link:hover {
  background: var(--blue-dark);
  text-decoration: none;
}

.visual-link.secondary {
  color: var(--blue);
  background: #ffffff;
  border-color: var(--border);
}

.visual-link.secondary:hover {
  color: #ffffff;
  background: var(--blue-dark);
  border-color: var(--blue-dark);
}

.visual-link:focus-visible {
  outline: 3px solid rgba(29, 112, 184, 0.35);
  outline-offset: 3px;
}

.bar-row {
  display: grid;
  grid-template-columns: minmax(84px, 0.34fr) minmax(0, 1fr) minmax(74px, auto);
  gap: 0.7rem;
  align-items: center;
  margin: 0.58rem 0;
  font-size: 0.9rem;
}

.bar-label {
  overflow-wrap: anywhere;
  font-weight: 700;
}

.bar-track {
  height: 12px;
  overflow: hidden;
  background: #e7eef5;
  border-radius: 999px;
}

.bar-fill {
  height: 100%;
  min-width: 2px;
  background: var(--blue);
}

.bar-value {
  color: var(--muted);
  text-align: right;
  font-variant-numeric: tabular-nums;
}

.map-svg {
  display: block;
  width: 100%;
  min-height: 300px;
  background: #e9f0f3;
  border: 1px solid var(--border);
  border-radius: 8px;
}

.route-map-panel {
  padding: 0;
  overflow: hidden;
}

.route-map-workspace {
  display: grid;
  grid-template-columns: minmax(0, 2fr) minmax(280px, 1fr);
  gap: 1rem;
  align-items: stretch;
}

.route-map-side {
  display: flex;
  flex-direction: column;
  gap: 0.75rem;
  min-height: 100%;
}

.route-map-side h2,
.route-map-side p {
  margin: 0;
}

.watchlist {
  display: grid;
  gap: 0.7rem;
  margin: 0;
  padding: 0;
  list-style: none;
}

.watchlist li {
  padding: 0.75rem;
  background: #f7fafc;
  border: 1px solid var(--border);
  border-radius: 6px;
}

.watchlist strong,
.watchlist span,
.watchlist small {
  display: block;
}

.watchlist span {
  margin-top: 0.3rem;
  color: var(--ink);
}

.watchlist small {
  margin-top: 0.32rem;
  color: var(--muted);
  line-height: 1.35;
}

.route-map-toolbar {
  display: flex;
  flex-wrap: wrap;
  gap: 0.85rem;
  padding: 1rem;
  align-items: end;
  background: #ffffff;
  border-bottom: 1px solid var(--border);
}

.route-map-control {
  display: grid;
  gap: 0.25rem;
  min-width: 180px;
}

.route-map-control span {
  color: var(--muted);
  font-size: 0.74rem;
  font-weight: 800;
  letter-spacing: 0.06em;
  text-transform: uppercase;
}

.route-map-control select {
  min-height: 2.45rem;
  padding: 0.55rem 2rem 0.55rem 0.65rem;
  color: var(--ink);
  background: #ffffff;
  border: 1px solid var(--border);
  border-radius: 4px;
  font: inherit;
}

.route-map-stats {
  margin-left: auto;
  color: var(--muted);
  font-size: 0.88rem;
}

.route-map-canvas {
  width: 100%;
  height: min(68vh, 720px);
  min-height: 460px;
  background: #e9f0f3;
}

.route-map-actions {
  display: flex;
  flex-wrap: wrap;
  gap: 0.65rem;
  margin-top: 1rem;
}

.map-note {
  margin: 0.6rem 0 0;
  color: var(--muted);
  font-size: 0.85rem;
}

.snapshot-grid {
  display: grid;
  grid-template-columns: repeat(3, minmax(0, 1fr));
  gap: 0.8rem;
}

.game-day-grid {
  display: grid;
  grid-template-columns: repeat(2, minmax(0, 1fr));
  gap: 1rem;
}

.event-card h3 {
  font-size: 1.1rem;
}

.event-card strong {
  color: var(--navy);
  font-size: 1.25rem;
}

.snapshot-item {
  min-height: 90px;
  padding: 0.85rem;
  background: #f7fafc;
  border: 1px solid var(--border);
  border-radius: 8px;
}

.snapshot-item span {
  display: block;
  color: var(--muted);
  font-size: 0.74rem;
  font-weight: 800;
  letter-spacing: 0.06em;
  text-transform: uppercase;
}

.snapshot-item strong {
  display: block;
  margin-top: 0.3rem;
  color: var(--navy);
  font-size: 1.24rem;
  line-height: 1.15;
}

.snapshot-item small {
  display: block;
  margin-top: 0.35rem;
  color: var(--muted);
}

.status-dot {
  display: inline-block;
  width: 0.72rem;
  height: 0.72rem;
  margin-right: 0.35rem;
  background: var(--amber);
  border-radius: 999px;
}

.status-dot.fresh { background: var(--green); }
.status-dot.recent { background: var(--blue); }

.svg-chart {
  display: block;
  width: 100%;
  height: auto;
  min-height: 240px;
  background: #fbfdff;
  border: 1px solid var(--border);
  border-radius: 8px;
}

.chart-legend {
  display: flex;
  flex-wrap: wrap;
  gap: 0.75rem;
  margin: 0.55rem 0 0;
  color: var(--muted);
  font-size: 0.84rem;
}

.legend-swatch {
  display: inline-block;
  width: 0.85rem;
  height: 0.85rem;
  margin-right: 0.3rem;
  vertical-align: -0.12rem;
  border-radius: 2px;
}

.heatmap {
  display: grid;
  gap: 3px;
  overflow-x: auto;
  padding: 0.25rem 0 0.1rem;
}

.heatmap.route-hour { grid-template-columns: minmax(72px, 0.8fr) repeat(24, minmax(22px, 1fr)); }
.heatmap.weekday-hour { grid-template-columns: minmax(88px, 0.8fr) repeat(24, minmax(22px, 1fr)); }

.heat-cell,
.heat-label {
  min-height: 24px;
  padding: 0.22rem 0.28rem;
  border-radius: 4px;
  font-size: 0.74rem;
  text-align: center;
}

.heat-label {
  color: var(--muted);
  font-weight: 750;
  text-align: left;
}

.heat-head {
  color: var(--muted);
  font-size: 0.68rem;
  font-weight: 750;
  text-align: center;
}

.heat-cell {
  color: #102f4e;
  background: #edf3f8;
  font-variant-numeric: tabular-nums;
}

.full-span { grid-column: 1 / -1; }

table {
  width: 100%;
  border-collapse: collapse;
  font-size: 0.91rem;
}

th,
td {
  padding: 0.68rem 0.55rem;
  border-bottom: 1px solid var(--border);
  text-align: left;
  vertical-align: top;
  overflow-wrap: anywhere;
}

th {
  color: var(--navy);
  font-size: 0.76rem;
  letter-spacing: 0.07em;
  text-transform: uppercase;
}

td.num { text-align: right; font-variant-numeric: tabular-nums; }

.callout {
  padding: 1rem;
  color: #4e3200;
  background: #fff5dc;
  border: 1px solid #f0d48f;
  border-radius: 8px;
}

.footer {
  padding: 1.4rem 1rem;
  color: var(--muted);
  background: #ffffff;
  border-top: 1px solid var(--border);
  font-size: 0.84rem;
  text-align: center;
}

@media (max-width: 1020px) {
  .agency-grid,
  .metrics-grid { grid-template-columns: repeat(2, minmax(0, 1fr)); }
  .two-col,
  .route-map-workspace,
  .prediction-map-layout { grid-template-columns: 1fr; }
  .game-day-grid { grid-template-columns: 1fr; }
}

@media (max-width: 640px) {
  .header-inner { align-items: flex-start; flex-direction: column; padding: 0.85rem 0; }
  .agency-grid,
  .metrics-grid,
  .definition-grid,
  .snapshot-grid { grid-template-columns: 1fr; }
  .hero .section-inner { min-height: 310px; }
  .bar-row { grid-template-columns: minmax(76px, 0.45fr) minmax(0, 1fr) minmax(58px, auto); }
  .route-map-toolbar { align-items: stretch; }
  .route-map-control { width: 100%; }
  .route-map-stats { width: 100%; margin-left: 0; }
  .route-map-canvas { height: 62vh; min-height: 380px; }
}

@media (prefers-reduced-motion: reduce) {
  .agency-card,
  .arrow { transition: none; }
}
""".strip()


def header(active: str | None = None) -> str:
    back = ""
    if active:
        back = '<a class="nav-link" href="../index.html">All agencies</a>'
    return f"""
<header class="top-header">
  <div class="header-inner">
    <div class="brand-group">
      <div>
        <div class="brand-title">U.S. Department of Transportation</div>
        <div class="brand-subtitle">Volpe Center IP3 Transit Analytics</div>
      </div>
    </div>
    {back}
  </div>
</header>
""".strip()


def page_shell(
    title: str,
    description: str,
    body: str,
    active: str | None = None,
    head_extra: str = "",
    body_extra: str = "",
) -> str:
    css_href = "../assets/styles.css" if active else "assets/styles.css"
    return f"""<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8">
  <meta name="viewport" content="width=device-width, initial-scale=1.0">
  <meta name="robots" content="noindex, nofollow">
  <meta name="description" content="{safe(description)}">
  <title>{safe(title)}</title>
  <link rel="stylesheet" href="{css_href}">
  {head_extra}
</head>
<body>
  <div class="site-shell">
    {header(active)}
    {body}
    <footer class="footer">Internal IP3 bus-bunching prototype. Generated from local analysis exports.</footer>
  </div>
  {body_extra}
</body>
</html>
"""


def metric(label: str, value: str, note: str = "", value_id: str = "", note_id: str = "") -> str:
    value_attr = f' id="{safe(value_id)}"' if value_id else ""
    note_attr = f' id="{safe(note_id)}"' if note_id else ""
    return f"""
<div class="metric">
  <span>{safe(label)}</span>
  <strong{value_attr}>{safe(value)}</strong>
  <small{note_attr}>{safe(note)}</small>
</div>
""".strip()


def bar_chart(title: str, rows: list[tuple[str, int]], empty: str, note: str = "") -> str:
    if not rows:
        return f"""
<section class="bar-chart">
  <h3>{safe(title)}</h3>
  <p class="map-note">{safe(empty)}</p>
</section>
""".strip()
    note_html = f'<p class="map-note">{safe(note)}</p>' if note else ""
    maximum = max(value for _, value in rows) or 1
    bars = []
    for label, value in rows:
        width = max(2, value / maximum * 100)
        bars.append(f"""
  <div class="bar-row">
    <div class="bar-label">{safe(label)}</div>
    <div class="bar-track" aria-hidden="true"><div class="bar-fill" style="width: {width:.1f}%"></div></div>
    <div class="bar-value">{fmt_int(value)}</div>
  </div>""")
    return f"""
<section class="bar-chart">
  <h3>{safe(title)}</h3>
  {''.join(bars)}
  {note_html}
</section>
""".strip()


def hour_chart(hours: Counter) -> str:
    rows = []
    for hour in range(24):
        label = f"{hour:02d}:00"
        rows.append((label, hours.get(label, 0)))
    return bar_chart("Stop-level observations by hour", rows, "No hourly bus-bunching observations are available yet.")


def table(
    title: str,
    headers: list[str],
    rows: list[list[object]],
    empty: str,
    title_id: str = "",
    body_id: str = "",
) -> str:
    if not rows:
        if body_id:
            head = "".join(f"<th>{safe(h)}</th>" for h in headers)
            title_attr = f' id="{safe(title_id)}"' if title_id else ""
            body_attr = f' id="{safe(body_id)}"' if body_id else ""
            return f"""
<section class="table-panel">
  <h3{title_attr}>{safe(title)}</h3>
  <table>
    <thead><tr>{head}</tr></thead>
    <tbody{body_attr}><tr><td colspan="{len(headers)}">{safe(empty)}</td></tr></tbody>
  </table>
</section>
""".strip()
        return f"""
<section class="table-panel">
  <h3>{safe(title)}</h3>
  <p class="map-note">{safe(empty)}</p>
</section>
""".strip()

    head = "".join(f"<th>{safe(h)}</th>" for h in headers)
    body_rows = []
    for row in rows:
        cells = []
        for value in row:
            cls = ' class="num"' if isinstance(value, (int, float)) else ""
            display = fmt_int(value) if isinstance(value, (int, float)) else safe(value)
            cells.append(f"<td{cls}>{display}</td>")
        body_rows.append(f"<tr>{''.join(cells)}</tr>")
    title_attr = f' id="{safe(title_id)}"' if title_id else ""
    body_attr = f' id="{safe(body_id)}"' if body_id else ""
    return f"""
<section class="table-panel">
  <h3{title_attr}>{safe(title)}</h3>
  <table>
    <thead><tr>{head}</tr></thead>
    <tbody{body_attr}>{''.join(body_rows)}</tbody>
  </table>
</section>
""".strip()


def map_svg(markers: list[dict]) -> str:
    if not markers:
        return """
<section class="map-panel">
  <h3>Top location map</h3>
  <div class="callout">Agency-specific stop locations are not available in the current local bus-bunching files.</div>
</section>
""".strip()

    lats = [m["lat"] for m in markers]
    lons = [m["lon"] for m in markers]
    lat_min, lat_max = min(lats), max(lats)
    lon_min, lon_max = min(lons), max(lons)
    if lat_min == lat_max:
        lat_min -= 0.01
        lat_max += 0.01
    if lon_min == lon_max:
        lon_min -= 0.01
        lon_max += 0.01

    pad = 44
    width = 720
    height = 390
    max_events = max(m["events"] for m in markers) or 1

    circles = []
    labels = []
    for index, marker in enumerate(markers):
        x = pad + (marker["lon"] - lon_min) / (lon_max - lon_min) * (width - 2 * pad)
        y = height - pad - (marker["lat"] - lat_min) / (lat_max - lat_min) * (height - 2 * pad)
        radius = 6 + (marker["events"] / max_events) * 16
        circles.append(
            f'<circle cx="{x:.1f}" cy="{y:.1f}" r="{radius:.1f}" fill="#1d70b8" '
            f'fill-opacity="0.72" stroke="#ffffff" stroke-width="2">'
            f'<title>{safe(marker["name"])} - {fmt_int(marker["events"])} observations</title></circle>'
        )
        if index < 5:
            label_y = max(16, y - radius - 8)
            labels.append(
                f'<text x="{x:.1f}" y="{label_y:.1f}" text-anchor="middle" '
                f'font-size="12" fill="#102f4e" font-weight="700">{safe(marker["short_name"])}</text>'
            )

    return f"""
<section class="map-panel">
  <h3>Top location map</h3>
  <svg class="map-svg" viewBox="0 0 {width} {height}" role="img" aria-label="Map of top bus-bunching locations">
    <rect x="0" y="0" width="{width}" height="{height}" fill="#e9f0f3"></rect>
    <path d="M82 42 C118 92 107 137 137 175 C169 216 146 270 193 331" fill="none" stroke="#c6d6df" stroke-width="28" stroke-linecap="round" opacity="0.7"></path>
    <path d="M272 52 C310 118 281 166 327 216 C369 261 356 312 405 352" fill="none" stroke="#d5dde3" stroke-width="10" stroke-linecap="round"></path>
    <path d="M70 312 C177 288 293 302 426 255 C527 220 600 154 657 92" fill="none" stroke="#d5dde3" stroke-width="8" stroke-linecap="round"></path>
    {''.join(circles)}
    {''.join(labels)}
  </svg>
  <p class="map-note">Larger markers have more stop-level observations.</p>
</section>
""".strip()


def fmt_decimal(value: object, digits: int = 1, suffix: str = "") -> str:
    try:
        number = float(value)
    except (TypeError, ValueError):
        return "n/a"
    if math.isnan(number):
        return "n/a"
    return f"{number:.{digits}f}{suffix}"


def freshness_text(status: str | None) -> tuple[str, str]:
    if status == "fresh":
        return "Fresh", "fresh"
    if status == "recent":
        return "Recent", "recent"
    if status == "not_available":
        return "Not available", ""
    return "Historical snapshot", ""


def snapshot_item(label: str, value: str, note: str = "", status: str | None = None, value_id: str = "") -> str:
    dot = ""
    if status is not None:
        _, klass = freshness_text(status)
        dot = f'<span class="status-dot {klass}" aria-hidden="true"></span>'
    value_attr = f' id="{safe(value_id)}"' if value_id else ""
    return f"""
<div class="snapshot-item">
  <span>{safe(label)}</span>
  <strong{value_attr}>{dot}{safe(value)}</strong>
  <small>{safe(note)}</small>
</div>
""".strip()


def latest_snapshot_panel(summary: dict) -> str:
    weather = summary.get("weather_now") or {}
    feed_label, _ = freshness_text(summary.get("feed_freshness"))
    weather_label, _ = freshness_text(weather.get("status"))
    weather_parts = []
    if weather.get("temperature") is not None:
        weather_parts.append(f"{fmt_decimal(weather.get('temperature'), 1)} F")
    if weather.get("wind_speed") is not None:
        weather_parts.append(f"{fmt_decimal(weather.get('wind_speed'), 1)} mph wind")
    if weather.get("description"):
        weather_parts.append(str(weather.get("description")))
    weather_value = ", ".join(weather_parts) if weather_parts else "Not available"

    return f"""
<section class="section panel">
  <h2>Latest Feed Snapshot</h2>
  <div class="snapshot-grid">
    {snapshot_item("GTFS-RT status", feed_label, summary.get("latest_gtfs_rt_observation") or "No latest observation timestamp", summary.get("feed_freshness"))}
    {snapshot_item("Latest model hour", summary.get("latest_model_hour") or "n/a", "Most recent aggregated route-hour")}
    {snapshot_item("Last-hour cases", fmt_int(summary.get("last_hour_cleaned_cases")), "Cleaned bus bunching cases")}
    {snapshot_item("Last-24-hour cases", fmt_int(summary.get("last_24h_cleaned_cases")), "Cleaned bus bunching cases")}
    {snapshot_item("Routes monitored", fmt_int(summary.get("routes_monitored")), "Routes with current route-hour history")}
    {snapshot_item("Weather status", weather_label, weather_value, weather.get("status"))}
  </div>
  <p class="map-note">Aggregated only. No raw GTFS-RT, vehicle IDs, or trip IDs.</p>
</section>
""".strip()


def svg_daily_trend(rows: list[dict[str, str]]) -> str:
    if not rows:
        return empty_chart("Daily trend", "No daily cleaned-case trend artifact is available yet.")
    rows = rows[-21:]
    width, height = 760, 310
    left, right, top, bottom = 56, 28, 26, 56
    plot_w = width - left - right
    plot_h = height - top - bottom
    cases = [to_float(row.get("cleaned_cases")) for row in rows]
    rates = [to_float(row.get("rate_per_100")) for row in rows]
    max_cases = max(cases) or 1
    max_rate = max(rates) or 1
    bar_w = max(8, plot_w / max(len(rows), 1) * 0.58)
    points = []
    bars = []
    labels = []
    for index, row in enumerate(rows):
        x = left + (index + 0.5) * plot_w / len(rows)
        bar_h = cases[index] / max_cases * plot_h
        y = top + plot_h - bar_h
        bars.append(
            f'<rect x="{x - bar_w / 2:.1f}" y="{y:.1f}" width="{bar_w:.1f}" height="{bar_h:.1f}" fill="#1d70b8" opacity="0.78">'
            f'<title>{safe(row.get("service_date"))}: {fmt_int(cases[index])} cleaned cases, {fmt_decimal(rates[index], 2)} per 100</title></rect>'
        )
        rate_y = top + plot_h - rates[index] / max_rate * plot_h
        points.append(f"{x:.1f},{rate_y:.1f}")
        if index in {0, len(rows) - 1}:
            labels.append(
                f'<text x="{x:.1f}" y="{height - 22}" text-anchor="middle" font-size="12" fill="#5d6a76">{safe(row.get("service_date", "")[5:])}</text>'
            )
    return f"""
<section class="chart-panel">
  <h3>Daily cleaned bus bunching trend</h3>
  <svg class="svg-chart" viewBox="0 0 {width} {height}" role="img" aria-label="Daily cleaned bus bunching cases and rate">
    <line x1="{left}" y1="{top + plot_h}" x2="{width - right}" y2="{top + plot_h}" stroke="#b8c5cf"></line>
    <line x1="{left}" y1="{top}" x2="{left}" y2="{top + plot_h}" stroke="#b8c5cf"></line>
    {''.join(bars)}
    <polyline points="{' '.join(points)}" fill="none" stroke="#0f766e" stroke-width="3"></polyline>
    {''.join(labels)}
    <text x="{left}" y="18" font-size="12" fill="#5d6a76">Bars: cleaned cases</text>
    <text x="{width - right}" y="18" text-anchor="end" font-size="12" fill="#5d6a76">Line: rate per 100 scheduled stop arrivals</text>
  </svg>
  <div class="chart-legend"><span><span class="legend-swatch" style="background:#1d70b8"></span>Cleaned cases</span><span><span class="legend-swatch" style="background:#0f766e"></span>Rate per 100</span></div>
</section>
""".strip()


def svg_weather_overlay(rows: list[dict[str, str]]) -> str:
    usable = [row for row in rows if row.get("temperature") not in (None, "")]
    if not usable:
        return empty_chart("Weather context overlay", "No overlapping weather values are available for the current KCM route-hour artifact.")
    rows = usable[-48:]
    width, height = 760, 300
    left, right, top, bottom = 56, 28, 26, 52
    plot_w = width - left - right
    plot_h = height - top - bottom
    rates = [to_float(row.get("rate_per_100")) for row in rows]
    temps = [to_float(row.get("temperature")) for row in rows]
    max_rate = max(rates) or 1
    min_temp, max_temp = min(temps), max(temps)
    temp_range = max(max_temp - min_temp, 1)
    bar_w = max(5, plot_w / max(len(rows), 1) * 0.62)
    bars = []
    temp_points = []
    for index, row in enumerate(rows):
        x = left + (index + 0.5) * plot_w / len(rows)
        rate_h = rates[index] / max_rate * plot_h
        bars.append(
            f'<rect x="{x - bar_w / 2:.1f}" y="{top + plot_h - rate_h:.1f}" width="{bar_w:.1f}" height="{rate_h:.1f}" fill="#6d4c71" opacity="0.72">'
            f'<title>{safe(row.get("timestamp_hour"))}: {fmt_decimal(rates[index], 2)} per 100, {fmt_decimal(temps[index], 1)} F</title></rect>'
        )
        temp_y = top + plot_h - (temps[index] - min_temp) / temp_range * plot_h
        temp_points.append(f"{x:.1f},{temp_y:.1f}")
    return f"""
<section class="chart-panel">
  <h3>Weather context overlay</h3>
  <svg class="svg-chart" viewBox="0 0 {width} {height}" role="img" aria-label="Hourly bunching rate and temperature">
    <line x1="{left}" y1="{top + plot_h}" x2="{width - right}" y2="{top + plot_h}" stroke="#b8c5cf"></line>
    <line x1="{left}" y1="{top}" x2="{left}" y2="{top + plot_h}" stroke="#b8c5cf"></line>
    {''.join(bars)}
    <polyline points="{' '.join(temp_points)}" fill="none" stroke="#b35c00" stroke-width="3"></polyline>
    <text x="{left}" y="18" font-size="12" fill="#5d6a76">Bars: bunching rate</text>
    <text x="{width - right}" y="18" text-anchor="end" font-size="12" fill="#5d6a76">Line: temperature</text>
    <text x="{left}" y="{height - 20}" font-size="12" fill="#5d6a76">{safe(rows[0].get("timestamp_hour", ""))}</text>
    <text x="{width - right}" y="{height - 20}" text-anchor="end" font-size="12" fill="#5d6a76">{safe(rows[-1].get("timestamp_hour", ""))}</text>
  </svg>
  <p class="map-note">Weather is context, not causal attribution.</p>
</section>
""".strip()


def empty_chart(title: str, message: str) -> str:
    return f"""
<section class="chart-panel">
  <h3>{safe(title)}</h3>
  <div class="callout">{safe(message)}</div>
</section>
""".strip()


def visual_source_dir(partner_key: str) -> Path:
    configured = os.environ.get("IP3_VISUAL_ROOT")
    if configured:
        return Path(configured) / partner_key
    canonical = AGENCY_EXPORTS / partner_key / "visuals"
    if (canonical / "top_routes.png").exists():
        return canonical
    nested = AGENCY_EXPORTS / partner_key / "visuals" / "visuals"
    if nested.exists():
        return nested
    return AGENCY_EXPORTS / partner_key / "visuals"


def visual_exists(partner_key: str, filename: str) -> bool:
    return (visual_source_dir(partner_key) / filename).exists()


def visual_url(partner_key: str, filename: str, active: bool = True) -> str:
    prefix = "../" if active else ""
    return f"{prefix}assets/data/{safe(partner_key)}/visuals/{SNAPSHOT_ID}/{safe(filename)}"


def image_panel(partner_key: str, title: str, filename: str, note: str = "") -> str:
    if not visual_exists(partner_key, filename):
        return empty_chart(title, f"{filename} is not available yet.")
    note_html = f'<p class="map-note">{safe(note)}</p>' if note else ""
    return f"""
<section class="chart-panel">
  <h3>{safe(title)}</h3>
  <img class="visual-image" src="{visual_url(partner_key, filename)}" alt="{safe(title)}">
  {note_html}
</section>
""".strip()


def map_asset_panel(partner_key: str) -> str:
    if visual_exists(partner_key, "top_stop_locations_map.html"):
        link = (
            f'<a class="visual-link" href="{visual_url(partner_key, "top_stop_locations_map.html")}" '
            'target="_blank" rel="noopener noreferrer">Open full interactive map</a>'
        )
        return f"""
<section class="chart-panel">
  <h3>Top stop location map</h3>
  <p class="map-note">Open the interactive map to view stop locations and observation counts.</p>
  {link}
</section>
""".strip()
    return empty_chart("Top stop location map", "The interactive stop location map is not available yet.")


def route_overlay_panel(partner_key: str) -> str:
    if route_overlay_available(partner_key):
        return f"""
<section class="chart-panel">
  <h3>Routes and Bunching Events</h3>
  <p class="map-note">Review observed bunching locations together with the GTFS route alignments.</p>
  <a class="visual-link" href="{safe(partner_key)}-route-map.html?snapshot={SNAPSHOT_ID}">Open route overlay map</a>
</section>
""".strip()
    return empty_chart("Routes and Bunching Events", "Route geometry is not available for this agency yet.")


def event_export_context(summary: dict, partner_key: str) -> str:
    source_name = {
        "appalcart": "AppalCART",
        "madison-metro": "Madison Metro Transit",
    }.get(partner_key, "the agency")
    if partner_key == "madison-metro":
        detail = (
            f"The filtered Madison operational view covers {safe(summary['date_range'])}: "
            f"{fmt_int(summary['events'])} stop-level observations across "
            f"{fmt_int(summary['routes_affected'])} routes and {fmt_int(summary['stops_affected'])} stops."
        )
        note = "Dates with zero bars mean no filtered operational bunching was observed for that service date."
    else:
        detail = (
            f"The current file covers {safe(summary['date_range'])}: {fmt_int(summary['events'])} "
            f"stop-level observations across {fmt_int(summary['routes_affected'])} routes and "
            f"{fmt_int(summary['stops_affected'])} stops."
        )
        note = "A close bus pair can be counted at multiple downstream stops if it remains bunched along the route."
    return f"""
<section class="section panel">
  <h2>Historical Evidence</h2>
  <p>{detail}</p>
  <p class="map-note">Counts are stop-level observations from {safe(source_name)}. {safe(note)}</p>
</section>
""".strip()


def heatmap_chart(
    title: str,
    rows: list[dict[str, str]],
    row_key: str,
    row_order: list[str],
    class_name: str,
    value_key: str = "cleaned_cases",
) -> str:
    if not rows:
        return empty_chart(title, f"No {title.lower()} artifact is available yet.")
    lookup = {}
    max_value = 0.0
    for row in rows:
        row_label = str(row.get(row_key, ""))
        hour = to_int(row.get("hour"))
        value = to_float(row.get(value_key))
        lookup[(row_label, hour)] = row
        max_value = max(max_value, value)
    max_value = max_value or 1
    cells = ['<div class="heat-head"></div>']
    cells.extend(f'<div class="heat-head">{hour}</div>' for hour in range(24))
    for label in row_order:
        cells.append(f'<div class="heat-label">{safe(label)}</div>')
        for hour in range(24):
            row = lookup.get((label, hour), {})
            value = to_float(row.get(value_key))
            alpha = 0.08 + 0.82 * (value / max_value)
            color = "#ffffff" if alpha > 0.52 else "#102f4e"
            title_text = (
                f"{label} {hour:02d}:00 - {fmt_int(value)} cleaned cases; "
                f"{fmt_decimal(row.get('rate_per_100'), 2)} per 100"
            )
            display = fmt_int(value) if value > 0 else ""
            cells.append(
                f'<div class="heat-cell" style="background: rgba(29, 112, 184, {alpha:.2f}); color: {color}" title="{safe(title_text)}">{display}</div>'
            )
    return f"""
<section class="chart-panel full-span">
  <h3>{safe(title)}</h3>
  <div class="heatmap {safe(class_name)}">
    {''.join(cells)}
  </div>
  <p class="map-note">Darker cells mean more cleaned cases. Hover for rate per 100 scheduled arrivals.</p>
</section>
""".strip()


def event_trend_chart(summary: dict, partner_key: str = "") -> str:
    rows = sorted(summary["date_counts"].items())
    if not rows:
        return empty_chart("Daily stop-level observations", "No daily observations are available.")
    if partner_key == "madison-metro":
        parsed_rows = []
        for value, count in rows:
            try:
                parsed_rows.append((date.fromisoformat(value), count))
            except ValueError:
                parsed_rows = []
                break
        if parsed_rows:
            counts_by_date = {value.isoformat(): count for value, count in parsed_rows}
            start = min(value for value, _count in parsed_rows)
            end = max(value for value, _count in parsed_rows)
            rows = []
            current = start
            while current <= end:
                key = current.isoformat()
                rows.append((key, counts_by_date.get(key, 0)))
                current += timedelta(days=1)
    width, height = 1040, 420
    left, right, top, bottom = 78, 32, 42, 92
    plot_w = width - left - right
    plot_h = height - top - bottom
    max_value = max(value for _, value in rows) or 1
    bar_w = max(14, min(34, plot_w / len(rows) * 0.6))
    bars = []
    labels = []
    grid_lines = []
    tick_values = [0, round(max_value / 2), max_value]
    for value in tick_values:
        y = top + plot_h - value / max_value * plot_h
        grid_lines.append(
            f'<line x1="{left}" y1="{y:.1f}" x2="{width - right}" y2="{y:.1f}" stroke="#d9e2ea" stroke-dasharray="4 4"></line>'
            f'<text x="{left - 10}" y="{y + 4:.1f}" text-anchor="end" font-size="12" fill="#607080">{fmt_int(value)}</text>'
        )
    label_step = max(1, math.ceil(len(rows) / 36))
    for index, (day_text, value) in enumerate(rows):
        x = left + (index + 0.5) * plot_w / len(rows)
        h = value / max_value * plot_h
        y = top + plot_h - h
        title_text = (
            f"{day_text}: {fmt_int(value)} stop-level observations"
            if value else f"{day_text}: no filtered operational bunching observed"
        )
        bars.append(
            f'<rect x="{x - bar_w / 2:.1f}" y="{y:.1f}" width="{bar_w:.1f}" height="{h:.1f}" fill="#2f6f9f">'
            f'<title>{safe(title_text)}</title></rect>'
        )
        if value:
            labels.append(f'<text x="{x:.1f}" y="{max(top + 12, y - 7):.1f}" text-anchor="middle" font-size="11" fill="#1f2933">{fmt_int(value)}</text>')
        if index % label_step == 0 or index == len(rows) - 1:
            labels.append(
                f'<text x="{x:.1f}" y="{height - 32}" text-anchor="end" font-size="12" fill="#607080" transform="rotate(-45 {x:.1f} {height - 32})">{safe(day_text[5:].replace("-", "/"))}</text>'
            )
    campus_note = ""
    if partner_key == "madison-metro":
        sep2_count = summary["date_counts"].get("2026-09-02")
        if sep2_count:
            campus_note = (
                f" Wednesday, Sep. 2 was the first day of UW-Madison classes; "
                f"the current export includes {fmt_int(sep2_count)} stop-level observations that day."
            )
        else:
            campus_note = (
                " Wednesday, Sep. 2 was the first day of UW-Madison classes; use that date as a "
                "before-and-after marker for campus travel patterns. The current event export starts after Sep. 2."
            )
    return f"""
<section class="chart-panel">
  <h3>Daily observations</h3>
  <svg class="svg-chart" viewBox="0 0 {width} {height}" role="img" aria-label="Daily stop-level observations">
    {''.join(grid_lines)}
    <line x1="{left}" y1="{top + plot_h}" x2="{width - right}" y2="{top + plot_h}" stroke="#b8c5cf"></line>
    <line x1="{left}" y1="{top}" x2="{left}" y2="{top + plot_h}" stroke="#b8c5cf"></line>
    <text x="{left}" y="20" font-size="13" fill="#607080">Stop-level observations by service date</text>
    {''.join(bars)}
    {''.join(labels)}
  </svg>
  <p class="map-note">Shows filtered stop-level observations by service date. For Madison, zero means no filtered operational bunching was observed that day.{safe(campus_note)}</p>
</section>
""".strip()


def event_route_hour_heatmap(summary: dict, limit: int = 8) -> str:
    route_order = [route for route, _ in summary["top_routes"][:limit]]
    if not route_order:
        return empty_chart("Route-hour concentration", "No route-hour observations are available.")
    maximum = max(summary["route_hour_counts"].values() or [1])
    cells = ['<div class="heat-head"></div>']
    cells.extend(f'<div class="heat-head">{hour}</div>' for hour in range(24))
    for route in route_order:
        cells.append(f'<div class="heat-label">{safe(route)}</div>')
        for hour in range(24):
            label = f"{hour:02d}:00"
            value = summary["route_hour_counts"].get((route, label), 0)
            alpha = 0.06 + 0.84 * (value / maximum)
            color = "#ffffff" if alpha > 0.52 else "#1f2933"
            display = fmt_int(value) if value >= maximum * 0.18 else ""
            cells.append(
                f'<div class="heat-cell" style="background: rgba(47, 111, 159, {alpha:.2f}); color: {color}" title="{safe(route)} {label}: {fmt_int(value)} observations">{display}</div>'
            )
    return f"""
<section class="chart-panel full-span">
  <h3>Route-hour concentration</h3>
  <div class="heatmap route-hour">
    {''.join(cells)}
  </div>
  <p class="map-note">Stop-level observations. Darker cells mean more repeated detections.</p>
</section>
""".strip()


def kcm_route_detail_rows(summary: dict, limit: int = 10) -> list[list[object]]:
    rows = []
    for route, total in summary["top_routes"][:limit]:
        route_stops = [
            ((stop_id, stop_name), count)
            for (r, stop_id, stop_name), count in summary["route_stop_counts"].items()
            if r == route
        ]
        route_hours = [
            (hour, count)
            for (r, hour), count in summary["route_hour_counts"].items()
            if r == route
        ]
        top_stop, top_stop_count = ("", 0)
        if route_stops:
            (stop_id, stop_name), top_stop_count = max(route_stops, key=lambda item: item[1])
            top_stop = stop_name or stop_id
        top_hour, top_hour_count = ("", 0)
        if route_hours:
            top_hour, top_hour_count = max(route_hours, key=lambda item: item[1])
        rows.append([route, total, top_stop, top_stop_count, top_hour, top_hour_count])
    return rows


def kcm_route_direction_rows(summary: dict, limit: int = 12) -> list[list[object]]:
    rows = []
    for (route, direction), count in summary["route_direction_counts"].most_common(limit):
        rows.append([route, direction, count])
    return rows


def kcm_peak_window_rows(summary: dict, limit: int = 10) -> list[list[object]]:
    rows = []
    for (date, hour), count in summary["date_hour_counts"].most_common(limit):
        rows.append([date, hour, len(summary["date_hour_routes"].get((date, hour), set())), count])
    return rows


def kcm_event_sections(summary: dict) -> str:
    severity_order = ["0-1 min", "1-2 min", "2-4 min", "4-6 min", "6+ min"]
    severity_rows = [(label, summary["severity_bins"].get(label, 0)) for label in severity_order]
    route_detail = table(
        "Top routes: where and when",
        ["Route", "Observations", "Top stop", "At stop", "Top hour", "At hour"],
        kcm_route_detail_rows(summary),
        "No route detail available.",
    )
    route_direction = table(
        "Top route-directions",
        ["Route", "Direction", "Observations"],
        kcm_route_direction_rows(summary),
        "No route-direction detail available.",
    )
    peak_windows = table(
        "Highest dates and hours",
        ["Date", "Hour", "Routes", "Observations"],
        kcm_peak_window_rows(summary),
        "No date-hour detail available.",
    )
    stop_table = table(
        "Top stop locations",
        ["Stop", "Stop ID", "Routes affected", "Observations"],
        summary["top_stops"][:10],
        "No stop-level locations are available.",
        body_id="top-stops-body" if partner_key == "appalcart" else "",
    )
    top_stop_bar_rows = [
        (f"{stop_name} [{stop_id}]", count)
        for stop_name, stop_id, _route_count, count in summary["top_stops"][:10]
    ]
    return f"""
<section class="section two-col">
  {event_trend_chart(summary)}
  {bar_chart("Bunching severity", severity_rows, "No bunching severity detail available.")}
</section>

<section class="section">
  {event_route_hour_heatmap(summary)}
</section>

<section class="section two-col">
  {peak_windows}
  {route_direction}
</section>

<section class="section">
  {route_detail}
</section>

<section class="section">
  {stop_table}
</section>
""".strip()


def event_export_sections(summary: dict, partner_key: str) -> str:
    severity_order = ["0-1 min", "1-2 min", "2-4 min", "4-6 min", "6+ min"]
    severity_rows = [(label, summary["severity_bins"].get(label, 0)) for label in severity_order]
    route_direction = table(
        "Top route-directions",
        ["Route", "Direction", "Observations"],
        kcm_route_direction_rows(summary),
        "No route-direction detail available.",
    )
    route_detail = table(
        "Top routes: where and when",
        ["Route", "Observations", "Top stop", "At stop", "Top hour", "At hour"],
        kcm_route_detail_rows(summary),
        "No route detail available.",
    )
    peak_windows = table(
        "Highest dates and hours",
        ["Date", "Hour", "Routes", "Observations"],
        kcm_peak_window_rows(summary),
        "No date-hour detail available.",
    )
    stop_table = table(
        "Top stop locations",
        ["Stop", "Stop ID", "Routes affected", "Observations"],
        summary["top_stops"][:10],
        "No stop-level locations are available.",
        body_id="top-stops-body",
    )
    if not summary["events"]:
        return event_export_context(summary, partner_key) + empty_chart(
            "Historical observations", "No stop-level observations are present in the supplied snapshot."
        )
    top_stop_bar_rows = [
        (f"{stop_name} [{stop_id}]", count)
        for stop_name, stop_id, _route_count, count in summary["top_stops"][:10]
    ]
    hourly_panel = (
        image_panel(
            partner_key,
            "Bunching by hour",
            "bunching_by_hour.png",
            "Shows when observations concentrate during the service day. Use the tallest bars to target schedule review, dispatch monitoring, or field follow-up.",
        )
        if visual_exists(partner_key, "bunching_by_hour.png")
        else hour_chart(summary["hour_counts"])
    )
    route_panel = (
        image_panel(
            partner_key,
            "Top routes",
            "top_routes.png",
            "Ranks routes by stop-level observations. Higher counts indicate where bus-bunching prediction should focus first in the current export.",
        )
        if visual_exists(partner_key, "top_routes.png")
        else bar_chart("Stop-level observations by route", summary["top_routes"], "No route-level observations available.")
    )
    route_direction_panel = (
        image_panel(
            partner_key,
            "Top route-directions",
            "top_route_directions.png",
            "Splits route totals by GTFS direction_id, which helps separate inbound and outbound patterns when the same route has different operating conditions by direction.",
        )
        if visual_exists(partner_key, "top_route_directions.png")
        else route_direction
    )
    stop_map_panel = (
        map_asset_panel(partner_key)
        if summary["markers"] and visual_exists(partner_key, "top_stop_locations.png")
        else map_svg(summary["markers"])
    )
    stop_chart_panel = (
        image_panel(
            partner_key,
            "Top stops",
            "top_stops.png",
            "Ranks stops and intersections by repeated observations. These are useful candidates for field review, stop-area operations checks, or schedule timing review.",
        )
        if visual_exists(partner_key, "top_stops.png")
        else bar_chart("Top stops by observation count", top_stop_bar_rows, "No stop-level locations are available.")
    )
    return f"""
{event_export_context(summary, partner_key)}

<section class="section">
  {event_trend_chart(summary, partner_key)}
</section>

<section class="section">
  {hourly_panel}
</section>

<section class="section two-col">
  {route_panel}
  {bar_chart("Bunching severity", severity_rows, "No bunching severity detail available.", "Bunching severity shows how close the buses were compared with the bunching threshold. Larger values mean the buses were closer together.")}
</section>

<section class="section">
  {image_panel(partner_key, "Route-hour heatmap", "route_hour_heatmap.png", "Rows are routes and columns are hours of day. Hotter cells show route and hour combinations with more repeated stop-level observations.") if visual_exists(partner_key, "route_hour_heatmap.png") else event_route_hour_heatmap(summary)}
</section>

<section class="section two-col">
  {route_direction_panel}
  {peak_windows}
</section>

<section class="section two-col">
  {route_overlay_panel(partner_key)}
  {stop_map_panel}
</section>

<section class="section">
  {stop_chart_panel}
</section>

<section class="section">
  {route_detail}
</section>

<section class="section">
  {stop_table}
</section>
""".strip()


def route_hour_order(rows: list[dict[str, str]], limit: int = 10) -> list[str]:
    totals: Counter[str] = Counter()
    for row in rows:
        totals[str(row.get("route", ""))] += to_float(row.get("cleaned_cases"))
    return [route for route, _ in totals.most_common(limit)]


def weekday_order(rows: list[dict[str, str]]) -> list[str]:
    preferred = ["Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday", "Sunday"]
    present = {str(row.get("weekday", "")) for row in rows}
    return [day for day in preferred if day in present]


def geojson_corridor_map(geojson: dict) -> str:
    features = geojson.get("features") or []
    markers = []
    rows = []
    for feature in features[:20]:
        props = feature.get("properties") or {}
        coords = (feature.get("geometry") or {}).get("coordinates") or []
        if len(coords) >= 2:
            markers.append(
                {
                    "lon": to_float(coords[0]),
                    "lat": to_float(coords[1]),
                    "name": props.get("corridor_name") or props.get("stop_name") or "Stop",
                    "short_name": str(props.get("corridor_name") or "Stop").split("&")[0].strip()[:18],
                    "events": to_int(props.get("stop_level_observations")),
                }
            )
        rows.append(
            [
                props.get("corridor_name") or props.get("stop_name") or "Stop",
                props.get("stop_id") or "",
                to_int(props.get("routes_affected")),
                to_int(props.get("stop_level_observations")),
            ]
        )
    return f"""
<section class="section two-col">
  {map_svg(markers)}
  {table("Top corridors", ["Stop/corridor", "Stop ID", "Routes affected", "Stop-level observations"], rows[:8], "No top corridor artifact is available yet.")}
</section>
""".strip()


def kcm_operations_sections(data: dict) -> str:
    artifacts = data["site_artifacts"]["kcm"]
    summary = artifacts.get("summary") or {}
    daily = artifacts.get("daily_trend") or []
    route_hour = artifacts.get("route_hour_heatmap") or []
    weekday_hour = artifacts.get("weekday_hour_heatmap") or []
    severity = artifacts.get("severity_distribution") or []
    weather = artifacts.get("weather_overlay") or []
    top_corridors = artifacts.get("top_corridors") or {"features": []}

    if not any([summary, daily, route_hour, weekday_hour, severity, weather, top_corridors.get("features")]):
        return """
<section class="section panel">
  <h2>Hourly Snapshot Artifacts</h2>
  <div class="callout">Run export_ip3_site_snapshots.py to create public-safe KCM data artifacts for the expanded operations charts.</div>
</section>
""".strip()

    route_rows = route_hour_order(route_hour, 10)
    severity_rows = [
        (row.get("severity_bin", ""), to_int(row.get("stop_level_observations")))
        for row in severity
    ]

    return f"""
{latest_snapshot_panel(summary)}

<section class="section two-col">
  {svg_daily_trend(daily)}
  {svg_weather_overlay(weather)}
</section>

<section class="section two-col">
  {heatmap_chart("Route-hour concentration", route_hour, "route", route_rows, "route-hour")}
  {heatmap_chart("Day-of-week and hour concentration", weekday_hour, "weekday", weekday_order(weekday_hour), "weekday-hour")}
</section>

<section class="section two-col">
  {bar_chart("Bunching severity", severity_rows, "No severity artifact is available yet.")}
  <section class="panel">
    <h2>Recurring vs Candidate Non-Recurring</h2>
    <p><strong>Recurring:</strong> route-hour patterns that appear repeatedly.</p>
    <p><strong>Candidate non-recurring:</strong> recent spikes above the usual pattern, with weather or advisory context when available.</p>
  </section>
</section>

{geojson_corridor_map(top_corridors)}
""".strip()


def summarize_stats(data, partner, stats: dict, include_service: bool) -> dict:
    top_stops = []
    markers = []
    for (stop_id, stop_name), count in stats["stop_counts"].most_common(12):
        point = stats["stop_points"].get((stop_id, stop_name))
        route_count = len(stats["stop_routes"][(stop_id, stop_name)])
        top_stops.append([stop_name, stop_id, route_count, count])
        if point:
            short_name = str(stop_name).split("&")[0].strip()
            if len(short_name) > 18:
                short_name = short_name[:16] + ".."
            markers.append({
                "lat": point["lat"],
                "lon": point["lon"],
                "name": stop_name,
                "short_name": short_name,
                "events": count,
            })

    dates = sorted(stats["dates"])
    if len(dates) >= 2:
        date_range = f"{dates[0]} to {dates[-1]}"
    elif dates:
        date_range = dates[0]
    else:
        date_range = "No observations yet"

    agency_id = partner["agency_id"]
    gtfs_profile = data.get("gtfs_profiles", {}).get(partner["key"], {})
    if gtfs_profile:
        service_routes = gtfs_profile.get("routes")
        trips = gtfs_profile.get("trips")
        stop_arrivals = gtfs_profile.get("scheduled_stop_arrivals")
        stops_served = gtfs_profile.get("stops")
        route_types = gtfs_profile.get("route_types", Counter())
    else:
        service_routes = len(data["agency_routes"][agency_id]) if include_service and agency_id else None
        trips = data["agency_trips"][agency_id] if include_service and agency_id else None
        stop_arrivals = data["agency_stop_arrivals"][agency_id] if include_service and agency_id else None
        stops_served = len(data["agency_stops_served"][agency_id]) if include_service and agency_id else None
        route_types = data["route_type_counts"][agency_id] if include_service and agency_id else Counter()

    return {
        "routes": service_routes,
        "trips": trips,
        "stop_arrivals": stop_arrivals,
        "stops_served": stops_served,
        "route_types": route_types,
        "events": stats["events"],
        "routes_affected": len(stats["routes"]),
        "stops_affected": len(stats["stops"]),
        "date_range": date_range,
        "top_routes": stats["route_counts"].most_common(8),
        "top_stops": top_stops,
        "hour_counts": stats["hour_counts"],
        "date_counts": stats["date_counts"],
        "date_route_counts": stats["date_route_counts"],
        "date_stop_counts": stats["date_stop_counts"],
        "route_direction_counts": stats["route_direction_counts"],
        "route_hour_counts": stats["route_hour_counts"],
        "route_hour_stop_counts": stats["route_hour_stop_counts"],
        "weekday_route_hour_counts": stats["weekday_route_hour_counts"],
        "weekday_route_hour_stop_counts": stats["weekday_route_hour_stop_counts"],
        "route_hour_dates": stats["route_hour_dates"],
        "weekday_route_hour_dates": stats["weekday_route_hour_dates"],
        "route_stop_counts": stats["route_stop_counts"],
        "date_hour_counts": stats["date_hour_counts"],
        "date_hour_routes": stats["date_hour_routes"],
        "date_route_hour_counts": stats["date_route_hour_counts"],
        "date_route_hour_stop_counts": stats["date_route_hour_stop_counts"],
        "severity_bins": stats["severity_bins"],
        "audit": stats.get("audit", Counter()),
        "scope_note": stats.get("scope_note", ""),
        "markers": markers,
        "stop_points": stats["stop_points"],
        "source_label": stats.get("source_label"),
        "source": stats.get("source"),
        "gtfs_profile": gtfs_profile,
    }


def agency_summary(data, partner):
    partner_export = data["partner_stats"].get(partner["key"])
    if partner_export is not None and (
        partner_export.get("source_label") == "event_csv"
        or partner_export["events"] or partner_export["route_counts"] or partner_export["stop_counts"]
    ):
        return summarize_stats(data, partner, partner_export, include_service=partner["agency_id"] is not None)

    agency_id = partner["agency_id"]
    if agency_id is None:
        return {
            "routes": None,
            "trips": None,
            "stop_arrivals": None,
            "stops_served": None,
            "route_types": Counter(),
            "events": 0,
            "routes_affected": 0,
            "stops_affected": 0,
            "date_range": "Data pending",
            "top_routes": [],
            "top_stops": [],
            "hour_counts": Counter(),
            "date_counts": Counter(),
            "date_route_counts": Counter(),
            "date_stop_counts": Counter(),
            "route_direction_counts": Counter(),
            "route_hour_counts": Counter(),
            "route_hour_stop_counts": Counter(),
            "weekday_route_hour_counts": Counter(),
            "weekday_route_hour_stop_counts": Counter(),
            "route_hour_dates": defaultdict(set),
            "weekday_route_hour_dates": defaultdict(set),
            "route_stop_counts": Counter(),
            "date_hour_counts": Counter(),
            "date_hour_routes": defaultdict(set),
            "date_route_hour_counts": Counter(),
            "date_route_hour_stop_counts": Counter(),
            "severity_bins": Counter(),
            "audit": Counter(),
            "scope_note": "",
            "markers": [],
            "stop_points": {},
            "source_label": None,
            "source": None,
            "gtfs_profile": data.get("gtfs_profiles", {}).get(partner["key"], {}),
        }

    stats = data["event_stats"][agency_id]
    return summarize_stats(data, partner, stats, include_service=True)


def service_text(data, partner, summary) -> str:
    if partner["agency_id"] is None:
        gtfs_profile = summary.get("gtfs_profile") or data.get("gtfs_profiles", {}).get(partner["key"], {})
        if gtfs_profile:
            type_parts = []
            for route_type, count in gtfs_profile.get("route_types", Counter()).most_common():
                type_parts.append(f"{fmt_int(count)} {ROUTE_TYPE_LABELS.get(route_type, 'routes').lower()}")
            types = ", ".join(type_parts) if type_parts else "routes"
            agency_name = gtfs_profile.get("agency_name") or partner["title"]
            agency_url = gtfs_profile.get("agency_url", "")
            return (
                f"{safe(agency_name)}: {fmt_int(gtfs_profile.get('routes'))} routes "
                f"({safe(types)}), {fmt_int(gtfs_profile.get('trips'))} trips, "
                f"{fmt_int(gtfs_profile.get('stops'))} stops, "
                f"{fmt_int(gtfs_profile.get('scheduled_stop_arrivals'))} scheduled stop arrivals. "
                f"{safe(agency_url) if agency_url else ''}"
            )
        if summary.get("events"):
            return "Static summary from uploaded report export."
        return (
            f"{safe(partner['title'])} GTFS and bus-bunching exports have not been added yet."
        )

    agency_row = data["agencies"].get(partner["agency_id"], {})
    type_parts = []
    for route_type, count in summary["route_types"].most_common():
        type_parts.append(f"{fmt_int(count)} {ROUTE_TYPE_LABELS.get(route_type, 'routes').lower()}")
    types = ", ".join(type_parts) if type_parts else "service routes"
    agency_url = agency_row.get("agency_url", "")
    return (
        f"{safe(agency_row.get('agency_name', partner['title']))}: {fmt_int(summary['routes'])} routes "
        f"({safe(types)}), {fmt_int(summary['trips'])} trips, {fmt_int(summary['stops_served'])} stops. "
        f"{safe(agency_url) if agency_url else ''}"
    )


def weather_value(row: dict, field: str, suffix: str = "") -> str:
    value = row.get(field)
    if value in (None, ""):
        return "n/a"
    return f"{fmt_decimal(value, 1)}{suffix}"


def format_weather_time(value: str, partner_key: str) -> str:
    if not value:
        return "n/a"
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError:
        return value
    hour = parsed.hour % 12 or 12
    minute = f"{parsed.minute:02d}"
    ampm = "AM" if parsed.hour < 12 else "PM"
    zone = {"madison-metro": "CT", "appalcart": "ET"}.get(partner_key, "")
    zone_text = f" {zone}" if zone else ""
    return f"{parsed.strftime('%b')} {parsed.day}, {parsed.year} at {hour}:{minute} {ampm}{zone_text}"


def parse_weather_timestamp(row: dict) -> datetime | None:
    value = row.get("timestamp", "")
    if not value:
        return None
    try:
        return datetime.fromisoformat(value)
    except ValueError:
        return None


def current_forecast_rows(forecast: list[dict], limit: int = 6) -> list[dict]:
    now_by_zone = {}
    upcoming = []
    for row in forecast:
        parsed = parse_weather_timestamp(row)
        if not parsed:
            continue
        zone = parsed.tzinfo
        if zone not in now_by_zone:
            now_by_zone[zone] = generation_now(zone) if zone else generation_now()
        if parsed >= now_by_zone[zone]:
            upcoming.append(row)
    return upcoming[:limit]


def weather_panel(data: dict, partner: dict) -> str:
    weather = data.get("weather_exports", {}).get(partner["key"])
    if not weather:
        return ""
    history = sorted(weather.get("history") or [], key=lambda row: row.get("timestamp", ""))
    forecast = sorted(weather.get("forecast") or [], key=lambda row: row.get("timestamp", ""))
    latest = history[-1] if history else {}
    forecast_rows = current_forecast_rows(forecast)
    forecast_table = table(
        "Forecast",
        ["Time", "Temp", "Wind", "Conditions"],
        [
            [
                format_weather_time(row.get("timestamp", ""), partner["key"]),
                weather_value(row, "temperature", " F"),
                weather_value(row, "wind_speed", " mph"),
                row.get("weather_description", "n/a"),
            ]
            for row in forecast_rows
        ],
        "No forecast rows available.",
    )
    return f"""
<section class="section two-col">
  <section class="panel">
    <h2>Weather Context</h2>
    <div class="snapshot-grid">
      {snapshot_item("Latest observed", format_weather_time(latest.get("timestamp", ""), partner["key"]), latest.get("weather_description", "n/a"))}
      {snapshot_item("Temperature", weather_value(latest, "temperature", " F"), "Observed")}
      {snapshot_item("Wind", weather_value(latest, "wind_speed", " mph"), "Observed")}
    </div>
    <p class="map-note">Weather is context for interpretation, not a causal finding.</p>
  </section>
  {forecast_table}
</section>
""".strip()


def prediction_placeholder_panel(partner: dict, summary: dict) -> str:
    if summary.get("events"):
        body = (
            "Next prediction layer: rank the route, hour, and stop combinations "
            "most likely to need attention once a cleaned route-hour summary is available for this agency."
        )
    else:
        body = (
            "Planned prediction layer: rank likely bus-bunching hot spots "
            "after bus-bunching events are available."
        )
    return f"""
<section class="panel prediction-feature">
  <p class="eyebrow">Prediction</p>
  <h2>Bus-Bunching Prediction</h2>
  <p>{safe(body)}</p>
  <p class="map-note">Use as a prioritization screen, not certainty about a specific bus.</p>
</section>
""".strip()


def top_location_detail_for_window(summary: dict, weekday: str, route: str, hour: str) -> dict:
    weekday_stops = [
        ((stop_id, stop_name), count)
        for (day, r, h, stop_id, stop_name), count in summary["weekday_route_hour_stop_counts"].items()
        if day == weekday and r == route and h == hour
    ]
    stop_id = ""
    stop_name = ""
    count = 0
    if weekday_stops:
        (stop_id, stop_name), count = max(weekday_stops, key=lambda item: item[1])
    else:
        all_stops = [
            ((stop_id, stop_name), count)
            for (r, h, stop_id, stop_name), count in summary["route_hour_stop_counts"].items()
            if r == route and h == hour
        ]
        if all_stops:
            (stop_id, stop_name), count = max(all_stops, key=lambda item: item[1])
    if not stop_id and not stop_name:
        return {"label": "Location varies", "count": 0, "stop_id": "", "stop_name": "", "lat": None, "lon": None}
    point = (summary.get("stop_points") or {}).get((stop_id, stop_name))
    return {
        "label": f"{stop_name} [{stop_id}]",
        "count": count,
        "stop_id": stop_id,
        "stop_name": stop_name,
        "lat": point.get("lat") if point else None,
        "lon": point.get("lon") if point else None,
    }


def top_location_for_window(summary: dict, weekday: str, route: str, hour: str) -> tuple[str, int]:
    detail = top_location_detail_for_window(summary, weekday, route, hour)
    return str(detail["label"]), to_int(detail["count"])


def prediction_priority(score: int) -> str:
    if score >= 70:
        return "High"
    if score >= 45:
        return "Medium"
    return "Monitor"


def hour_number(hour_text: object) -> int | None:
    text = str(hour_text or "").strip()
    match = re.match(r"^(\d{1,2})", text)
    if not match:
        return None
    hour = int(match.group(1))
    return hour if 0 <= hour <= 23 else None


def display_time(value: datetime) -> str:
    return value.strftime("%-I:%M %p") if os.name != "nt" else value.strftime("%#I:%M %p")


def iso_week_count(date_values: Iterable[str]) -> int:
    weeks = set()
    for value in date_values:
        try:
            parsed = date.fromisoformat(value)
        except ValueError:
            continue
        year, week, _ = parsed.isocalendar()
        weeks.add((year, week))
    return len(weeks)


def prediction_recency_adjustment(date_values: Iterable[str], target: date, count: int) -> tuple[float, int | None, int, bool]:
    parsed_dates = []
    for value in date_values:
        try:
            parsed_dates.append(date.fromisoformat(value))
        except ValueError:
            continue
    if not parsed_dates:
        return 1.0, None, 0, False
    last_seen = max(parsed_dates)
    days_since = max(0, (target - last_seen).days)
    active_weeks = iso_week_count(value.isoformat() for value in parsed_dates)
    if days_since > PREDICTION_INACTIVE_DROP_DAYS:
        return 0.0, days_since, active_weeks, True
    recency_weight = 0.5 ** (days_since / PREDICTION_HALF_LIFE_DAYS)
    recurrence_weight = min(1.0, active_weeks / PREDICTION_REQUIRED_ACTIVE_WEEKS)
    if count < PREDICTION_MINIMUM_EVENTS:
        recurrence_weight *= 0.5
    return recency_weight * recurrence_weight, days_since, active_weeks, False


def recurring_prediction_items_for_date(
    summary: dict,
    target: date,
    limit: int = 6,
    min_hour: int | None = None,
    only_hour: int | None = None,
) -> list[dict]:
    weekday = target.strftime("%A")
    candidates = [
        ((route, hour), count)
        for (day, route, hour), count in summary["weekday_route_hour_counts"].items()
        if day == weekday
    ]
    basis = f"Same weekday history ({weekday})"
    date_lookup = summary.get("weekday_route_hour_dates", {})
    if not candidates:
        candidates = [((route, hour), count) for (route, hour), count in summary["route_hour_counts"].items()]
        basis = "All recent history"
        date_lookup = summary.get("route_hour_dates", {})
        maximum = max(summary["route_hour_counts"].values() or [1]) or 1
    else:
        maximum = max(summary["weekday_route_hour_counts"].values() or [1]) or 1
    if min_hour is not None:
        candidates = [
            ((route, hour), count)
            for (route, hour), count in candidates
            if (hour_number(hour) is not None and hour_number(hour) >= min_hour)
        ]
    if only_hour is not None:
        candidates = [
            ((route, hour), count)
            for (route, hour), count in candidates
            if hour_number(hour) == only_hour
        ]
    items = []
    scored_candidates = []
    for (route, hour), count in candidates:
        date_key = (weekday, route, hour) if basis.startswith("Same weekday") else (route, hour)
        dates = date_lookup.get(date_key, set())
        recency_weight, days_since, active_weeks, inactive = prediction_recency_adjustment(dates, target, count)
        if inactive:
            continue
        raw_score = (count / maximum) * 100 * recency_weight
        if count < PREDICTION_MINIMUM_EVENTS:
            raw_score = min(raw_score, 44)
        score = min(100, max(1, round(raw_score)))
        scored_candidates.append(((route, hour), count, score, days_since, active_weeks))
    for (route, hour), count, score, days_since, active_weeks in sorted(
        scored_candidates, key=lambda item: (item[2], item[1]), reverse=True
    ):
        location = top_location_detail_for_window(summary, weekday, route, hour)
        location_text = str(location["label"]).lower()
        if route == "B":
            score = min(100, round(score * 1.25))
        if route in MADISON_PILOT_ROUTES and any(term in location_text for term in MADISON_PRIORITY_TERMS):
            score = min(100, max(score, 70, round(score * 1.35)))
        if route in MADISON_PILOT_ROUTES and any(term in location_text for term in MADISON_TERMINAL_TERMS.get(route, ())):
            score = min(44, round(score * 0.35))
        if score <= 0:
            continue
        basis_note = f"same weekday history ({weekday})" if basis.startswith("Same weekday") else "all recent history"
        evidence = "Recurring pattern"
        if days_since is not None and days_since <= 7:
            evidence = "Recently observed"
        if not location["count"]:
            evidence = "Monitor"
        item = {
            "day": target.strftime("%a %b %-d") if os.name != "nt" else target.strftime("%a %b %#d"),
            "date": target.isoformat(),
            "route": route,
            "hour": hour,
            "location": location["label"],
            "stop_id": location["stop_id"],
            "stop_name": location["stop_name"],
            "lat": location["lat"],
            "lon": location["lon"],
            "priority": prediction_priority(score),
            "score": score,
            "score_label": f"{score}/100",
            "evidence": evidence,
            "count": count,
        }
        item["evidence"] = concise_evidence_label(item)
        items.append(item)
        if len(items) >= limit:
            break
    return items


def prediction_rows_from_items(items: list[dict]) -> list[list[object]]:
    return [
        [
            item["day"],
            item["route"],
            item["hour"],
            item["location"],
            item["priority"],
            item["score_label"],
            item["evidence"],
        ]
        for item in items
    ]


def recurring_prediction_rows_for_date(
    summary: dict,
    target: date,
    limit: int = 6,
    min_hour: int | None = None,
) -> list[list[object]]:
    return prediction_rows_from_items(recurring_prediction_items_for_date(summary, target, limit, min_hour))


def upcoming_prediction_rows(summary: dict, start: date, days: int = 4, per_day: int = 2) -> list[list[object]]:
    rows = []
    for offset in range(days):
        target = start + timedelta(days=offset)
        rows.extend(recurring_prediction_rows_for_date(summary, target, limit=per_day))
    return rows


def upcoming_prediction_items(summary: dict, start: date, days: int = 6, per_day: int = 2) -> list[dict]:
    items = []
    for offset in range(days):
        target = start + timedelta(days=offset)
        items.extend(recurring_prediction_items_for_date(summary, target, limit=per_day))
    return items


def display_prediction_date(value: date) -> str:
    return value.strftime("%a %b %-d") if os.name != "nt" else value.strftime("%a %b %#d")


def prediction_priority_class(priority: str) -> str:
    value = priority.lower()
    if value == "high":
        return "high"
    if value == "medium":
        return "medium"
    return "monitor"


def prediction_priority_color(priority: str) -> str:
    if priority == "High":
        return "#a93d33"
    if priority == "Medium":
        return "#9a5b00"
    return "#2f6f9f"


def prediction_map_json_items(items: list[dict], limit: int = 10) -> list[dict]:
    mapped = []
    for item in unique_prediction_map_items(items, limit=limit):
        mapped.append({
            "day": item.get("day", ""),
            "date": item.get("date", ""),
            "route": item.get("route", ""),
            "hour": item.get("hour", ""),
            "location": item.get("location", ""),
            "stopId": item.get("stop_id", ""),
            "stopName": item.get("stop_name", ""),
            "lat": to_float(item.get("lat")),
            "lon": to_float(item.get("lon")),
            "priority": item.get("priority", "Monitor"),
            "score": to_int(item.get("score")),
            "scoreLabel": item.get("score_label", ""),
            "evidence": item.get("evidence", ""),
            "count": to_int(item.get("count")),
        })
    return mapped


def unique_prediction_map_items(items: list[dict], limit: int = 10) -> list[dict]:
    chosen = []
    seen = set()
    for item in sorted(items, key=lambda value: (to_int(value.get("score")), to_int(value.get("count"))), reverse=True):
        lat = item.get("lat")
        lon = item.get("lon")
        if lat in (None, "") or lon in (None, ""):
            continue
        if not math.isfinite(to_float(lat, math.nan)) or not math.isfinite(to_float(lon, math.nan)):
            continue
        key = (item.get("day"), item.get("stop_id"), item.get("route"), item.get("hour"))
        if key in seen:
            continue
        seen.add(key)
        chosen.append(item)
        if len(chosen) >= limit:
            break
    return chosen


def prediction_map_panel(partner: dict, items: list[dict], horizons: dict | None = None, route_segments: list[dict] | None = None) -> str:
    map_items = unique_prediction_map_items(items)
    map_payload = json_for_script(prediction_map_json_items(items))
    horizon_toolbar = ""
    horizon_data = ""
    route_controls = ""
    route_data = ""
    madison_controls = ""
    concise_predictions = partner["key"] == "madison-metro"
    watchlist_date = ""
    if concise_predictions and horizons:
        watchlist_date = (
            '<p id="prediction-map-watchlist-date" class="map-note" aria-live="polite">'
            + safe(horizons["rest-day"]["label"])
            + '</p>'
        )
    if route_segments:
        route_data = f' data-prediction-routes="{safe(json_for_script(route_segments))}"'
        route_colors = {segment["route"]: segment["color"] for segment in route_segments}
        route_options = "".join(
            f'<label><input type="checkbox" data-prediction-route value="{safe(route)}" checked>'
            f'<span class="route-color-key" style="border-color: {safe(route_colors[route])}" aria-hidden="true"></span>'
            f'Route {safe(route)}</label>'
            for route in sorted(route_colors, key=lambda value: (len(value), value))
        )
        route_controls = f"""
    <div class="prediction-route-controls">
      <label><input id="prediction-routes-toggle" type="checkbox" aria-controls="prediction-route-selection" checked>Show routes</label>
      <fieldset id="prediction-route-selection">
        <legend>Routes to display</legend>
        <label><input id="prediction-routes-all" type="checkbox" checked>Select all routes</label>
        <div class="prediction-route-options">{route_options}</div>
        <p class="map-note">Route lines match the history map. Route selection does not hide prediction markers.</p>
      </fieldset>
    </div>
"""
    if partner["key"] == "madison-metro":
        madison_controls = """
    <div class="prediction-view-controls" aria-label="Madison prediction view controls">
      <label><input id="madison-route80-toggle" type="checkbox">Include Route 80</label>
      <fieldset>
        <legend>Madison prediction view</legend>
        <label><input type="radio" name="madison-prediction-mode" value="standard" checked>Standard</label>
        <label><input type="radio" name="madison-prediction-mode" value="ab-combined">A/B Combined</label>
      </fieldset>
    </div>
"""
    if horizons is not None:
        alert_controls = ""
        if partner["key"] in {"appalcart", "madison-metro"}:
            alert_controls = """
      <div class="desktop-alert-controls" style="display:flex;gap:8px;align-items:center;">
        <button id="desktop-alert-toggle" type="button" style="padding:6px 12px;border:1px solid #1f3a5f;border-radius:4px;background:#ffffff;color:#1f3a5f;font-size:13px;font-weight:600;cursor:pointer;">
          Enable desktop alerts
        </button>
        <button id="desktop-alert-test" type="button" hidden style="padding:6px 10px;border:1px solid #d0d7de;border-radius:4px;background:#f6f8fa;color:#24292f;font-size:12px;cursor:pointer;">
          Test alert
        </button>
      </div>
"""
        horizon_data = f' data-prediction-horizons="{safe(json_for_script(horizons))}"'
        horizon_toolbar = f"""
    <div class="route-map-toolbar">
      <label class="route-map-control" for="prediction-horizon">
        <span>Forecast time horizon</span>
        <select id="prediction-horizon" aria-describedby="prediction-map-status">
          <option value="next-hour">Next hour</option>
          <option value="rest-day" selected>Rest of the day</option>
          <option value="rest-week">Rest of the week</option>
        </select>
      </label>
      <p id="prediction-map-status" class="map-note" role="status" aria-live="polite"></p>
      {alert_controls}
    </div>
"""
    lats = [to_float(item.get("lat")) for item in map_items]
    lons = [to_float(item.get("lon")) for item in map_items]
    center_lat, center_lon = partner["map_center"]
    lat_min, lat_max = min(lats or [center_lat - 0.01]), max(lats or [center_lat + 0.01])
    lon_min, lon_max = min(lons or [center_lon - 0.01]), max(lons or [center_lon + 0.01])
    if lat_min == lat_max:
        lat_min -= 0.01
        lat_max += 0.01
    if lon_min == lon_max:
        lon_min -= 0.01
        lon_max += 0.01
    width, height = 760, 420
    pad = 48
    points = []
    list_items = []
    for index, item in enumerate(map_items):
        lat = to_float(item.get("lat"))
        lon = to_float(item.get("lon"))
        x = pad + (lon - lon_min) / (lon_max - lon_min) * (width - 2 * pad)
        y = height - pad - (lat - lat_min) / (lat_max - lat_min) * (height - 2 * pad)
        radius = 9 + to_int(item.get("score")) / 100 * 12
        color = prediction_priority_color(item["priority"])
        label_y = max(18, y - radius - 7)
        points.append(
            f'<circle cx="{x:.1f}" cy="{y:.1f}" r="{radius:.1f}" fill="{color}" fill-opacity="0.84" stroke="#ffffff" stroke-width="2">'
            f'<title>Route {safe(item["route"])} at {safe(item["hour"])}: {safe(item["location"])} ({safe(item["priority"])}, {safe(item["score_label"])})</title></circle>'
            f'<text x="{x:.1f}" y="{label_y:.1f}" text-anchor="middle" font-size="11" fill="#1f2933" font-weight="700">{safe(item["route"])}</text>'
        )
        if index < 6:
            klass = prediction_priority_class(item["priority"])
            item_date = "" if concise_predictions else f'<small>{safe(item["day"])}</small>'
            list_items.append(f"""
<li>
  <span class="priority-chip {safe(klass)}">{safe(item['priority'])}</span>
  <strong>Route {safe(item['route'])} at {safe(item['hour'])}</strong>
  <span>{safe(item['location'])}</span>
  {item_date}
</li>""")
    return f"""
<section class="section prediction-map-layout">
  <div class="panel prediction-map-card">
    <h2>Likely Bunching Locations</h2>
    {horizon_toolbar}
    {madison_controls}
    {route_controls}
    <div id="prediction-map-body" data-initial-prediction-map="{safe(map_payload)}"{horizon_data}{route_data}>
      <div id="prediction-leaflet-map" class="prediction-map" aria-label="Map of likely {safe(partner['title'])} bus-bunching locations"></div>
      <p id="prediction-map-empty" class="callout" hidden>No mapped prediction locations are available for this time horizon. This does not mean there is no bunching risk.</p>
      <div id="prediction-map-fallback" class="prediction-map-fallback">
        <svg class="prediction-map" viewBox="0 0 {width} {height}" role="img" aria-label="Map of likely {safe(partner['title'])} bus-bunching locations">
          <rect x="0" y="0" width="{width}" height="{height}" fill="#eef4f7"></rect>
          <path d="M88 336 C190 292 268 304 372 248 C470 196 558 136 680 74" fill="none" stroke="#c6d6df" stroke-width="16" stroke-linecap="round" opacity="0.72"></path>
          <path d="M120 84 C196 150 238 206 340 224 C448 244 512 300 638 338" fill="none" stroke="#d5dde3" stroke-width="10" stroke-linecap="round" opacity="0.78"></path>
          {''.join(points)}
        </svg>
      </div>
      <p class="map-note">High: red | Medium: amber | Monitor: blue. Larger markers indicate higher priority.</p>
    </div>
  </div>
  <aside class="panel">
    <h2>Map Watchlist</h2>
    {watchlist_date}
    <ul id="prediction-map-list" class="prediction-map-list"{' tabindex="0"' if concise_predictions else ''}>
      {''.join(list_items)}
    </ul>
  </aside>
</section>
""".strip()


def prediction_table(title: str, items: list[dict], key: str, filterable: bool) -> str:
    rendered = table(
        title, ["Day", "Route", "Hour", "Location", "Priority", "Score", "Evidence"],
        prediction_rows_from_items(items), "No forecast windows for this period.",
        title_id=f"pred-{key}-title", body_id=f"pred-{key}-body",
    )
    if not filterable:
        return rendered
    controls = []
    for field, label, default in [
        ("route", "Route", "All routes"), ("date", "Date", "All dates"),
        ("priority", "Priority", "All priorities"), ("hour", "Hour (Central)", "All hours"),
    ]:
        controls.append(f"""
<label class="route-map-control" for="pred-{key}-filter-{field}">
  <span>{label}</span>
  <select id="pred-{key}-filter-{field}" data-prediction-filter="{field}"><option value="">{default}</option></select>
</label>""")
    toolbar = f"""
<form class="prediction-table-filters" data-prediction-table="{key}" aria-label="{safe(title.split(' (', 1)[0])} filters">
  {''.join(controls)}
  <label class="route-map-control" for="pred-{key}-filter-search">
    <span>Location or stop ID</span>
    <input id="pred-{key}-filter-search" data-prediction-filter="search" type="search" placeholder="Search locations">
  </label>
  <label class="route-map-control" for="pred-{key}-filter-sort">
    <span>Sort by</span>
    <select id="pred-{key}-filter-sort" data-prediction-filter="sort">
      <option value="score">Highest priority</option>
      <option value="time">Date and time</option>
      <option value="route">Route</option>
    </select>
  </label>
  <button type="reset" class="visual-link secondary">Reset filters</button>
</form>
<p id="pred-{key}-results" class="map-note prediction-table-results" role="status" aria-live="polite"></p>
"""
    rendered = rendered.replace("  <table>", toolbar + '<div class="prediction-table-scroll" tabindex="0" role="region" aria-labelledby="pred-' + key + '-title"><table>', 1)
    return rendered.replace("  </table>", f"""  </table></div>
<button id="pred-{key}-more" class="visual-link secondary prediction-table-more" type="button" hidden>Show more</button>""", 1)


def madison_ab_overlap_panel(summary: dict) -> str:
    rows = []
    for (route, stop_id, stop_name), count in summary["route_stop_counts"].most_common():
        stop_text = str(stop_name).lower()
        if route in MADISON_PILOT_ROUTES and any(term in stop_text for term in MADISON_PRIORITY_TERMS):
            rows.append([route, stop_name, stop_id, count])
        if len(rows) >= 8:
            break
    return f"""
<section class="panel">
  <h2>Route A/B Shared Hotspots</h2>
  <p>Combined A/B review emphasizes overlapping locations around Capitol Square and East Washington Avenue for the pilot scope.</p>
  {table("A/B overlap locations", ["Route", "Location", "Stop ID", "Stop-level observations"], rows, "No A/B overlap locations appear in the filtered operational export.")}
</section>
""".strip()


def madison_audit_panel(summary: dict) -> str:
    audit = summary.get("audit") or Counter()
    rows = [
        ["Operational rows used", audit.get("operational", summary.get("events", 0))],
        ["School tripper routes 60-64 excluded", audit.get("school_route_excluded", 0)],
        ["Route 80 separated", audit.get("route_80_separated", 0)],
        ["Default-headway rows removed from operational prioritization", audit.get("default_headway_excluded", 0)],
    ]
    return f"""
<section class="panel">
  <h2>Operational Scope</h2>
  <p>Madison's main view emphasizes actionable Route B and shared A/B locations. Route 80 is separated because it is a high-frequency campus circulator, and school tripper routes 60-64 are excluded from the operational dashboard.</p>
  {table("Filter audit", ["Scope item", "Rows"], rows, "No audit rows are available.")}
</section>
""".strip()


def madison_route80_panel(data: dict) -> str:
    stats = load_event_export(partner_event_path("madison-metro"), data.get("routes"), "madison-metro", scope="route_80")
    summary = summarize_stats(data, next(partner for partner in PARTNERS if partner["key"] == "madison-metro"), stats, include_service=False)
    rows = [[label, count] for label, count in summary["top_routes"]]
    stop_rows = summary["top_stops"][:8]
    return f"""
<section class="panel">
  <h2>Route 80 Separated View</h2>
  <p>Route 80 remains available here, separate from the main Madison operational view, because its high-frequency campus circulator pattern can dominate the event export.</p>
  <div class="snapshot-grid">
    {snapshot_item("Route 80 observations", fmt_int(summary["events"]), summary["date_range"])}
    {snapshot_item("Stops affected", fmt_int(summary["stops_affected"]), "Route 80 only")}
  </div>
  {table("Route 80 summary", ["Route", "Stop-level observations"], rows, "No Route 80 rows are available.")}
  {table("Route 80 top stops", ["Stop", "Stop ID", "Routes affected", "Stop-level observations"], stop_rows, "No Route 80 stop rows are available.")}
</section>
""".strip()


def madison_prediction_styles() -> str:
    return """
<style>
.prediction-table-filters {
  display: grid;
  grid-template-columns: repeat(auto-fit, minmax(160px, 1fr));
  gap: 0.75rem;
  align-items: end;
  padding: 0.9rem 0;
}
.prediction-table-filters .route-map-control { min-width: 0; }
.prediction-table-filters input {
  width: 100%; min-height: 2.45rem; padding: 0.55rem 0.65rem;
  border: 1px solid var(--border); border-radius: 4px; font: inherit;
}
.prediction-table-filters button { min-height: 2.45rem; }
.prediction-tables .table-panel { min-width: 0; }
.prediction-table-results { margin: 0 0 0.75rem; }
.prediction-table-scroll { max-height: 32rem; overflow: auto; }
.prediction-table-scroll table { min-width: 860px; }
.prediction-table-scroll th { position: sticky; top: 0; z-index: 1; white-space: nowrap; }
.prediction-table-scroll td:nth-child(-n+3),
.prediction-table-scroll td:nth-child(5),
.prediction-table-scroll td:nth-child(6) { white-space: nowrap; }
.prediction-table-filters button, .prediction-table-more { font: inherit; cursor: pointer; }
.prediction-table-more { margin-top: 0.75rem; }
.prediction-table-more[hidden] { display: none; }
.prediction-view-controls {
  display: flex; flex-wrap: wrap; gap: 0.75rem 1rem; align-items: center;
  padding: 0.7rem 0 0.4rem;
}
.prediction-view-controls label {
  display: inline-flex; align-items: center; gap: 0.4rem;
  min-height: 2.25rem; font-weight: 700; color: var(--navy);
}
.prediction-view-controls fieldset {
  display: inline-flex; gap: 0.35rem; align-items: center;
  border: 1px solid var(--border); border-radius: 6px; padding: 0.25rem;
  margin: 0; background: #ffffff;
}
.prediction-view-controls legend { position: absolute; width: 1px; height: 1px; overflow: hidden; clip: rect(0 0 0 0); }
.prediction-view-controls fieldset label {
  min-height: 2rem; padding: 0.3rem 0.55rem; border-radius: 4px; font-weight: 700;
}
.prediction-view-controls fieldset label:has(input:checked) { background: #e8f2f7; color: #12334f; }
#prediction-map-list { max-height: 44rem; overflow-y: auto; }
.prediction-map-list > .prediction-date-group { padding: 0; border: 0; background: none; }
.prediction-date-group h3 { margin: 0.75rem 0 0.4rem; color: var(--navy); }
.prediction-date-group .prediction-map-list { margin-top: 0; }
</style>
""".strip()


def prediction_section(partner: dict, summary: dict) -> str:
    if summary.get("source_label") != "event_csv":
        return f"""
<section class="section">
  {prediction_placeholder_panel(partner, summary)}
  {next_export_panel(partner, summary)}
</section>
""".strip()
    generated_at = agency_now(partner)
    forecast = published_forecast(partner["key"])
    today = generated_at.date()
    next_hour_at = (generated_at.astimezone(timezone.utc) + timedelta(hours=1)).astimezone(generated_at.tzinfo)
    next_hour_date = next_hour_at.date()
    next_hour = next_hour_at.hour
    tomorrow = today + timedelta(days=1)
    week_end = today + timedelta(days=6 - today.weekday())
    def items_for(target, limit, **options):
        if forecast is not None:
            return forecast_items_for_date(partner, target, limit, **options)
        return recurring_prediction_items_for_date(summary, target, limit, **options)
    def default_prediction_items(items: list[dict]) -> list[dict]:
        if partner["key"] != "madison-metro":
            return items
        return [item for item in items if str(item.get("route") or "") != MADISON_ROUTE_80]

    next_hour_items = default_prediction_items(items_for(today, limit=4, only_hour=generated_at.hour))
    if (generated_at.minute or generated_at.second) and (next_hour_date, next_hour) != (today, generated_at.hour):
        next_hour_items.extend(default_prediction_items(items_for(next_hour_date, limit=4, only_hour=next_hour)))
    rest_day_items = default_prediction_items(items_for(today, limit=8, min_hour=generated_at.hour))
    week_items = list(rest_day_items)
    for offset in range(1, (week_end - today).days + 1):
        week_items.extend(default_prediction_items(items_for(today + timedelta(days=offset), limit=2)))
    map_items = rest_day_items
    agency_name = partner["title"]
    top_route = summary["top_routes"][0][0] if summary["top_routes"] else "n/a"
    next_hour_label = f"{display_prediction_date(today)} {display_time(generated_at)} to {display_prediction_date(next_hour_date)} {display_time(next_hour_at)}"
    if forecast is not None:
        active_items = default_prediction_items([item for item in forecast["items"] if datetime.fromisoformat(item["window_end_utc"]) > generated_at.astimezone(timezone.utc)])
        top_route = max(active_items, key=lambda item: item["score"])["route"] if active_items else "n/a"
    rest_day_label = display_prediction_date(today)
    week_label = f"{display_prediction_date(today)}-{display_prediction_date(week_end)}"
    generated_time = display_time(generated_at)
    dynamic = summary.get("source_label") == "event_csv"
    map_limit = max(10, len(week_items)) if partner["key"] == "madison-metro" else 10
    horizons = {
        "next-hour": {"items": prediction_map_json_items(next_hour_items), "label": f"Next hour: {next_hour_label}"},
        "rest-day": {"items": prediction_map_json_items(rest_day_items), "label": f"Rest of the day: {rest_day_label}, from {generated_time}"},
        "rest-week": {"items": prediction_map_json_items(week_items, limit=map_limit), "label": f"Rest of the week: {week_label} (through Sunday)"},
    } if dynamic else None
    historical_coverage = "" if partner["key"] == "madison-metro" else snapshot_item(
        "Historical tab coverage", summary["date_range"], "Date range of the supplied observations",
        value_id="pred-history-range" if dynamic else "",
    )
    methodology = "Based on recurring historical patterns. Priority is relative, not a probability or guarantee."
    if forecast is not None:
        metadata = forecast["metadata"]
        methodology = f"Forecast issued {metadata['issued_at_utc']}; method: {metadata['method']}. Priority is relative, not a probability. Expected episodes estimate deduplicated trip pairs, not stop-level observations; mapped locations are representative."
    route_payload = build_route_overlay_payload(
        partner["key"],
        include_madison_route80=partner["key"] == "madison-metro",
    )
    return f"""
<section class="section prediction-feature" aria-labelledby="prediction-heading">
  <h2 id="prediction-heading">Bus-Bunching Outlook</h2>
  <p>Where and when to watch for recurring bus bunching.</p>
  <div class="snapshot-grid">
    {snapshot_item("Next hour", next_hour_label, f"Generated at {generated_time} {partner['time_label']} time", value_id="pred-next-hour-date" if dynamic else "")}
    {snapshot_item("Rest of day", rest_day_label, "Remaining hours, including the current hour", value_id="pred-rest-day-date" if dynamic else "")}
    {snapshot_item("Rest of week", week_label, "Remaining hours through Sunday", value_id="pred-week-date" if dynamic else "")}
    {snapshot_item("Top route", top_route, "Highest-priority route in the forecast" if forecast is not None else "Most common route in the current data", value_id="pred-top-route" if dynamic else "")}
    {historical_coverage}
  </div>
</section>

{prediction_map_panel(partner, map_items, horizons, route_payload["route_segments"] if dynamic else None)}

<section class="section two-col prediction-tables">
  {prediction_table(f"Next hour ({next_hour_label})", next_hour_items, "next-hour", partner["key"] == "madison-metro")}
  {prediction_table(f"Rest of day ({rest_day_label}, from {generated_time})", rest_day_items, "rest-day", partner["key"] == "madison-metro")}
  {prediction_table(f"Rest of week ({week_label})", week_items, "week", partner["key"] == "madison-metro")}
</section>

<p id="forecast-status" class="map-note">{safe(methodology)}</p>
""".strip()


def next_export_panel(partner: dict, summary: dict) -> str:
    if summary.get("events"):
        return ""
    return f"""
<section class="panel">
  <h2>Next Data Needed</h2>
  <p>Add <code>agency_exports/{safe(partner['key'])}/bus_bunching_events.csv</code> or a complete <code>bus_bunching_report.txt</code> to populate bus-bunching findings.</p>
</section>
""".strip()


def appalcart_game_day_section(summary: dict) -> str:
    if summary.get("source_label") != "event_csv":
        return ""

    observed_counts = sorted(summary["date_counts"].values())
    median_count = 0
    if observed_counts:
        mid = len(observed_counts) // 2
        if len(observed_counts) % 2:
            median_count = observed_counts[mid]
        else:
            median_count = round((observed_counts[mid - 1] + observed_counts[mid]) / 2)

    games = [
        ("2026-09-05", "Sep 5, 2026"),
        ("2026-09-19", "Sep 19, 2026"),
    ]
    cards = []
    for event_date, label in games:
        count = summary["date_counts"].get(event_date, 0)
        route_counts = [
            (route, route_count)
            for (date_key, route), route_count in summary["date_route_counts"].items()
            if date_key == event_date
        ]
        stop_counts = [
            ((stop_id, stop_name), stop_count)
            for (date_key, stop_id, stop_name), stop_count in summary["date_stop_counts"].items()
            if date_key == event_date
        ]
        hour_counts = [
            (hour, hour_count)
            for (date_key, hour), hour_count in summary["date_hour_counts"].items()
            if date_key == event_date
        ]

        if count:
            top_route, top_route_count = max(route_counts, key=lambda item: item[1]) if route_counts else ("n/a", 0)
            (top_stop_id, top_stop_name), top_stop_count = (
                max(stop_counts, key=lambda item: item[1]) if stop_counts else (("", ""), 0)
            )
            top_hour, top_hour_count = max(hour_counts, key=lambda item: item[1]) if hour_counts else ("n/a", 0)
            scope = "All detected observations were on" if (
                top_route_count == count and top_stop_count == count and top_hour_count == count
            ) else "Detected observations concentrated on"
            detail = (
                f"{scope} Route {safe(top_route)} at {safe(top_stop_name or top_stop_id)} "
                f"in the {safe(top_hour)} hour."
            )
            if median_count and count > median_count:
                comparison = f"Above the observed-date median of {fmt_int(median_count)} observations."
            elif median_count:
                comparison = (
                    f"Below the observed-date median of {fmt_int(median_count)} observations; "
                    "the current export does not show a higher-than-usual day."
                )
            else:
                comparison = "The current export does not provide enough prior daily history for a comparison."
        else:
            detail = "No stop-level bunching observations were detected for this service date."
            comparison = "The current export does not show a higher-than-usual day."

        cards.append(f"""
<article class="panel event-card">
  <span class="card-kicker">App State home football game</span>
  <h3>{safe(label)}</h3>
  <p><strong>{fmt_int(count)}</strong> stop-level observations.</p>
  <p>{detail}</p>
  <p class="map-note">{comparison}</p>
</article>""")

    return f"""
<section class="section">
  <div class="section-heading">
    <h2>Game-Day Context</h2>
    <p>Observed AppalCART bus-bunching context from the current export.</p>
  </div>
  <div class="game-day-grid">
    {''.join(cards)}
  </div>
</section>
""".strip()


def agency_csv_refresh_script(partner: dict) -> str:
    forecast = published_forecast(partner["key"])
    route80_summary = None
    if partner["key"] == "madison-metro":
        route80_summary = event_summary_for_browser(
            load_event_export(partner_event_path("madison-metro"), partner_key="madison-metro", scope="route_80")
        )
    config = {
        "key": partner["key"],
        "title": partner["title"],
        "timeZone": partner["time_zone"],
        "timeLabel": partner["time_label"],
        "mapCenter": partner["map_center"],
        "concisePredictions": partner["key"] == "madison-metro",
        "snapshotId": SNAPSHOT_ID,
        "forecastItems": forecast["items"] if forecast is not None else None,
        "forecastIssuedAt": forecast["metadata"]["issued_at_utc"] if forecast is not None else None,
        "route80Summary": route80_summary,
        "madisonPriorityTerms": list(MADISON_PRIORITY_TERMS),
        "madisonTerminalTerms": MADISON_TERMINAL_TERMS,
    }
    return """
<script>
(() => {
  const config = __AGENCY_CONFIG__;
  const SEP = "\\u001f";
  const setText = (id, value) => {
    const el = document.getElementById(id);
    if (el) el.textContent = value;
  };
  const escapeHtml = (value) => String(value || "").replace(/[&<>"']/g, (char) => ({
    "&": "&amp;",
    "<": "&lt;",
    ">": "&gt;",
    '"': "&quot;",
    "'": "&#039;"
  })[char]);
  const addCount = (map, key, amount = 1) => map.set(key, (map.get(key) || 0) + amount);
  const addDate = (map, key, value) => {
    const dates = map.get(key) || new Set();
    dates.add(value);
    map.set(key, dates);
  };
  const recencyConfig = {
    halfLifeDays: 21,
    requiredActiveWeeks: 2,
    minimumEvents: 2,
    inactiveDropDays: 28
  };
  const formatNumber = (value) => Number(value || 0).toLocaleString();
  const normalizeHour = (value) => {
    const match = String(value || "").match(/^(\\d{1,2})/);
    if (!match) return "";
    const hour = Number(match[1]);
    return hour >= 0 && hour <= 23 ? `${String(hour).padStart(2, "0")}:00` : "";
  };
  const hourNumber = (hourText) => {
    const match = String(hourText || "").match(/^(\\d{1,2})/);
    if (!match) return null;
    const hour = Number(match[1]);
    return hour >= 0 && hour <= 23 ? hour : null;
  };
  const parseDate = (value) => {
    const parts = String(value || "").split("-").map(Number);
    if (parts.length !== 3 || parts.some((part) => Number.isNaN(part))) return null;
    const parsed = new Date(Date.UTC(parts[0], parts[1] - 1, parts[2], 12));
    return parsed.getUTCFullYear() === parts[0] && parsed.getUTCMonth() === parts[1] - 1 &&
      parsed.getUTCDate() === parts[2] ? parsed : null;
  };
  const weekdayName = (date) => date.toLocaleDateString("en-US", { weekday: "long", timeZone: "UTC" });
  const dayLabel = (date) => date.toLocaleDateString("en-US", { weekday: "short", month: "short", day: "numeric", timeZone: "UTC" });
  const agencyWallTime = (instant) => {
    const parts = Object.fromEntries(new Intl.DateTimeFormat("en-US", {
      timeZone: config.timeZone, year: "numeric", month: "2-digit", day: "2-digit",
      hour: "2-digit", minute: "2-digit", second: "2-digit", hourCycle: "h23"
    }).formatToParts(instant).filter((part) => part.type !== "literal").map((part) => [part.type, Number(part.value)]));
    return new Date(Date.UTC(parts.year, parts.month - 1, parts.day, parts.hour, parts.minute, parts.second));
  };

  const parseCsv = (text) => {
    const rows = [];
    let row = [];
    let field = "";
    let quoted = false;
    for (let i = 0; i < text.length; i += 1) {
      const char = text[i];
      if (char === '"') {
        if (quoted && text[i + 1] === '"') {
          field += '"';
          i += 1;
        } else {
          quoted = !quoted;
        }
      } else if (char === "," && !quoted) {
        row.push(field);
        field = "";
      } else if ((char === "\\n" || char === "\\r") && !quoted) {
        if (char === "\\r" && text[i + 1] === "\\n") i += 1;
        row.push(field);
        if (row.some((value) => value !== "")) rows.push(row);
        row = [];
        field = "";
      } else {
        field += char;
      }
    }
    row.push(field);
    if (row.some((value) => value !== "")) rows.push(row);
    if (!rows.length) throw new Error("The event CSV has no header.");
    const headers = rows.shift().map((header) => header.trim());
    const required = ["event_date", "route_label", "stop_id", "event_hour", "stop_lat", "stop_lon"];
    if (required.some((header) => !headers.includes(header))) throw new Error("The event CSV is missing required columns.");
    return rows.map((values) => Object.fromEntries(headers.map((header, index) => [header, values[index] || ""])));
  };

  const madisonRowScope = (row) => {
    if (config.key !== "madison-metro") return "operational";
    const route = String(row.route_label || "").trim();
    if (["60", "61", "62", "63", "64"].includes(route)) return "school_route_excluded";
    if (route === "80") return "route_80_separated";
    if (String(row.headway_source || "").trim().toLowerCase() === "default") return "default_headway_excluded";
    return "operational";
  };

  const buildStats = (rows) => {
    const stats = {
      total: 0,
      routes: new Set(),
      stops: new Set(),
      dates: new Set(),
      routeCounts: new Map(),
      hourCounts: new Map(),
      stopCounts: new Map(),
      routeHourCounts: new Map(),
      routeHourStops: new Map(),
      routeHourStopDirections: new Map(),
      weekdayRouteHourCounts: new Map(),
      weekdayRouteHourStops: new Map(),
      weekdayRouteHourStopDirections: new Map(),
      routeHourDates: new Map(),
      weekdayRouteHourDates: new Map()
    };
    rows.forEach((row) => {
      if (madisonRowScope(row) !== "operational") return;
      const route = String(row.route_label || "").trim();
      const stopId = String(row.stop_id || "").trim();
      const stopName = String(row.stop_name || stopId || "Stop").trim();
      const directionId = String(row.direction_id || "").trim();
      const hour = normalizeHour(row.event_hour);
      const parsedDate = parseDate(row.event_date);
      if (!route || !stopId || !parsedDate || !hour) throw new Error("The event CSV contains an invalid observation.");
      stats.total += 1;
      stats.routes.add(route);
      stats.stops.add(stopId);
      addCount(stats.routeCounts, route);
      if (hour) addCount(stats.hourCounts, hour);
      const stopKey = [stopId, stopName].join(SEP);
      const stopInfo = stats.stopCounts.get(stopKey) || { stopId, stopName, routes: new Set(), count: 0 };
      const lat = Number(row.stop_lat);
      const lon = Number(row.stop_lon);
      if ((String(row.stop_lat || "").trim() && (!Number.isFinite(lat) || Math.abs(lat) > 90)) ||
        (String(row.stop_lon || "").trim() && (!Number.isFinite(lon) || Math.abs(lon) > 180))) {
        throw new Error("The event CSV contains invalid stop coordinates.");
      }
      if (String(row.stop_lat || "").trim() && String(row.stop_lon || "").trim() &&
        Number.isFinite(lat) && Number.isFinite(lon) && Math.abs(lat) <= 90 && Math.abs(lon) <= 180) {
        stopInfo.lat = lat;
        stopInfo.lon = lon;
      }
      stopInfo.routes.add(route);
      stopInfo.count += 1;
      stats.stopCounts.set(stopKey, stopInfo);
      if (hour) {
        addCount(stats.routeHourCounts, [route, hour].join(SEP));
        addCount(stats.routeHourStops, [route, hour, stopId, stopName].join(SEP));
        if (directionId) addCount(stats.routeHourStopDirections, [route, hour, stopId, stopName, directionId].join(SEP));
      }
      if (parsedDate) {
        stats.dates.add(row.event_date);
        const weekday = weekdayName(parsedDate);
        if (hour) {
          addCount(stats.weekdayRouteHourCounts, [weekday, route, hour].join(SEP));
          addCount(stats.weekdayRouteHourStops, [weekday, route, hour, stopId, stopName].join(SEP));
          if (directionId) addCount(stats.weekdayRouteHourStopDirections, [weekday, route, hour, stopId, stopName, directionId].join(SEP));
          addDate(stats.routeHourDates, [route, hour].join(SEP), row.event_date);
          addDate(stats.weekdayRouteHourDates, [weekday, route, hour].join(SEP), row.event_date);
        }
      }
    });
    return stats;
  };

  const statsFromSummary = (summary) => {
    const stats = buildStats([]);
    stats.total = summary.total;
    for (const key of ["routes", "stops", "dates"]) stats[key] = new Set(summary[key]);
    for (const key of ["routeCounts", "hourCounts", "routeHourCounts", "routeHourStops", "routeHourStopDirections", "weekdayRouteHourCounts", "weekdayRouteHourStops", "weekdayRouteHourStopDirections"]) {
      stats[key] = new Map(summary[key]);
    }
    for (const key of ["routeHourDates", "weekdayRouteHourDates"]) {
      stats[key] = new Map((summary[key] || []).map(([windowKey, dates]) => [windowKey, new Set(dates)]));
    }
    stats.stopCounts = new Map(summary.stopCounts.map(([key, stop]) => [key, {
      ...stop, routes: new Set(stop.routes)
    }]));
    return stats;
  };

  const topLocationForWindow = (stats, weekday, route, hour) => {
    let best = null;
    let bestCount = 0;
    for (const [key, count] of stats.weekdayRouteHourStops.entries()) {
      const [day, itemRoute, itemHour, stopId, stopName] = key.split(SEP);
      if (day === weekday && itemRoute === route && itemHour === hour && count > bestCount) {
        best = { stopId, stopName };
        bestCount = count;
      }
    }
    if (!best) {
      for (const [key, count] of stats.routeHourStops.entries()) {
        const [itemRoute, itemHour, stopId, stopName] = key.split(SEP);
        if (itemRoute === route && itemHour === hour && count > bestCount) {
          best = { stopId, stopName };
          bestCount = count;
        }
      }
    }
    if (!best) return { label: "Location varies", count: 0, stopId: "", stopName: "", lat: null, lon: null, directionId: "" };
    let directionId = "";
    let directionCount = 0;
    for (const [key, count] of stats.weekdayRouteHourStopDirections.entries()) {
      const [day, itemRoute, itemHour, stopId, stopName, itemDirection] = key.split(SEP);
      if (
        day === weekday &&
        itemRoute === route &&
        itemHour === hour &&
        stopId === best.stopId &&
        stopName === best.stopName &&
        count > directionCount
      ) {
        directionId = itemDirection;
        directionCount = count;
      }
    }
    if (!directionId) {
      for (const [key, count] of stats.routeHourStopDirections.entries()) {
        const [itemRoute, itemHour, stopId, stopName, itemDirection] = key.split(SEP);
        if (
          itemRoute === route &&
          itemHour === hour &&
          stopId === best.stopId &&
          stopName === best.stopName &&
          count > directionCount
        ) {
          directionId = itemDirection;
          directionCount = count;
        }
      }
    }
    const meta = stats.stopCounts.get([best.stopId, best.stopName].join(SEP)) || {};
    return {
      label: `${best.stopName} [${best.stopId}]`,
      count: bestCount,
      stopId: best.stopId,
      stopName: best.stopName,
      lat: meta.lat,
      lon: meta.lon,
      directionId
    };
  };

  const directionLabel = (value) => {
    const cleaned = String(value || "").trim();
    if (!cleaned) return "";
    return `Direction ${cleaned}`;
  };

  const priority = (score) => {
    if (score >= 70) return "High";
    if (score >= 45) return "Medium";
    return "Monitor";
  };

  const dateOnlyMs = (date) => Date.UTC(date.getUTCFullYear(), date.getUTCMonth(), date.getUTCDate());
  const isoWeekKey = (date) => {
    const working = new Date(dateOnlyMs(date));
    working.setUTCDate(working.getUTCDate() + 4 - (working.getUTCDay() || 7));
    const yearStart = new Date(Date.UTC(working.getUTCFullYear(), 0, 1));
    const week = Math.ceil((((working - yearStart) / 86400000) + 1) / 7);
    return `${working.getUTCFullYear()}-${String(week).padStart(2, "0")}`;
  };
  const recencyAdjustment = (dateValues, target, count) => {
    const parsed = Array.from(dateValues || []).map(parseDate).filter(Boolean);
    if (!parsed.length) return { weight: 1, daysSince: null, activeWeeks: 0, inactive: false };
    const lastSeen = parsed.reduce((latest, value) => dateOnlyMs(value) > dateOnlyMs(latest) ? value : latest, parsed[0]);
    const daysSince = Math.max(0, Math.floor((dateOnlyMs(target) - dateOnlyMs(lastSeen)) / 86400000));
    const activeWeeks = new Set(parsed.map(isoWeekKey)).size;
    if (daysSince > recencyConfig.inactiveDropDays) {
      return { weight: 0, daysSince, activeWeeks, inactive: true };
    }
    let weight = Math.pow(0.5, daysSince / recencyConfig.halfLifeDays) *
      Math.min(1, activeWeeks / recencyConfig.requiredActiveWeeks);
    if (count < recencyConfig.minimumEvents) weight *= 0.5;
    return { weight, daysSince, activeWeeks, inactive: false };
  };

  const predictionItemsForDate = (stats, target, options = {}) => {
    if (config.forecastItems !== null) {
      return config.forecastItems.filter((item) => item.date === target.toISOString().slice(0, 10)
        && new Date(item.window_end_utc).getTime() > Date.now()
        && (options.onlyHour === undefined || new Date(item.window_start_utc).getTime() < Date.now() + 3600000)
        && (options.minHour === undefined || hourNumber(item.hour) >= options.minHour)
        && (options.onlyHour === undefined || hourNumber(item.hour) === options.onlyHour))
        .sort((left, right) => right.score - left.score).slice(0, options.limit ?? 6)
        .map((item) => ({
          ...item,
          stopId: item.stop_id,
          stopName: item.stop_name,
          scoreLabel: item.score_label,
          directionId: item.direction_id || item.directionId || "",
          directionLabel: directionLabel(item.direction_id || item.directionId || "")
        }));
    }
    const weekday = weekdayName(target);
    const limit = options.limit ?? 6;
    const minHour = options.minHour;
    const onlyHour = options.onlyHour;
    let basis = "same weekday history";
    let dateLookup = stats.weekdayRouteHourDates;
    let candidates = Array.from(stats.weekdayRouteHourCounts.entries())
      .map(([key, count]) => {
        const [day, route, hour] = key.split(SEP);
        return { day, route, hour, count };
      })
      .filter((item) => item.day === weekday);
    if (!candidates.length) {
      basis = "all recent history";
      dateLookup = stats.routeHourDates;
      candidates = Array.from(stats.routeHourCounts.entries()).map(([key, count]) => {
        const [route, hour] = key.split(SEP);
        return { route, hour, count };
      });
    }
    const maximum = Math.max(1, ...Array.from(
      basis === "same weekday history" ? stats.weekdayRouteHourCounts.values() : stats.routeHourCounts.values()
    ));
    if (typeof minHour === "number") {
      candidates = candidates.filter((item) => {
        const hour = hourNumber(item.hour);
        return hour !== null && hour >= minHour;
      });
    }
    if (typeof onlyHour === "number") {
      candidates = candidates.filter((item) => hourNumber(item.hour) === onlyHour);
    }
    return candidates
      .map((item) => {
        const dateKey = basis === "same weekday history"
          ? [weekday, item.route, item.hour].join(SEP)
          : [item.route, item.hour].join(SEP);
        const recency = recencyAdjustment(dateLookup.get(dateKey), target, item.count);
        if (recency.inactive) return null;
        let score = Math.min(100, Math.max(1, Math.round((item.count / maximum) * 100 * recency.weight)));
        if (item.count < recencyConfig.minimumEvents) score = Math.min(score, 44);
        return { ...item, score, recency };
      })
      .filter(Boolean)
      .sort((a, b) => (b.score - a.score) || (b.count - a.count))
      .map((item) => {
        const location = topLocationForWindow(stats, weekday, item.route, item.hour);
        const locationText = String(location.label || "").toLowerCase();
        let score = item.score;
        if (config.key === "madison-metro" && item.route === "B") score = Math.min(100, Math.round(score * 1.25));
        if (config.key === "madison-metro" && ["A", "B"].includes(item.route) &&
          (locationText.includes("capitol") || locationText.includes("e washington") || locationText.includes("east washington"))) {
          score = Math.min(100, Math.max(70, Math.round(score * 1.35)));
        }
        if (config.key === "madison-metro" && item.route === "B" &&
          ["fish hatchery", "caddis", "traceway", "troy", "green", "knutson"].some((term) => locationText.includes(term))) {
          score = Math.min(44, Math.round(score * 0.35));
        }
        if (config.key === "madison-metro" && item.route === "A" &&
          ["westfield", "mineral point"].some((term) => locationText.includes(term))) {
          score = Math.min(44, Math.round(score * 0.35));
        }
        let evidence = item.count >= recencyConfig.minimumEvents ? "Recurring pattern" : "Monitor";
        if (item.recency.daysSince !== null && item.recency.daysSince <= 7) evidence = "Recently observed";
        if (config.key === "madison-metro" && ["A", "B"].includes(item.route) &&
          (locationText.includes("capitol") || locationText.includes("e washington") || locationText.includes("east washington"))) {
          evidence = "Pilot focus";
        }
        return {
          day: dayLabel(target),
          date: target.toISOString().slice(0, 10),
          route: item.route,
          hour: item.hour,
          location: location.label,
          stopId: location.stopId,
          stopName: location.stopName,
          directionId: location.directionId,
          directionLabel: directionLabel(location.directionId),
          lat: location.lat,
          lon: location.lon,
          priority: priority(score),
          score,
          scoreLabel: `${score}/100`,
          evidence,
          count: item.count
        };
      })
      .sort((a, b) => (b.score - a.score) || (b.count - a.count))
      .slice(0, limit);
  };

  const itemRows = (items) => items.map((item) => [
    item.day,
    item.route,
    item.hour,
    item.location,
    item.priority,
    item.scoreLabel,
    item.evidence
  ]);

  const priorityClass = (value) => String(value || "").toLowerCase() === "high"
    ? "high"
    : (String(value || "").toLowerCase() === "medium" ? "medium" : "monitor");

  const priorityColor = (value) => {
    if (value === "High") return "#a93d33";
    if (value === "Medium") return "#9a5b00";
    return "#2f6f9f";
  };

  let predictionMap = null;
  let predictionLayer = null;
  let predictionRouteLayer = null;
  let predictionHorizons = {};
  const horizonSelect = document.getElementById("prediction-horizon");
  const routesToggle = document.getElementById("prediction-routes-toggle");
  const routesAll = document.getElementById("prediction-routes-all");
  const routeSelection = document.getElementById("prediction-route-selection");
  const routeCheckboxes = Array.from(document.querySelectorAll("[data-prediction-route]"));
  const routeSegments = JSON.parse(document.getElementById("prediction-map-body")?.dataset.predictionRoutes || "[]");
  const madisonRoute80Toggle = document.getElementById("madison-route80-toggle");
  const madisonPredictionModes = Array.from(document.querySelectorAll('input[name="madison-prediction-mode"]'));
  const route80Stats = config.route80Summary ? statsFromSummary(config.route80Summary) : null;
  const isMadison = config.key === "madison-metro";
  const route80Enabled = () => Boolean(isMadison && madisonRoute80Toggle?.checked);
  const abCombinedEnabled = () => isMadison &&
    (madisonPredictionModes.find((control) => control.checked)?.value === "ab-combined");
  const mergeCountMap = (target, source) => {
    for (const [key, value] of source.entries()) target.set(key, (target.get(key) || 0) + value);
  };
  const cloneStats = (stats) => ({
    total: stats.total,
    routes: new Set(stats.routes),
    stops: new Set(stats.stops),
    dates: new Set(stats.dates),
    routeCounts: new Map(stats.routeCounts),
    hourCounts: new Map(stats.hourCounts),
    routeHourCounts: new Map(stats.routeHourCounts),
    routeHourStops: new Map(stats.routeHourStops),
    routeHourStopDirections: new Map(stats.routeHourStopDirections),
    weekdayRouteHourCounts: new Map(stats.weekdayRouteHourCounts),
    weekdayRouteHourStops: new Map(stats.weekdayRouteHourStops),
    weekdayRouteHourStopDirections: new Map(stats.weekdayRouteHourStopDirections),
    routeHourDates: new Map(Array.from(stats.routeHourDates.entries()).map(([key, dates]) => [key, new Set(dates)])),
    weekdayRouteHourDates: new Map(Array.from(stats.weekdayRouteHourDates.entries()).map(([key, dates]) => [key, new Set(dates)])),
    stopCounts: new Map(Array.from(stats.stopCounts.entries()).map(([key, stop]) => [key, { ...stop, routes: new Set(stop.routes) }]))
  });
  const mergeStats = (base, extra) => {
    const merged = cloneStats(base);
    if (!extra) return merged;
    merged.total += extra.total;
    ["routes", "stops", "dates"].forEach((key) => extra[key].forEach((value) => merged[key].add(value)));
    ["routeCounts", "hourCounts", "routeHourCounts", "routeHourStops", "routeHourStopDirections", "weekdayRouteHourCounts", "weekdayRouteHourStops", "weekdayRouteHourStopDirections"].forEach((key) => {
      mergeCountMap(merged[key], extra[key]);
    });
    ["routeHourDates", "weekdayRouteHourDates"].forEach((key) => {
      for (const [windowKey, dates] of extra[key].entries()) {
        const mergedDates = merged[key].get(windowKey) || new Set();
        dates.forEach((value) => mergedDates.add(value));
        merged[key].set(windowKey, mergedDates);
      }
    });
    for (const [key, stop] of extra.stopCounts.entries()) {
      const current = merged.stopCounts.get(key);
      if (current) {
        current.count += stop.count;
        stop.routes.forEach((route) => current.routes.add(route));
      } else {
        merged.stopCounts.set(key, { ...stop, routes: new Set(stop.routes) });
      }
    }
    return merged;
  };
  const activePredictionStats = (stats) => route80Enabled() ? mergeStats(stats, route80Stats) : stats;
  const isRoute80Item = (item) => String(item.route || "") === "80";
  const includesAny = (text, terms) => terms.some((term) => text.includes(term));
  const isMadisonPriorityItem = (item) => {
    const route = String(item.route || "");
    const location = String(item.location || item.stopName || "").toLowerCase();
    return ["A", "B"].includes(route) && includesAny(location, config.madisonPriorityTerms || []);
  };
  const isMadisonTerminalItem = (item) => {
    const route = String(item.route || "");
    const location = String(item.location || item.stopName || "").toLowerCase();
    return includesAny(location, (config.madisonTerminalTerms || {})[route] || []);
  };
  const combineAbItems = (items) => {
    const candidates = items.filter((item) => isMadisonPriorityItem(item) && !isMadisonTerminalItem(item));
    const groups = new Map();
    candidates.forEach((item) => {
      const key = [item.date || item.day, item.hour, item.stopId || item.location].join(SEP);
      const current = groups.get(key) || { ...item, routes: new Set(), count: 0, score: 0 };
      current.routes.add(item.route);
      current.count += Number(item.count || 0);
      current.score = Math.max(current.score, Number(item.score || 0));
      current.priority = priority(current.score);
      current.scoreLabel = `${current.score}/100`;
      groups.set(key, current);
    });
    const shared = Array.from(groups.values()).filter((item) => item.routes.size > 1);
    const source = shared.length ? shared : candidates;
    return source.map((item) => ({
      ...item,
      route: item.routes?.size > 1 ? "A+B" : "A/B",
      evidence: item.routes?.size > 1 ? "Shared A/B hotspot" : "A/B shared corridor",
      score: Math.max(70, Number(item.score || 0)),
      scoreLabel: `${Math.max(70, Number(item.score || 0))}/100`,
      priority: priority(Math.max(70, Number(item.score || 0)))
    })).sort((left, right) => (right.score - left.score) || (right.count - left.count));
  };
  const predictionViewItems = (items) => {
    let visible = isMadison && !route80Enabled() ? items.filter((item) => !isRoute80Item(item)) : [...items];
    if (abCombinedEnabled()) visible = combineAbItems(visible);
    return visible;
  };
  const predictionViewSegments = (segments) => {
    let visible = isMadison && !route80Enabled() ? segments.filter((segment) => segment.route !== "80") : segments;
    if (abCombinedEnabled()) visible = visible.filter((segment) => ["A", "B"].includes(segment.route));
    return visible;
  };
  const visibleRouteSegments = () => {
    if (!routesToggle?.checked) return [];
    const selected = new Set(routeCheckboxes.filter((checkbox) => checkbox.checked).map((checkbox) => checkbox.value));
    return predictionViewSegments(routeSegments.filter((segment) => selected.has(segment.route)));
  };

  const markerRadius = (score) => Math.max(7, Math.min(22, 7 + Number(score || 0) / 100 * 15));

  const popupHtml = (item) => `
    <strong>Route ${escapeHtml(item.route)} at ${escapeHtml(item.hour)}</strong><br>
    ${escapeHtml(item.location)}<br>
    ${escapeHtml(item.day)}<br>
    Priority: ${escapeHtml(item.priority)} (${escapeHtml(item.scoreLabel)})<br>
    ${escapeHtml(item.evidence)}
  `;

  const fallbackSvg = (mapped, segments) => {
    const width = 760;
    const height = 420;
    const pad = 48;
    const coordinates = [...mapped.map((item) => [Number(item.lat), Number(item.lon)]), ...segments.flatMap((segment) => segment.points)];
    const lats = coordinates.map((point) => point[0]);
    const lons = coordinates.map((point) => point[1]);
    let latMin = Math.min(...lats);
    let latMax = Math.max(...lats);
    let lonMin = Math.min(...lons);
    let lonMax = Math.max(...lons);
    if (latMin === latMax) { latMin -= 0.01; latMax += 0.01; }
    if (lonMin === lonMax) { lonMin -= 0.01; lonMax += 0.01; }
    const routes = segments.map((segment) => {
      const points = segment.points.map(([lat, lon]) => {
        const x = pad + (lon - lonMin) / (lonMax - lonMin) * (width - 2 * pad);
        const y = height - pad - (lat - latMin) / (latMax - latMin) * (height - 2 * pad);
        return `${x.toFixed(1)},${y.toFixed(1)}`;
      }).join(" ");
      return `<polyline points="${points}" fill="none" stroke="${escapeHtml(segment.color)}" stroke-width="3.5" opacity="0.7"><title>Route ${escapeHtml(segment.route)}</title></polyline>`;
    }).join("");
    const points = mapped.map((item) => {
      const x = pad + (Number(item.lon) - lonMin) / (lonMax - lonMin) * (width - 2 * pad);
      const y = height - pad - (Number(item.lat) - latMin) / (latMax - latMin) * (height - 2 * pad);
      const radius = markerRadius(item.score);
      const labelY = Math.max(18, y - radius - 7);
      const title = `Route ${item.route} at ${item.hour}: ${item.location} (${item.priority}, ${item.scoreLabel})`;
      return `<circle cx="${x.toFixed(1)}" cy="${y.toFixed(1)}" r="${radius.toFixed(1)}" fill="${priorityColor(item.priority)}" fill-opacity="0.84" stroke="#ffffff" stroke-width="2"><title>${escapeHtml(title)}</title></circle>` +
        `<text x="${x.toFixed(1)}" y="${labelY.toFixed(1)}" text-anchor="middle" font-size="11" fill="#1f2933" font-weight="700">${escapeHtml(item.route)}</text>`;
    }).join("");
    return `
      <svg class="prediction-map" viewBox="0 0 ${width} ${height}" role="img" aria-label="Map of likely ${escapeHtml(config.title)} bus-bunching locations">
        <rect x="0" y="0" width="${width}" height="${height}" fill="#eef4f7"></rect>
        <path d="M88 336 C190 292 268 304 372 248 C470 196 558 136 680 74" fill="none" stroke="#c6d6df" stroke-width="16" stroke-linecap="round" opacity="0.72"></path>
        <path d="M120 84 C196 150 238 206 340 224 C448 244 512 300 638 338" fill="none" stroke="#d5dde3" stroke-width="10" stroke-linecap="round" opacity="0.78"></path>
        ${routes}
        ${points}
      </svg>
    `;
  };

  const renderPredictionMap = (items) => {
    const body = document.getElementById("prediction-map-body");
    const list = document.getElementById("prediction-map-list");
    const mapEl = document.getElementById("prediction-leaflet-map");
    const fallbackEl = document.getElementById("prediction-map-fallback");
    const emptyEl = document.getElementById("prediction-map-empty");
    if (!body) return;
    const segments = visibleRouteSegments();
    const seen = new Set();
    const mapped = items
      .filter((item) => item.lat !== null && item.lat !== undefined && item.lat !== "" &&
        item.lon !== null && item.lon !== undefined && item.lon !== "" &&
        Number.isFinite(Number(item.lat)) && Number.isFinite(Number(item.lon)))
      .sort((a, b) => (b.score - a.score) || (b.count - a.count))
      .filter((item) => {
        const key = `${item.day}|${item.stopId}|${item.route}|${item.hour}`;
        if (seen.has(key)) return false;
        seen.add(key);
        return true;
      })
      .slice(0, config.concisePredictions ? items.length : 10);
    if (emptyEl) emptyEl.hidden = mapped.length > 0;
    if (window.L && mapEl) {
      if (fallbackEl) fallbackEl.hidden = true;
      if (!predictionMap) {
        predictionMap = L.map(mapEl, { preferCanvas: true, scrollWheelZoom: false });
        L.tileLayer("https://{s}.tile.openstreetmap.org/{z}/{x}/{y}.png", {
          maxZoom: 19,
          attribution: "&copy; OpenStreetMap contributors"
        }).addTo(predictionMap);
        predictionRouteLayer = L.layerGroup().addTo(predictionMap);
        predictionLayer = L.layerGroup().addTo(predictionMap);
        predictionMap.setView(config.mapCenter, 13);
      }
      predictionLayer.clearLayers();
      predictionRouteLayer.clearLayers();
      const bounds = L.latLngBounds([]);
      segments.forEach((segment) => {
        const outline = L.polyline(segment.points, {
          color: "#1f2933",
          weight: 6.5,
          opacity: 0.14
        }).addTo(predictionRouteLayer);
        L.polyline(segment.points, {
          color: segment.color || "#2f6f9f",
          weight: 3.5,
          opacity: 0.7
        })
          .bindTooltip(`Route ${escapeHtml(segment.route)}${segment.direction ? " direction " + escapeHtml(segment.direction) : ""}`, { sticky: true })
          .addTo(predictionRouteLayer);
        bounds.extend(outline.getBounds());
      });
      mapped.forEach((item) => {
        const latLng = [Number(item.lat), Number(item.lon)];
        L.circleMarker(latLng, {
          radius: markerRadius(item.score),
          color: "#ffffff",
          weight: 2,
          fillColor: priorityColor(item.priority),
          fillOpacity: 0.84
        })
          .bindPopup(popupHtml(item))
          .bindTooltip(`Route ${escapeHtml(item.route)} at ${escapeHtml(item.hour)}: ${escapeHtml(item.priority)}`, { sticky: true })
          .addTo(predictionLayer);
        bounds.extend(latLng);
      });
      if (bounds.isValid()) {
        predictionMap.fitBounds(bounds, { padding: [28, 28], maxZoom: 15 });
      }
      setTimeout(() => predictionMap.invalidateSize(), 0);
    } else if (fallbackEl) {
      if (mapEl) mapEl.hidden = true;
      fallbackEl.hidden = !mapped.length && !segments.length;
      fallbackEl.innerHTML = fallbackEl.hidden ? "" : fallbackSvg(mapped, segments);
    }
    if (list) {
      const cardHtml = (item) => `
        <li>
          <span class="priority-chip ${priorityClass(item.priority)}">${escapeHtml(item.priority)}</span>
          <strong>Route ${escapeHtml(item.route)} at ${escapeHtml(item.hour)}</strong>
          <span>${escapeHtml(item.location)}</span>
          ${config.concisePredictions ? "" : `<small>${escapeHtml(item.day)}</small>`}
        </li>
      `;
      if (config.concisePredictions && (horizonSelect?.value === "rest-week" || new Set(mapped.map((item) => item.day)).size > 1)) {
        const groups = new Map();
        mapped.forEach((item) => {
          const key = item.date || item.day;
          if (!groups.has(key)) groups.set(key, []);
          groups.get(key).push(item);
        });
        const dateOrder = Array.from(new Set(items.map((item) => item.date || item.day))).sort();
        list.innerHTML = dateOrder.filter((key) => groups.has(key)).map((key) => {
          const group = groups.get(key);
          return `<li class="prediction-date-group" data-prediction-date="${escapeHtml(key)}">
            <h3>${escapeHtml(group[0].day)}</h3>
            <ul class="prediction-map-list">${group.map(cardHtml).join("")}</ul>
          </li>`;
        }).join("");
      } else {
        list.innerHTML = mapped.map(cardHtml).join("");
      }
    }
  };

  const renderSelectedHorizon = () => {
    const horizon = predictionHorizons[horizonSelect?.value || "rest-day"];
    if (!horizon) return;
    renderPredictionMap(horizon.items);
    setText("prediction-map-status", `${horizon.label}. ${config.timeLabel} time.`);
    setText("prediction-map-watchlist-date", `${horizon.label}. ${config.timeLabel} time.`);
  };
  if (horizonSelect) horizonSelect.addEventListener("change", renderSelectedHorizon);
  const updateRouteSelection = () => {
    const selectedCount = routeCheckboxes.filter((checkbox) => checkbox.checked).length;
    if (routesAll) {
      routesAll.checked = selectedCount === routeCheckboxes.length;
      routesAll.indeterminate = selectedCount > 0 && selectedCount < routeCheckboxes.length;
    }
    if (routeSelection) {
      routeSelection.hidden = !routesToggle.checked;
      routeSelection.disabled = !routesToggle.checked;
    }
    renderSelectedHorizon();
  };
  routesToggle?.addEventListener("change", updateRouteSelection);
  routesAll?.addEventListener("change", () => {
    routeCheckboxes.forEach((checkbox) => { checkbox.checked = routesAll.checked; });
    updateRouteSelection();
  });
  routeCheckboxes.forEach((checkbox) => checkbox.addEventListener("change", updateRouteSelection));

  const initTabs = () => {
    const buttons = Array.from(document.querySelectorAll("[data-tab-target]"));
    const panels = Array.from(document.querySelectorAll("[data-tab-panel]"));
    if (!buttons.length || !panels.length) return;
    const activate = (target, updateHash = true) => {
      buttons.forEach((button) => {
        const selected = button.dataset.tabTarget === target;
        button.setAttribute("aria-selected", selected ? "true" : "false");
        button.tabIndex = selected ? 0 : -1;
      });
      panels.forEach((panel) => {
        panel.hidden = panel.dataset.tabPanel !== target;
      });
      if (target === "predictions" && predictionMap) {
        setTimeout(() => predictionMap.invalidateSize(), 0);
      }
      if (updateHash) history.replaceState(null, "", `#${target}`);
    };
    buttons.forEach((button) => {
      button.addEventListener("click", () => activate(button.dataset.tabTarget));
      button.addEventListener("keydown", (event) => {
        if (!["ArrowLeft", "ArrowRight"].includes(event.key)) return;
        event.preventDefault();
        const index = buttons.indexOf(button);
        const direction = event.key === "ArrowRight" ? 1 : -1;
        const next = buttons[(index + direction + buttons.length) % buttons.length];
        next.focus();
        activate(next.dataset.tabTarget);
      });
    });
    const requested = location.hash.replace("#", "");
    const initial = buttons.some((button) => button.dataset.tabTarget === requested) ? requested : "predictions";
    activate(initial, false);
  };

  const renderRows = (bodyId, rows, colspan, empty) => {
    const body = document.getElementById(bodyId);
    if (!body) return;
    body.innerHTML = rows.length
      ? rows.map((row) => `<tr>${row.map((value) => `<td>${escapeHtml(value)}</td>`).join("")}</tr>`).join("")
      : `<tr><td colspan="${colspan}">${escapeHtml(empty)}</td></tr>`;
  };

  const ALERT_LEAD_MINUTES = config.key === "appalcart" ? 30 : 60;
  const NOTIF_PREF_KEY = `${config.key}_desktop_alerts_enabled`;
  const NOTIF_SENT_KEY = `${config.key}_notified_events_v2`;
  const toggleBtn = document.getElementById("desktop-alert-toggle");
  const testBtn = document.getElementById("desktop-alert-test");

  const isAlertsEnabled = () =>
    "Notification" in window &&
    Notification.permission === "granted" &&
    localStorage.getItem(NOTIF_PREF_KEY) === "true";

  const syncAlertControls = () => {
    if (!toggleBtn) return;
    if (!("Notification" in window)) {
      toggleBtn.hidden = true;
      return;
    }
    if (Notification.permission === "denied") {
      toggleBtn.textContent = "Desktop alerts blocked in browser";
      toggleBtn.disabled = true;
      if (testBtn) testBtn.hidden = true;
      return;
    }
    const active = isAlertsEnabled();
    toggleBtn.textContent = active ? "Desktop alerts: ON" : "Enable desktop alerts";
    toggleBtn.style.background = active ? "#1f3a5f" : "#ffffff";
    toggleBtn.style.color = active ? "#ffffff" : "#1f3a5f";
    if (testBtn) testBtn.hidden = !active;
  };

  const sendDesktopAlert = (title, body, tag, requireInteraction = false) => {
    if (!isAlertsEnabled()) return;
    const notification = new Notification(title, {
      body,
      tag,
      requireInteraction
    });
    notification.onclick = () => {
      window.focus();
      notification.close();
    };
  };

  toggleBtn?.addEventListener("click", async () => {
    if (!("Notification" in window)) return;
    if (isAlertsEnabled()) {
      localStorage.setItem(NOTIF_PREF_KEY, "false");
      syncAlertControls();
      return;
    }
    const permission =
      Notification.permission === "granted"
        ? "granted"
        : await Notification.requestPermission();
    if (permission === "granted") {
      localStorage.setItem(NOTIF_PREF_KEY, "true");
      syncAlertControls();
      sendDesktopAlert(
        `${config.title} Desktop Alerts Enabled`,
        `You will be notified ${ALERT_LEAD_MINUTES} minutes before High-priority predicted bus bunching hotspots.`,
        `${config.key}-alerts-enabled`
      );
    } else {
      syncAlertControls();
    }
  });

  testBtn?.addEventListener("click", () => {
    sendDesktopAlert(
      `${config.title} Test Alert`,
      `Desktop alerts are enabled for High-priority windows within ${ALERT_LEAD_MINUTES} minutes.`,
      `${config.key}-test-${Date.now()}`
    );
  });

  const checkDesktopNotifications = (items, nowAgency) => {
    if (!isAlertsEnabled()) return;
    let sentKeys;
    try {
      sentKeys = new Set(JSON.parse(localStorage.getItem(NOTIF_SENT_KEY) || "[]"));
    } catch {
      sentKeys = new Set();
    }
    const dateStamp = `${nowAgency.getUTCFullYear()}-${String(nowAgency.getUTCMonth() + 1).padStart(2, "0")}-${String(nowAgency.getUTCDate()).padStart(2, "0")}`;
    let changed = false;
    items.filter((item) => item.priority === "High").forEach((item) => {
      const eventHour = hourNumber(item.hour);
      if (eventHour === null) return;
      const eventTime = new Date(nowAgency);
      eventTime.setUTCHours(eventHour, 0, 0, 0);
      const minutesUntil = (eventTime.getTime() - nowAgency.getTime()) / 60000;
      if (minutesUntil <= 0 || minutesUntil > ALERT_LEAD_MINUTES) return;
      const key = `${dateStamp}|${item.route}|${item.hour}|${item.stopId}|${item.directionId || ""}|${ALERT_LEAD_MINUTES}m`;
      if (sentKeys.has(key)) return;
      sentKeys.add(key);
      changed = true;
      const directionSuffix = config.key === "madison-metro" && item.directionLabel ? ` (${item.directionLabel})` : "";
      sendDesktopAlert(
        `${config.title} High-Priority ${ALERT_LEAD_MINUTES}-Minute Warning: Route ${item.route}${directionSuffix} at ${item.hour}`,
        `${item.location}${directionSuffix} - in ~${Math.round(minutesUntil)} min (${item.scoreLabel})`,
        key,
        true
      );
    });
    if (changed) {
      try {
        localStorage.setItem(NOTIF_SENT_KEY, JSON.stringify(Array.from(sentKeys).slice(-400)));
      } catch {
        // Ignore storage errors.
      }
    }
  };

  syncAlertControls();

  const predictionTableState = new Map();
  const compareRoutes = (left, right) => left.localeCompare(right, undefined, { numeric: true });
  const compareTimes = (left, right) => left.date.localeCompare(right.date) || left.hour.localeCompare(right.hour);
  const renderPredictionTable = (key) => {
    const state = predictionTableState.get(key);
    if (!state) return;
    const values = Object.fromEntries(Array.from(state.form.querySelectorAll("[data-prediction-filter]"))
      .map((control) => [control.dataset.predictionFilter, control.value]));
    const search = values.search.trim().toLowerCase();
    const matches = state.items.filter((item) =>
      ["route", "date", "priority", "hour"].every((field) => !values[field] || item[field] === values[field]) &&
      (!search || `${item.location} ${item.stopId} ${item.stopName}`.toLowerCase().includes(search))
    );
    matches.sort((left, right) => {
      if (values.sort === "time") return compareTimes(left, right) || right.score - left.score || compareRoutes(left.route, right.route);
      if (values.sort === "route") return compareRoutes(left.route, right.route) || compareTimes(left, right) || right.score - left.score;
      return right.score - left.score || compareTimes(left, right) || compareRoutes(left.route, right.route);
    });
    const shown = matches.slice(0, state.limit);
    renderRows(`pred-${key}-body`, itemRows(shown), 7,
      state.items.length ? "No alerts match these filters. Try changing or resetting the filters." : "No recurring hotspots for this period.");
    setText(`pred-${key}-results`, `Showing ${shown.length} of ${matches.length} matching forecast windows. Filters apply to this table only.`);
    const more = document.getElementById(`pred-${key}-more`);
    if (more) more.hidden = shown.length >= matches.length;
  };

  document.querySelectorAll("[data-prediction-table]").forEach((form) => {
    const key = form.dataset.predictionTable;
    const state = { form, items: [], limit: 50 };
    predictionTableState.set(key, state);
    const applyFilters = () => {
      state.limit = 50;
      renderPredictionTable(key);
    };
    form.addEventListener("submit", (event) => event.preventDefault());
    form.addEventListener("input", applyFilters);
    form.addEventListener("change", applyFilters);
    form.addEventListener("reset", (event) => {
      event.preventDefault();
      form.querySelectorAll("[data-prediction-filter]").forEach((control) => {
        control.value = control.dataset.predictionFilter === "sort" ? "score" : "";
      });
      applyFilters();
    });
    document.getElementById(`pred-${key}-more`)?.addEventListener("click", () => {
      state.limit += 50;
      renderPredictionTable(key);
    });
  });

  const updatePredictionTable = (key, items) => {
    const state = predictionTableState.get(key);
    if (!state) return;
    state.items = items;
    const defaults = { route: "All routes", date: "All dates", priority: "All priorities", hour: "All hours" };
    Object.keys(defaults).forEach((field) => {
      const control = state.form.querySelector(`[data-prediction-filter="${field}"]`);
      const selected = control.value;
      const choices = Array.from(new Set(items.map((item) => item[field]))).sort((left, right) =>
        field === "route" ? compareRoutes(left, right) : field === "priority"
          ? ["High", "Medium", "Monitor"].indexOf(left) - ["High", "Medium", "Monitor"].indexOf(right)
          : left.localeCompare(right));
      if (selected && !choices.includes(selected)) choices.push(selected);
      control.innerHTML = `<option value="">${defaults[field]}</option>` + choices.map((value) => {
        const label = field === "date" ? (items.find((item) => item.date === value)?.day || value) : value;
        return `<option value="${escapeHtml(value)}">${escapeHtml(label)}</option>`;
      }).join("");
      control.value = selected;
    });
    renderPredictionTable(key);
  };

  const refreshPage = (stats) => {
    const dates = Array.from(stats.dates).sort();
    const dateRange = dates.length > 1 ? `${dates[0]} to ${dates[dates.length - 1]}` : (dates[0] || "No observations yet");
    const predictionStats = activePredictionStats(stats);

    setText("metric-total-obs", formatNumber(stats.total));
    setText("metric-status", stats.total ? "Prediction ready" : "No observations");
    setText("metric-date-range", dateRange);
    setText("metric-stops", formatNumber(stats.stops.size));
    setText("metric-routes", `${formatNumber(stats.routes.size)} routes affected`);
    setText("pred-history-range", dateRange);

    const instant = new Date();
    const today = agencyWallTime(instant);
    const nextHourAt = agencyWallTime(new Date(instant.getTime() + 3600000));
    const nextHour = nextHourAt.getUTCHours();
    const weekEnd = new Date(today);
    const remainingDays = (7 - today.getUTCDay()) % 7;
    weekEnd.setUTCDate(weekEnd.getUTCDate() + remainingDays);
    const timeLabel = (value) => value.toLocaleTimeString("en-US", { hour: "numeric", minute: "2-digit", timeZone: "UTC" });
    const nextHourText = `${dayLabel(today)} ${timeLabel(today)} to ${dayLabel(nextHourAt)} ${timeLabel(nextHourAt)}`;
    const restDayText = dayLabel(today);
    const weekText = `${dayLabel(today)}-${dayLabel(weekEnd)}`;
    setText("pred-next-hour-date", nextHourText);
    const nextHourNote = document.getElementById("pred-next-hour-date")?.parentElement.querySelector("small");
    if (nextHourNote) nextHourNote.textContent = config.forecastIssuedAt
      ? `Forecast issued ${config.forecastIssuedAt}; displayed time horizon refreshes every minute`
      : `Historical outlook; displayed time horizon refreshes every minute`;
    setText("pred-rest-day-date", restDayText);
    setText("pred-week-date", weekText);
    setText("pred-next-hour-title", `Next hour (${nextHourText})`);
    setText("pred-rest-day-title", `Rest of day (${restDayText}, from ${timeLabel(today)})`);
    setText("pred-week-title", `Rest of week (${weekText})`);

    const nextHourItems = predictionItemsForDate(predictionStats, today, { limit: 4, onlyHour: today.getUTCHours() });
    if ((today.getUTCMinutes() || today.getUTCSeconds()) && (nextHourAt.getUTCDate() !== today.getUTCDate() || nextHour !== today.getUTCHours())) {
      nextHourItems.push(...predictionItemsForDate(predictionStats, nextHourAt, { limit: 4, onlyHour: nextHour }));
    }
    const restDayItems = predictionItemsForDate(predictionStats, today, { limit: 8, minHour: today.getUTCHours() });
    const weekItems = [...restDayItems];
    for (let offset = 1; offset <= remainingDays; offset += 1) {
      const target = new Date(today);
      target.setUTCDate(target.getUTCDate() + offset);
      weekItems.push(...predictionItemsForDate(predictionStats, target, { limit: 2 }));
    }
    const viewNextHourItems = predictionViewItems(nextHourItems);
    const viewRestDayItems = predictionViewItems(restDayItems);
    const viewWeekItems = predictionViewItems(weekItems);
    const topRouteFromView = (items) => {
      if (items.length) {
        const routeScores = new Map();
        items.forEach((item) => routeScores.set(item.route, Math.max(routeScores.get(item.route) || 0, Number(item.score || 0))));
        return Array.from(routeScores.entries()).sort((left, right) => right[1] - left[1])[0]?.[0] || "n/a";
      }
      return Array.from(predictionStats.routeCounts.entries())
        .filter(([route]) => (route80Enabled() || route !== "80") && (!abCombinedEnabled() || ["A", "B"].includes(route)))
        .sort((a, b) => b[1] - a[1])[0]?.[0] || "n/a";
    };
    setText("pred-top-route", topRouteFromView(viewRestDayItems.length ? viewRestDayItems : viewWeekItems));
    if (config.concisePredictions) {
      const tableNextHour = predictionItemsForDate(predictionStats, today, { limit: Infinity, onlyHour: today.getUTCHours() });
      if ((today.getUTCMinutes() || today.getUTCSeconds()) && (nextHourAt.getUTCDate() !== today.getUTCDate() || nextHour !== today.getUTCHours())) {
        tableNextHour.push(...predictionItemsForDate(predictionStats, nextHourAt, { limit: Infinity, onlyHour: nextHour }));
      }
      const tableRestDay = predictionItemsForDate(predictionStats, today, { limit: Infinity, minHour: today.getUTCHours() });
      const tableWeek = [...tableRestDay];
      for (let offset = 1; offset <= remainingDays; offset += 1) {
        const target = new Date(today);
        target.setUTCDate(target.getUTCDate() + offset);
        tableWeek.push(...predictionItemsForDate(predictionStats, target, { limit: Infinity }));
      }
      updatePredictionTable("next-hour", predictionViewItems(tableNextHour));
      updatePredictionTable("rest-day", predictionViewItems(tableRestDay));
      updatePredictionTable("week", predictionViewItems(tableWeek));
    } else {
      renderRows("pred-next-hour-body", itemRows(viewNextHourItems), 7, "No forecast windows for this period.");
      renderRows("pred-rest-day-body", itemRows(viewRestDayItems), 7, "No forecast windows for this period.");
      renderRows("pred-week-body", itemRows(viewWeekItems), 7, "No forecast windows for this period.");
    }
    predictionHorizons = {
      "next-hour": { items: viewNextHourItems, label: `Next hour: ${nextHourText}` },
      "rest-day": { items: viewRestDayItems, label: `Rest of the day: ${restDayText}, from ${timeLabel(today)}` },
      "rest-week": { items: viewWeekItems, label: `Rest of the week: ${weekText} (through Sunday)` }
    };
    renderSelectedHorizon();
    checkDesktopNotifications(viewRestDayItems, today);

    const stopRows = Array.from(stats.stopCounts.values())
      .sort((a, b) => b.count - a.count)
      .slice(0, 10)
      .map((stop) => [stop.stopName, stop.stopId, stop.routes.size, stop.count]);
    renderRows("top-stops-body", stopRows, 4, "No stop-level locations are available.");
  };

  let currentStats = null;
  const refreshCurrentView = () => {
    if (currentStats) refreshPage(currentStats);
  };
  madisonRoute80Toggle?.addEventListener("change", refreshCurrentView);
  madisonPredictionModes.forEach((control) => control.addEventListener("change", refreshCurrentView));
  const updateFromRows = (rows) => {
    const stats = buildStats(rows);
    currentStats = stats;
    refreshPage(currentStats);
  };
  const checkSnapshot = async () => {
    try {
      const response = await fetch(`../site_manifest.json?check=${Date.now()}`, { cache: "no-store" });
      if (!response.ok) return;
      const manifest = await response.json();
      if (manifest.snapshot_id && manifest.snapshot_id !== config.snapshotId) {
        const target = new URL(location.href);
        target.searchParams.set("snapshot", manifest.snapshot_id);
        location.replace(target.href);
      }
    } catch (error) {
      console.warn("Snapshot check unavailable; retaining the complete current snapshot.", error);
    }
  };
  setInterval(checkSnapshot, 300000);
  initTabs();
  const initialMapBody = document.getElementById("prediction-map-body");
  if (initialMapBody?.dataset.initialPredictionMap) {
    try {
      if (initialMapBody.dataset.predictionHorizons) {
        predictionHorizons = JSON.parse(initialMapBody.dataset.predictionHorizons);
        renderSelectedHorizon();
      } else {
        renderPredictionMap(JSON.parse(initialMapBody.dataset.initialPredictionMap));
      }
    } catch (error) {
      console.warn("Unable to initialize the prediction map from build-time data.", error);
    }
  }
  const embeddedHistory = document.getElementById(`${config.key}-event-history`);
  const embeddedSummary = document.getElementById(`${config.key}-event-summary`);
  if (embeddedSummary) {
    currentStats = statsFromSummary(JSON.parse(embeddedSummary.textContent));
    refreshPage(currentStats);
  } else if (embeddedHistory) {
    updateFromRows(JSON.parse(embeddedHistory.textContent));
  }
  setInterval(() => {
    if (currentStats) refreshPage(currentStats);
  }, 60000);
  document.addEventListener("visibilitychange", () => {
    if (!document.hidden && currentStats) { refreshPage(currentStats); checkSnapshot(); }
  });
})();
</script>
""".strip().replace("__AGENCY_CONFIG__", json_for_script(config))


def route_map_watchlist_panel(partner: dict) -> str:
    event_path = partner_event_path(partner["key"])
    if not event_path.exists():
        return f"""
<aside class="panel route-map-side">
  <h2>Prediction Watchlist</h2>
  <div class="callout">Add the {safe(partner['title'])} event CSV to populate route-hour prediction windows.</div>
</aside>
""".strip()
    stats = load_event_export(event_path, partner_key=partner["key"])
    summary = summarize_stats({"gtfs_profiles": {}}, partner, stats, include_service=False)
    generated_at = agency_now(partner)
    forecast = published_forecast(partner["key"])
    if forecast is not None:
        remaining = [item for item in forecast["items"] if datetime.fromisoformat(item["window_end_utc"]) > generated_at.astimezone(timezone.utc)]
        rows = prediction_rows_from_items(sorted(remaining, key=lambda item: item["score"], reverse=True)[:5])
    else:
        rows = recurring_prediction_rows_for_date(summary, generated_at.date(), limit=5, min_hour=generated_at.hour)
        if not rows:
            rows = upcoming_prediction_rows(summary, generated_at.date() + timedelta(days=1), days=3, per_day=2)[:5]
    if rows:
        items = []
        for day, route, hour, location, priority_text, score, evidence in rows:
            items.append(f"""
<li>
  <strong>Route {safe(route)} at {safe(hour)}</strong>
  <span>{safe(location)}</span>
  <small>{safe(day)} | {safe(priority_text)} | {safe(score)} | {safe(evidence)}</small>
</li>""")
        list_html = f'<ul class="watchlist">{("").join(items)}</ul>'
    else:
        list_html = '<div class="callout">No remaining prediction windows are available from the current export.</div>'
    return f"""
<aside class="panel route-map-side">
  <p class="eyebrow">Prediction Watchlist</p>
  <h2>Route-Hour Windows To Watch</h2>
  <p>Relative priority uses {'published daily forecasts' if forecast is not None else 'historical route-hour-stop patterns'}. Times are {safe(partner['time_label'])} time. Mapped forecast locations are representative.</p>
  {list_html}
  <p class="map-note">This map combines observed bunching locations with prioritized route-hour windows for operational review.</p>
</aside>
""".strip()


def route_overlay_page(partner: dict) -> str:
    payload = build_route_overlay_payload(partner["key"])
    summary = payload.get("summary") or {}
    route_options = payload.get("route_options") or []
    period_options = payload.get("period_options") or []
    route_option_html = '<option value="all">All routes</option>' + "".join(
        f'<option value="{safe(route)}">Route {safe(route)}</option>' for route in route_options
    )
    period_option_html = '<option value="all">All day</option>' + "".join(
        f'<option value="{safe(period)}">{safe(period)}</option>' for period in period_options
    )
    route_counts = Counter()
    for event_bin in payload.get("event_bins") or []:
        route_counts[event_bin.get("route", "Route unknown")] += to_int(event_bin.get("events"))
    route_rows = [[route, count] for route, count in route_counts.most_common(10)]

    if payload.get("available"):
        map_section = f"""
<div class="panel route-map-panel" aria-label="Route overlay map">
  <div class="route-map-toolbar">
    <label class="route-map-control">
      <span>Route</span>
      <select id="routeFilter">{route_option_html}</select>
    </label>
    <label class="route-map-control">
      <span>Time period</span>
      <select id="periodFilter">{period_option_html}</select>
    </label>
    <div class="route-map-stats" id="routeMapStats"></div>
  </div>
  <div id="routeOverlayMap" class="route-map-canvas"></div>
</div>
""".strip()
        body_extra = f"""
<script src="https://unpkg.com/leaflet@1.9.4/dist/leaflet.js"></script>
<script>
(() => {{
  const payload = {json_for_script(payload)};
  const routeSegments = payload.route_segments || [];
  const eventBins = payload.event_bins || [];
  const mapEl = document.getElementById("routeOverlayMap");
  const routeFilter = document.getElementById("routeFilter");
  const periodFilter = document.getElementById("periodFilter");
  const statsEl = document.getElementById("routeMapStats");
  if (!mapEl || !window.L) return;

  const map = L.map(mapEl, {{ preferCanvas: true }});
  L.tileLayer("https://{{s}}.tile.openstreetmap.org/{{z}}/{{x}}/{{y}}.png", {{
    maxZoom: 19,
    attribution: "&copy; OpenStreetMap contributors"
  }}).addTo(map);
  const routeGroup = L.layerGroup().addTo(map);
  const markerGroup = L.layerGroup().addTo(map);

  const escapeHtml = (value) => String(value || "")
    .replaceAll("&", "&amp;")
    .replaceAll("<", "&lt;")
    .replaceAll(">", "&gt;")
    .replaceAll('"', "&quot;")
    .replaceAll("'", "&#039;");

  const markerRadius = (count, maximum) => {{
    const scaled = Math.sqrt(count / Math.max(1, maximum));
    return Math.max(5, Math.min(24, 5 + scaled * 19));
  }};

  const popupHtml = (item) => {{
    const routeRows = Object.entries(item.routes)
      .sort((a, b) => b[1] - a[1])
      .slice(0, 6)
      .map(([route, count]) => `Route ${{escapeHtml(route)}}: ${{count.toLocaleString()}}`)
      .join("<br>");
    return `<strong>${{escapeHtml(item.stopName)}}</strong><br>` +
      `Stop ID: ${{escapeHtml(item.stopId)}}<br>` +
      `Stop-level observations: ${{item.events.toLocaleString()}}<br>` +
      routeRows;
  }};

  const render = () => {{
    const selectedRoute = routeFilter.value;
    const selectedPeriod = periodFilter.value;
    routeGroup.clearLayers();
    markerGroup.clearLayers();
    const bounds = L.latLngBounds([]);

    routeSegments.forEach((segment) => {{
      if (selectedRoute !== "all" && segment.route !== selectedRoute) return;
      const selected = selectedRoute !== "all";
      const weight = selected ? 6 : 3.5;
      const outline = L.polyline(segment.points, {{
        color: "#1f2933",
        weight: weight + 3,
        opacity: selected ? 0.24 : 0.14
      }}).addTo(routeGroup);
      L.polyline(segment.points, {{
        color: segment.color || "#2f6f9f",
        weight,
        opacity: selected ? 0.9 : 0.58
      }})
        .bindTooltip(`Route ${{escapeHtml(segment.route)}}${{segment.direction ? " direction " + escapeHtml(segment.direction) : ""}}`, {{ sticky: true }})
        .addTo(routeGroup);
      bounds.extend(outline.getBounds());
    }});

    const grouped = new Map();
    eventBins.forEach((bin) => {{
      if (selectedRoute !== "all" && bin.route !== selectedRoute) return;
      if (selectedPeriod !== "all" && bin.period !== selectedPeriod) return;
      const current = grouped.get(bin.key) || {{
        stopId: bin.stopId,
        stopName: bin.stopName,
        lat: bin.lat,
        lon: bin.lon,
        events: 0,
        routes: {{}}
      }};
      current.events += Number(bin.events || 0);
      current.routes[bin.route] = (current.routes[bin.route] || 0) + Number(bin.events || 0);
      grouped.set(bin.key, current);
    }});

    const markers = Array.from(grouped.values());
    const maxEvents = Math.max(1, ...markers.map((item) => item.events));
    markers.forEach((item) => {{
      const marker = L.circleMarker([item.lat, item.lon], {{
        radius: markerRadius(item.events, maxEvents),
        color: "#ffffff",
        weight: 2,
        fillColor: "#c75146",
        fillOpacity: 0.82
      }})
        .bindPopup(popupHtml(item))
        .bindTooltip(`${{item.stopId}}: ${{item.events.toLocaleString()}} observations`, {{ sticky: true }})
        .addTo(markerGroup);
      bounds.extend(marker.getLatLng());
    }});

    statsEl.textContent = `${{markers.reduce((sum, item) => sum + item.events, 0).toLocaleString()}} stop-level observations at ${{markers.length.toLocaleString()}} stops`;
    if (bounds.isValid()) {{
      map.fitBounds(bounds, {{ padding: [28, 28], maxZoom: 15 }});
    }}
  }};

  routeFilter.addEventListener("change", render);
  periodFilter.addEventListener("change", render);
  render();
}})();
</script>
""".strip()
        head_extra = '<link rel="stylesheet" href="https://unpkg.com/leaflet@1.9.4/dist/leaflet.css">'
    else:
        map_section = """
<div class="panel route-map-panel">
  <h2>Route Overlay Map</h2>
  <div class="callout">The route overlay page needs bus-bunching events plus GTFS routes, trips, and shapes for this agency.</div>
</div>
""".strip()
        body_extra = ""
        head_extra = ""
    watchlist_panel = route_map_watchlist_panel(partner)

    actions = f"""
<div class="route-map-actions">
  <a class="visual-link secondary" href="{safe(partner['key'])}.html">Agency dashboard</a>
</div>
""".strip()
    body = f"""
<section class="hero">
  <div class="section-inner">
    <div class="hero-content">
      <p class="eyebrow">Route Map</p>
      <h1>{safe(partner['title'])} Routes and Bunching Events</h1>
      <p>{safe(partner['subtitle'])}. Observed stop-level bus-bunching locations over GTFS route alignments, with the prediction watchlist separated from historical evidence.</p>
      {actions}
    </div>
  </div>
</section>

<main>
  <div class="section-inner">
    <section class="section metrics-grid" aria-label="Route map metrics">
      {metric("Stop-level observations", fmt_int(summary.get("events")), summary.get("dateRange", "No observations yet"))}
      {metric("Routes affected", fmt_int(summary.get("routes")), "Routes in current event export")}
      {metric("Stops shown", fmt_int(summary.get("shownStops")), "Aggregated observed locations")}
      {metric("Route shapes", fmt_int(summary.get("routeSegments")), "Representative GTFS route alignments")}
    </section>

    <section class="section route-map-workspace" aria-label="Route map and prediction watchlist">
      {map_section}
      {watchlist_panel if watchlist_panel else table("Routes shown on the overlay", ["Route", "Stop-level observations"], route_rows, "No route-level observations are available.")}
    </section>

    {f'<section class="section">{table("Routes shown on the overlay", ["Route", "Stop-level observations"], route_rows, "No route-level observations are available.")}</section>' if watchlist_panel else ""}
  </div>
</main>
"""
    return page_shell(
        f"{partner['title']} Route Map | IP3 Bus Bunching",
        f"{partner['title']} bus-bunching events over route alignments.",
        body,
        active=partner["key"],
        head_extra=head_extra,
        body_extra=body_extra,
    )


def agency_page(data, partner) -> str:
    summary = agency_summary(data, partner)
    status_class = "pending" if summary["events"] == 0 else ""
    status_text = "Data pending" if summary["events"] == 0 else "Prediction ready"
    observation_label = "Stop-level observations" if summary.get("source_label") == "event_csv" else "Detected observations"
    top_route = summary["top_routes"][0][0] if summary["top_routes"] else "n/a"
    busiest_hour = summary["hour_counts"].most_common(1)[0][0] if summary["hour_counts"] else "n/a"
    uses_event_export = summary.get("source_label") == "event_csv"
    if uses_event_export and not summary["events"]:
        status_text = "No observations"
    kcm_extra = ""
    if uses_event_export:
        kcm_extra = event_export_sections(summary, partner["key"])
    elif partner["key"] == "kcm":
        kcm_extra = kcm_operations_sections(data)
    game_day_context = (
        appalcart_game_day_section(summary)
        if partner["key"] == "appalcart" and uses_event_export
        else ""
    )
    agency_dynamic = uses_event_export
    if summary["events"]:
        secondary_panel = ""
    else:
        secondary_panel = next_export_panel(partner, summary)

    route_rows = [[label, count] for label, count in summary["top_routes"]]
    top_route_table = table(
        "Routes with the most observations",
        ["Route", "Detected observations"],
        route_rows,
        "No route-level bus-bunching observations are available for this agency in the current files.",
    )
    stop_table = table(
        "Top stops and corridors",
        ["Stop", "Stop ID", "Routes affected", "Detected observations"],
        summary["top_stops"][:8],
        "No stop-level bus-bunching locations are available for this agency in the current files.",
    )
    madison_operational_panels = ""
    if partner["key"] == "madison-metro" and uses_event_export:
        madison_operational_panels = f"""
      <section class="section two-col">
        {madison_audit_panel(summary)}
        {madison_ab_overlap_panel(summary)}
      </section>

      <section class="section">
        {madison_route80_panel(data)}
      </section>
"""

    if summary["events"] == 0:
        message = (
            "No stop-level observations are present in the supplied snapshot."
            if uses_event_export else "Bus-bunching analysis pending."
        )
        evidence = f"""
<section class="panel">
  <h2>Analysis Status</h2>
  <div class="callout">{safe(message)}</div>
</section>
""".strip()
    elif partner["key"] == "appalcart":
        evidence = f"""
<section class="panel">
  <h2>What The Current Observations Show</h2>
  <p>Patterns concentrate by route, hour, and repeated stop locations.</p>
  <p>Top route: {safe(top_route)}. Busiest hour: {safe(busiest_hour)}.</p>
</section>
""".strip()
    else:
        evidence = f"""
<section class="panel">
  <h2>What The Current Observations Show</h2>
  <p>Patterns concentrate by route, hour, and repeated stop locations.</p>
  <p>Top route: {safe(top_route)}. Busiest hour: {safe(busiest_hour)}.</p>
</section>
""".strip()

    if agency_dynamic:
        embedded_history = (
            f'<script id="{safe(partner["key"])}-event-summary" type="application/json">'
            + json_for_script(event_summary_for_browser(data["partner_stats"][partner["key"]]))
            + '</script>\n'
        )
        body = f"""
<section class="hero">
  <div class="section-inner">
    <div class="hero-content">
      <p class="eyebrow">IP3 Partner Agency</p>
      <h1>{safe(partner['title'])}</h1>
      <p>{safe(partner['subtitle'])}. {safe(partner['description'])}</p>
    </div>
  </div>
</section>

<main>
  <div class="section-inner">
    <section class="section" aria-label="{safe(partner['title'])} dashboard views">
      <div class="tab-list" role="tablist" aria-label="{safe(partner['title'])} dashboard views">
        <button class="tab-button" id="tab-predictions" type="button" role="tab" aria-controls="panel-predictions" aria-selected="true" data-tab-target="predictions">Predictions</button>
        <button class="tab-button" id="tab-historical-data" type="button" role="tab" aria-controls="panel-historical-data" aria-selected="false" data-tab-target="historical-data">Historical Data</button>
      </div>
    </section>

    <section id="panel-predictions" class="tab-panel" role="tabpanel" aria-labelledby="tab-predictions" data-tab-panel="predictions">
      {prediction_section(partner, summary)}
    </section>

    <section id="panel-historical-data" class="tab-panel" role="tabpanel" aria-labelledby="tab-historical-data" data-tab-panel="historical-data" hidden>
      <section class="section metrics-grid" aria-label="Agency metrics">
        {metric("Status", status_text, partner["label"], value_id="metric-status")}
        {metric("Service routes", fmt_int(summary["routes"]), "GTFS routes in the local feed")}
        {metric(observation_label, fmt_int(summary["events"]), summary["date_range"], value_id="metric-total-obs", note_id="metric-date-range")}
        {metric("Stops affected", fmt_int(summary["stops_affected"]), f"{fmt_int(summary['routes_affected'])} routes affected", value_id="metric-stops", note_id="metric-routes")}
      </section>

      <section class="section two-col">
        <div>
          {evidence}
        </div>
        <aside class="panel">
          <h2>Service Profile</h2>
          <p>{service_text(data, partner, summary)}</p>
        </aside>
      </section>

      {kcm_extra}

      {definitions_section()}

      {weather_panel(data, partner)}

      {game_day_context}
      {madison_operational_panels}
    </section>
  </div>
</main>
"""
        return page_shell(
            f"{partner['title']} | IP3 Bus Bunching",
            partner["description"],
            body,
            active=partner["key"],
            head_extra='<link rel="stylesheet" href="https://unpkg.com/leaflet@1.9.4/dist/leaflet.css">'
            + (madison_prediction_styles() if partner["key"] == "madison-metro" else ""),
            body_extra='<script src="https://unpkg.com/leaflet@1.9.4/dist/leaflet.js"></script>\n'
            + embedded_history + agency_csv_refresh_script(partner),
        )

    body = f"""
<section class="hero">
  <div class="section-inner">
    <div class="hero-content">
      <p class="eyebrow">IP3 Partner Agency</p>
      <h1>{safe(partner['title'])}</h1>
      <p>{safe(partner['subtitle'])}. {safe(partner['description'])}</p>
    </div>
  </div>
</section>

<main>
  <div class="section-inner">
    <section class="section metrics-grid" aria-label="Agency metrics">
      {metric("Status", status_text, partner["label"])}
      {metric("Service routes" if summary["routes"] is not None else "Routes affected", fmt_int(summary["routes"] if summary["routes"] is not None else summary["routes_affected"]), "GTFS routes in the local feed" if summary["routes"] is not None else "From uploaded report")}
      {metric(observation_label, fmt_int(summary["events"]), summary["date_range"])}
      {metric("Stops affected", fmt_int(summary["stops_affected"]), f"{fmt_int(summary['routes_affected'])} routes affected" if summary["events"] else "Observation file pending")}
    </section>

    {prediction_section(partner, summary)}

    <section class="section two-col">
      <div>
        {evidence}
      </div>
      <aside class="panel">
        <h2>Service Profile</h2>
        <p>{service_text(data, partner, summary)}</p>
      </aside>
    </section>

    {f'<section class="section two-col">{secondary_panel}</section>' if secondary_panel and not uses_event_export else ''}

    {kcm_extra}

    {definitions_section() if (uses_event_export or summary["events"]) else ""}

    {weather_panel(data, partner)}

    {game_day_context}

    {"" if (uses_event_export or not summary["events"]) else f'''
    <section class="section two-col">
      {bar_chart("Stop-level observations by route", summary["top_routes"], "No route-level bus-bunching observations are available yet.")}
      {hour_chart(summary["hour_counts"])}
    </section>

    <section class="section two-col">
      {map_svg(summary["markers"])}
      {stop_table}
    </section>

    <section class="section">
      {top_route_table}
    </section>
    '''}
  </div>
</main>
"""
    return page_shell(
        f"{partner['title']} | IP3 Bus Bunching",
        partner["description"],
        body,
        active=partner["key"],
        body_extra="",
    )


def definitions_section() -> str:
    return """
<section class="section" aria-labelledby="definitions-heading">
  <div class="section-heading">
    <h2 id="definitions-heading">Shared Terms</h2>
  </div>
  <div class="definition-grid">
    <article class="definition">
      <h3>Bus bunching</h3>
      <p>Two buses on the same route and direction arrive too close together.</p>
    </article>
    <article class="definition">
      <h3>Stop-level observation</h3>
      <p>A detected bunching case at one stop and snapshot. One close bus pair may produce multiple stop-level observations as it travels along the route.</p>
    </article>
    <article class="definition">
      <h3>Bunching severity</h3>
      <p>How close the buses were compared with the bunching threshold. Higher severity means the buses were closer together.</p>
    </article>
    <article class="definition">
      <h3>Recurring bunching</h3>
      <p>Repeat patterns by route, stop, day, or hour.</p>
    </article>
    <article class="definition">
      <h3>Non-recurring bunching</h3>
      <p>Spikes linked to incidents, detours, or other unusual operating conditions.</p>
    </article>
  </div>
</section>
""".strip()


def index_page(data) -> str:
    summaries = {p["key"]: agency_summary(data, p) for p in PARTNERS}

    cards = []
    for partner in PARTNERS:
        summary = summaries[partner["key"]]
        status_class = "profile" if summary["events"] == 0 else ""
        status_text = "Prediction" if summary["events"] else "Open"
        card_note = (
            "Prediction watchlist, observed patterns, and maps."
            if summary["events"]
            else "Agency profile and context."
        )
        cards.append(f"""
<a href="agencies/{partner['key']}.html" class="agency-card">
  <div class="card-top">
    <span class="card-kicker">{safe(partner['subtitle'])}</span>
    <span class="status {status_class}">{safe(status_text)}</span>
  </div>
  <h3>{safe(partner['title'])}</h3>
  <p>{safe(card_note)}</p>
  <span class="card-action">Open prediction <span class="arrow" aria-hidden="true">&rarr;</span></span>
</a>""")

    body = f"""
<section class="hero">
  <div class="section-inner">
    <div class="hero-content">
      <p class="eyebrow">IP3</p>
      <h1>Bus-Bunching Prediction Prototype</h1>
      <p>Select an agency to review priority windows, observed patterns, and maps.</p>
    </div>
  </div>
</section>

<main>
  <div class="section-inner">
    <section class="section" aria-labelledby="agency-heading">
      <div class="section-heading">
        <h2 id="agency-heading">Partner Agencies</h2>
      </div>
      <div class="agency-grid">
        {''.join(cards)}
      </div>
    </section>
  </div>
</main>
"""
    return page_shell("IP3 Bus Bunching Prototype", "IP3 bus-bunching prototype.", body)


def copy_assets() -> None:
    for partner in PARTNERS:
        data_dest_dir = DATA_DIR / partner["key"]
        data_dest_dir.mkdir(parents=True, exist_ok=True)
        event_csv = partner_event_path(partner["key"])
        if event_csv.exists():
            shutil.copy2(event_csv, data_dest_dir / "bus_bunching_events.csv")
        src_dir = visual_source_dir(partner["key"])
        if not src_dir.exists():
            continue
        dest_dir = data_dest_dir / "visuals"
        dest_dir.mkdir(parents=True, exist_ok=True)
        version_dir = dest_dir / SNAPSHOT_ID
        version_dir.mkdir(exist_ok=True)
        for src in src_dir.iterdir():
            if src.is_file() and src.suffix.lower() in {".png", ".html", ".geojson", ".csv"}:
                shutil.copy2(src, dest_dir / src.name)
                shutil.copy2(src, version_dir / src.name)


def main() -> None:
    OUT.mkdir(parents=True, exist_ok=True)
    ASSETS.mkdir(parents=True, exist_ok=True)
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    AGENCIES_DIR.mkdir(parents=True, exist_ok=True)
    data = load_data()

    write(ASSETS / "styles.css", css())
    copy_assets()
    write(OUT / "index.html", index_page(data))
    for partner in PARTNERS:
        write(AGENCIES_DIR / f"{partner['key']}.html", agency_page(data, partner))
        write(AGENCIES_DIR / f"{partner['key']}-route-map.html", route_overlay_page(partner))

    manifest = {
        "snapshot_id": SNAPSHOT_ID,
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "event_sources": {partner["key"]: str(partner_event_path(partner["key"])) for partner in PARTNERS},
        "forecasts": {partner["key"]: (published_forecast(partner["key"]) or {}).get("metadata") for partner in PARTNERS},
        "generated_pages": [
            "index.html",
            *[f"agencies/{partner['key']}.html" for partner in PARTNERS],
            *[f"agencies/{partner['key']}-route-map.html" for partner in PARTNERS],
        ],
        "source_files": [
            "google_transit/agency.txt",
            "google_transit/routes.txt",
            "google_transit/trips.txt",
            "google_transit/stop_times.txt",
            "bus_bunching_events.csv",
            "agency_exports/appalcart/bus_bunching_events.csv",
            "FLH Website/IP3-bus-bunching/assets/data/appalcart/bus_bunching_events.csv",
            "agency_exports/appalcart/bus_bunching_report.txt",
            "agency_exports/madison-metro/bus_bunching_events.csv",
            "FLH Website/IP3-bus-bunching/assets/data/madison-metro/bus_bunching_events.csv",
            "agency_exports/madison-metro/bus_bunching_report.txt",
            "agency_exports/appalcart/weather_history.csv",
            "agency_exports/appalcart/weather_forecast.csv",
            "agency_exports/madison-metro/weather_history.csv",
            "agency_exports/madison-metro/weather_forecast.csv",
            "agency_exports/appalcart/visuals/top_routes.png",
            "agency_exports/appalcart/visuals/top_route_directions.png",
            "agency_exports/appalcart/visuals/top_stops.png",
            "agency_exports/appalcart/visuals/bunching_by_hour.png",
            "agency_exports/appalcart/visuals/route_hour_heatmap.png",
            "agency_exports/appalcart/visuals/top_stop_locations.png",
            "agency_exports/appalcart/visuals/top_stop_locations_map.html",
            "agency_exports/madison-metro/visuals/visuals/top_routes.png",
            "agency_exports/madison-metro/visuals/visuals/top_route_directions.png",
            "agency_exports/madison-metro/visuals/visuals/top_stops.png",
            "agency_exports/madison-metro/visuals/visuals/bunching_by_hour.png",
            "agency_exports/madison-metro/visuals/visuals/route_hour_heatmap.png",
            "agency_exports/madison-metro/visuals/visuals/top_stop_locations.png",
            "agency_exports/madison-metro/visuals/visuals/top_stop_locations_map.html",
            "agency_exports/appalcart/gtfs/agency.txt",
            "agency_exports/appalcart/gtfs/routes.txt",
            "agency_exports/appalcart/gtfs/stops.txt",
            "agency_exports/appalcart/gtfs/trips.txt",
            "agency_exports/appalcart/gtfs/shapes.txt",
            "agency_exports/appalcart/gtfs/stop_times.txt",
            "appalcart_gtfs/agency.txt",
            "appalcart_gtfs/routes.txt",
            "appalcart_gtfs/stops.txt",
            "appalcart_gtfs/trips.txt",
            "appalcart_gtfs/shapes.txt",
            "appalcart_gtfs/stop_times.txt",
            "agency_exports/madison-metro/gtfs/agency.txt",
            "agency_exports/madison-metro/gtfs/routes.txt",
            "agency_exports/madison-metro/gtfs/stops.txt",
            "agency_exports/madison-metro/gtfs/trips.txt",
            "agency_exports/madison-metro/gtfs/shapes.txt",
            "agency_exports/madison-metro/gtfs/stop_times.txt",
            "mmt_gtfs/agency.txt",
            "mmt_gtfs/routes.txt",
            "mmt_gtfs/stops.txt",
            "mmt_gtfs/trips.txt",
            "mmt_gtfs/shapes.txt",
            "mmt_gtfs/stop_times.txt",
            "parameter_model_final/model_ready_dataset.csv",
            "bus_bunching_model_final/bus_bunching_model_scored.csv",
        ],
    }
    write(OUT / "site_manifest.json", json.dumps(manifest, indent=2))
    print(f"Generated {OUT}")


if __name__ == "__main__":
    main()

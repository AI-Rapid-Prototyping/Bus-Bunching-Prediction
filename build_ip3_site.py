"""Build a complete, validated website snapshot from the agency event outputs."""

from __future__ import annotations

import argparse
import csv
import hashlib
import json
import math
import os
import shutil
import subprocess
import sys
import uuid
from datetime import datetime, timezone
from html.parser import HTMLParser
from pathlib import Path
from urllib.parse import unquote, urlsplit


AGENCIES = {
    "madison-metro": ("Outputs/Madison/madison_bunching_events.csv", "make_madison_bus_bunching_visuals.py"),
    "appalcart": ("Outputs/AppalCart/appalcart_bunching_events.csv", "make_appalcart_bus_bunching_visuals.py"),
}
REQUIRED = {"event_date", "route_id", "route_label", "direction_id", "stop_id", "stop_name", "stop_lat", "stop_lon", "event_hour"}


def validate_events(path: Path) -> int:
    with path.open(encoding="utf-8-sig", newline="") as stream:
        reader = csv.DictReader(stream)
        if not REQUIRED.issubset(reader.fieldnames or []):
            raise ValueError(f"Missing event columns in {path}: {sorted(REQUIRED - set(reader.fieldnames or []))}")
        count = 0
        for count, row in enumerate(reader, 1):
            datetime.strptime(row["event_date"], "%Y-%m-%d")
            hour = int(row["event_hour"].split(":")[0])
            if not 0 <= hour <= 23 or not row["route_id"] or not row["stop_id"]:
                raise ValueError(f"Invalid event row {count} in {path}")
            for column, limit in (("stop_lat", 90), ("stop_lon", 180)):
                if row[column].strip():
                    coordinate = float(row[column])
                    if not math.isfinite(coordinate) or abs(coordinate) > limit:
                        raise ValueError(f"Invalid coordinate at row {count} in {path}")
        return count


class LocalReferences(HTMLParser):
    def __init__(self):
        super().__init__()
        self.references = []

    def handle_starttag(self, tag, attrs):
        self.references.extend(value for key, value in attrs if key in {"src", "href"} and value)


def validate_site(site: Path) -> None:
    for path in site.rglob("*.html"):
        parser = LocalReferences()
        parser.feed(path.read_text(encoding="utf-8"))
        for reference in parser.references:
            parsed = urlsplit(reference)
            if parsed.scheme or parsed.netloc or not parsed.path:
                continue
            target = (path.parent / unquote(parsed.path)).resolve()
            if not target.is_relative_to(site.resolve()) or not target.exists():
                raise ValueError(f"Missing or unsafe local reference in {path.name}: {reference}")
    for required in ["index.html", "site_manifest.json", *[f"agencies/{key}.html" for key in AGENCIES]]:
        if not (site / required).is_file():
            raise ValueError(f"Missing website output: {required}")


def contained(path: Path, root: Path) -> Path:
    resolved = path.resolve()
    if not resolved.is_relative_to(root.resolve()) or resolved == root.resolve() or ".git" in resolved.relative_to(root.resolve()).parts:
        raise ValueError(f"Refusing filesystem operation outside the project output: {resolved}")
    return resolved


def build(project_root: Path, output: Path, require_outputs: bool = False) -> dict:
    project_root = project_root.resolve()
    output = contained(output, project_root)
    work = contained(project_root / ".ip3-build", project_root)
    work.mkdir(exist_ok=True)
    sources = {}
    for key, (filename, generator) in AGENCIES.items():
        path = project_root / filename
        if not path.exists() and not require_outputs:
            path = project_root / "agency_exports" / key / "bus_bunching_events.csv"
        sources[key] = {"path": path, "rows": validate_events(path), "generator": generator}
    fingerprint = hashlib.sha256(datetime.now(timezone.utc).isoformat().encode())
    for value in sources.values():
        with value["path"].open("rb") as stream:
            for block in iter(lambda: stream.read(1024 * 1024), b""):
                fingerprint.update(block)
    staging = contained(work / f"snapshot-{uuid.uuid4().hex}", project_root)
    staging.mkdir()
    try:
        site = staging / "site"
        visuals = staging / "visuals"
        for key, value in sources.items():
            destination = visuals / key
            destination.mkdir(parents=True)
            if value["rows"]:
                subprocess.run([sys.executable, str(project_root / value["generator"]), "--events-csv", str(value["path"]), "--output-dir", str(destination)], cwd=project_root, check=True)
        environment = dict(os.environ, IP3_SITE_ROOT=str(project_root), IP3_SITE_OUTPUT=str(site), IP3_VISUAL_ROOT=str(visuals), IP3_SNAPSHOT_ID=fingerprint.hexdigest()[:20])
        subprocess.run([sys.executable, str(project_root / "make_ip3_bus_bunching_site.py")], cwd=project_root, env=environment, check=True)
        for name in ("DOT-logo-2.png",):
            candidates = [project_root / "assets" / name, project_root / "FLH Website" / "IP3-bus-bunching" / "assets" / name]
            source = next((path for path in candidates if path.is_file()), None)
            if source:
                shutil.copy2(source, site / "assets" / name)
        if (project_root / "index.html").is_file():
            shutil.copy2(project_root / "index.html", site / "index.html")
        for filename in ("bus_bunching_model_report.html", "bus_bunching_model_glossary.html", "bus_bunching_model_scored.csv"):
            if (project_root / filename).is_file():
                shutil.copy2(project_root / filename, site / filename)
        manifest_path = site / "site_manifest.json"
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        manifest["event_sources"] = {key: {"path": str(value["path"].relative_to(project_root)), "rows": value["rows"]} for key, value in sources.items()}
        manifest["source_commit"] = os.environ.get("GITHUB_SHA")
        manifest_path.write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
        validate_site(site)
        output.parent.mkdir(parents=True, exist_ok=True)
        backup = contained(output.with_name(output.name + ".previous-" + uuid.uuid4().hex), project_root)
        if output.exists():
            output.rename(backup)
        try:
            site.rename(output)
        except Exception:
            if backup.exists():
                backup.rename(output)
            raise
        if backup.exists():
            shutil.rmtree(contained(backup, project_root))
    finally:
        if staging.exists():
            shutil.rmtree(contained(staging, project_root))
    print(f"Validated complete website snapshot: {output}")
    return manifest


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--project-root", default=str(Path(__file__).resolve().parent))
    parser.add_argument("--output-dir", default=".ip3-build/site")
    parser.add_argument("--require-outputs", action="store_true")
    args = parser.parse_args()
    root = Path(args.project_root).resolve()
    build(root, root / args.output_dir, args.require_outputs)


if __name__ == "__main__":
    main()

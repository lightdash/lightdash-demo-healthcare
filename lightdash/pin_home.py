"""Pin the showcase's lead content to the project's home page.

Lightdash has no pinning in content as code: pinning is a toggle on the API. This script reads which charts and
dashboards are pinned and toggles only the ones in `PINS` that are not, so it is safe to run after every upload.
Uses LIGHTDASH_URL, LIGHTDASH_API_KEY (a service account `ldsvc_` token or a personal `ldpat_` token) and the
project UUID given as the first argument.

Only dashboards are pinned: the home page's Pinned list leaves out charts saved inside a dashboard, and every chart
here is, so a pinned chart would not show.
"""

from __future__ import annotations

import json
import os
import sys
import urllib.request

PINS = {"dashboards": ["readmission-penalties"], "charts": []}


def call(method: str, path: str) -> dict:
    key = os.environ["LIGHTDASH_API_KEY"]
    scheme = "Bearer" if key.startswith("ldsvc_") else "ApiKey"
    request = urllib.request.Request(os.environ["LIGHTDASH_URL"].rstrip("/") + path, method=method,
                                     headers={"Authorization": f"{scheme} {key}", "Content-Type": "application/json"})
    with urllib.request.urlopen(request, timeout=60) as response:
        return json.load(response)["results"]


def main(project: str) -> None:
    for kind, list_path, toggle_path in (("dashboards", f"/api/v1/projects/{project}/dashboards", "/api/v1/dashboards/{}/pinning"),
                                         ("charts", f"/api/v1/projects/{project}/chart-summaries", "/api/v1/saved/{}/pinning")):
        found = {item["slug"]: item for item in call("GET", list_path)}
        for slug in PINS[kind]:
            if slug not in found:
                raise SystemExit(f"{kind[:-1]} {slug!r} is not in the project; upload content first")
            if found[slug].get("pinnedListUuid"):
                print(f"pinned already: {slug}")
                continue
            call("PATCH", toggle_path.format(found[slug]["uuid"]))
            print(f"pinned: {slug}")


if __name__ == "__main__":
    main(sys.argv[1])

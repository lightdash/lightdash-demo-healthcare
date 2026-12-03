"""Wait for every custom chart type's newest version to finish building; fail if any build errored.

The server builds an uploaded chart type in the background and keeps serving the last ready version if the build
fails, so an upload can "succeed" while the chart type stays broken. Run after `lightdash upload --chart-types-only`.

Usage: python3 check_chart_types.py <project uuid>               wait for every build
       python3 check_chart_types.py --uploadable <project uuid>  print the slugs an upload may change
       python3 check_chart_types.py --homepage-names             print each homepage's name, one per line
       python3 check_chart_types.py --thumbnails <project uuid>  set each data app's thumbnail from apps/<app>/thumbnail.png
(LIGHTDASH_URL and LIGHTDASH_API_KEY in the environment)

Chart types installed from Lightdash's chart registry (official ones, with a registrySlug) cannot be overwritten by
upload; the server updates them itself. `--uploadable` leaves them out so the upload only sends the showcase's own.
"""

import json
import os
import re
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

HERE = Path(__file__).resolve().parent
TERMINAL = {"ready", "error"}
WAIT_SECONDS = 15 * 60
POLL_SECONDS = 10


def authorization(token: str) -> str:
    """Service account tokens (ldsvc_) are Bearer tokens; personal access tokens use ApiKey."""
    return f"Bearer {token}" if token.startswith("ldsvc_") else f"ApiKey {token}"


def chart_type(project: str, slug: str) -> dict | None:
    """The chart type with its newest version, or None if the project does not have it yet."""
    request = urllib.request.Request(
        f"{os.environ['LIGHTDASH_URL']}/api/v1/ee/projects/{project}/apps/{slug}?limit=1",
        headers={"Authorization": authorization(os.environ["LIGHTDASH_API_KEY"])})
    try:
        with urllib.request.urlopen(request, timeout=60) as response:
            return json.load(response)["results"]
    except urllib.error.HTTPError as error:
        if error.code == 404:
            return None
        raise


def newest_version(project: str, slug: str) -> dict:
    found = chart_type(project, slug)
    versions = (found or {}).get("versions") or []
    return versions[0] if versions else {"status": "missing"}


def homepage_names() -> list[str]:
    """Names of the homepages in lightdash/homepages (the CLI's --homepages filter matches the document name)."""
    folder = HERE / "homepages"
    names = []
    for path in sorted(folder.glob("*.yml")) if folder.exists() else []:
        match = re.search(r"^name:\s*(.+?)\s*$", path.read_text(), re.M)
        if match:
            names.append(match.group(1).strip("\"'"))
    return names


def thumbnails(project: str) -> int:
    """Upload apps/<app>/thumbnail.png as each app's thumbnail (Lightdash no longer captures them; managing an app's
    thumbnail needs the same rights as editing the app, so this runs with the Admin token)."""
    folder = HERE / "apps"
    failed = 0
    for png in sorted(folder.glob("*/thumbnail.png")) if folder.exists() else []:
        manifest = png.parent / "lightdash-app.yml"
        match = re.search(r"^slug:\s*(\S+)", manifest.read_text(), re.M) if manifest.exists() else None
        slug = match.group(1) if match else png.parent.name
        app = chart_type(project, slug)
        if not app:
            print(f"skip  {slug}: not in the project yet")
            continue
        image = png.read_bytes()
        request = urllib.request.Request(
            f"{os.environ['LIGHTDASH_URL']}/api/v1/ee/projects/{project}/apps/{app['appUuid']}/thumbnail",
            data=image, method="POST",
            headers={"Authorization": authorization(os.environ["LIGHTDASH_API_KEY"]), "Content-Type": "image/png",
                     "Content-Length": str(len(image))})
        try:
            with urllib.request.urlopen(request, timeout=60):
                print(f"ok    {slug} thumbnail ({len(image) // 1024} KB)")
        except urllib.error.HTTPError as error:
            failed += 1
            print(f"FAIL  {slug} thumbnail: {error.code} {error.read()[:300]!r}")
    return 1 if failed else 0


def uploadable(project: str) -> list[str]:
    return [slug for slug in slugs() if not (chart_type(project, slug) or {}).get("registrySlug")]


def slugs() -> list[str]:
    found = []
    for folder in sorted((HERE / "chart-types").iterdir()):
        manifest = folder / "lightdash-app.yml"
        if not manifest.exists():
            continue
        match = re.search(r"^slug:\s*(\S+)", manifest.read_text(), re.M)
        found.append(match.group(1) if match else folder.name)
    return found


def main(project: str) -> int:
    waiting = {slug: None for slug in slugs()}
    deadline = time.monotonic() + WAIT_SECONDS
    failed = 0
    while waiting and time.monotonic() < deadline:
        for slug in list(waiting):
            try:
                version = newest_version(project, slug)
            except urllib.error.HTTPError as error:
                print(f"FAIL  {slug}: {error.code} from the API")
                failed += 1
                del waiting[slug]
                continue
            if version["status"] == "missing":
                print(f"FAIL  {slug}: not in the project")
                failed += 1
                del waiting[slug]
                continue
            if version["status"] not in TERMINAL:
                waiting[slug] = version.get("status")
                continue
            del waiting[slug]
            if version["status"] == "ready":
                print(f"ok    {slug} v{version['version']}")
            else:
                failed += 1
                tail = (version.get("error") or "").strip().splitlines()[-12:]
                print(f"FAIL  {slug} v{version['version']} build errored:\n      " + "\n      ".join(tail))
        if waiting:
            time.sleep(POLL_SECONDS)
    for slug, status in waiting.items():
        print(f"FAIL  {slug}: still {status} after {WAIT_SECONDS // 60} minutes")
        failed += 1
    print(f"{failed} failing")
    return 1 if failed else 0


if __name__ == "__main__":
    if sys.argv[1] == "--homepage-names":
        for name in homepage_names():
            print(name)
        sys.exit(0)
    if sys.argv[1] == "--thumbnails":
        sys.exit(thumbnails(sys.argv[2]))
    if sys.argv[1] == "--uploadable":
        print(" ".join(uploadable(sys.argv[2])))
        sys.exit(0)
    sys.exit(main(sys.argv[1]))

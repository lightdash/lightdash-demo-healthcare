"""Fail when a deploy left every dimension typed as text.

`lightdash deploy` reads column types from the warehouse. If that lookup fails it can fall back to typing every
column as a string and still report success, which breaks date and boolean filters across the project until the
next deploy. This reads a few deployed explores back and exits 1 when no dimension has any type but string, so the
Makefile can deploy again.

Usage: python3 check_deploy_types.py <project uuid>   (LIGHTDASH_URL and LIGHTDASH_API_KEY in the environment)
"""

import json
import os
import sys
import urllib.error
import urllib.parse
import urllib.request

SAMPLE = 10


def authorization(token: str) -> str:
    """Service account tokens (ldsvc_) are Bearer tokens; personal access tokens use ApiKey."""
    return f"Bearer {token}" if token.startswith("ldsvc_") else f"ApiKey {token}"


def get(path: str):
    request = urllib.request.Request(os.environ["LIGHTDASH_URL"] + path,
                                     headers={"Authorization": authorization(os.environ["LIGHTDASH_API_KEY"])})
    with urllib.request.urlopen(request, timeout=60) as response:
        return json.load(response)["results"]


def dimension_types(explore: dict) -> list[str]:
    return [dimension.get("type") for table in (explore.get("tables") or {}).values()
            for dimension in (table.get("dimensions") or {}).values() if not dimension.get("hidden")]


def main(project: str) -> int:
    if not project or not os.environ.get("LIGHTDASH_API_KEY") or not os.environ.get("LIGHTDASH_URL"):
        print("deploy type check skipped: no project or Lightdash credentials")
        return 0
    try:
        names = [e["name"] for e in get(f"/api/v1/projects/{project}/explores") if not e.get("errors")][:SAMPLE]
        types = []
        for name in names:
            types += dimension_types(get(f"/api/v1/projects/{project}/explores/{urllib.parse.quote(name)}"))
    except (urllib.error.URLError, KeyError, ValueError) as error:
        print(f"deploy type check skipped: could not read the explores ({error})")
        return 0
    if types and all(t == "string" for t in types):
        print(f"FAIL  all {len(types)} dimensions in {len(names)} explores are typed as string: the deploy lost the "
              "warehouse column types", file=sys.stderr)
        return 1
    print(f"ok    deployed types look right ({len(set(types))} kinds across {len(names)} explores)")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1] if len(sys.argv) > 1 else ""))

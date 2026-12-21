"""GitHub Release do dumpagent pela API REST: draft com assets e undraft antes do canal."""

from __future__ import annotations

import argparse
import json
import os
import sys
import urllib.error
import urllib.request
from pathlib import Path
from typing import TYPE_CHECKING, Any
from urllib.parse import quote

from deploy.dumpagent.release import resolve_tag, zip_name

if TYPE_CHECKING:
    from collections.abc import Callable

    Http = Callable[[str, str, bytes | None, str], tuple[int, Any]]

API = "https://api.github.com"
_MAX_PAGES = 10


class GithubError(RuntimeError):
    pass


def urllib_http(token: str) -> Http:
    def call(method: str, url: str, body: bytes | None, content_type: str) -> tuple[int, Any]:
        headers = {
            "Authorization": f"Bearer {token}",
            "Accept": "application/vnd.github+json",
            "X-GitHub-Api-Version": "2022-11-28",
            "Content-Type": content_type,
        }
        request = urllib.request.Request(url, data=body, method=method, headers=headers)
        try:
            with urllib.request.urlopen(request, timeout=120) as response:
                raw = response.read()
                return response.status, json.loads(raw) if raw else None
        except urllib.error.HTTPError as error:
            return error.code, error.read().decode("utf-8", "replace")

    return call


def find_release(http: Http, repository: str, tag: str) -> dict[str, Any] | None:
    """Raises:
    GithubError: listagem recusada pela API.
    """
    for page in range(1, _MAX_PAGES + 1):
        url = f"{API}/repos/{repository}/releases?per_page=100&page={page}"
        status, body = http("GET", url, None, "application/json")
        if status != 200:
            raise GithubError(f"github=list status={status}")
        if not body:
            return None
        for release in body:
            if release.get("tag_name") == tag:
                return release
    raise GithubError("github=list pages")


def upload_draft(http: Http, repository: str, tag: str, dist: Path) -> dict[str, Any]:
    """Returns:
    Release em draft com zip, sha256 e release.json; asset homônimo é substituído.
    Raises:
    GithubError: release já publicado ou chamada recusada pela API.
    """
    version, channel = resolve_tag(tag)
    release = find_release(http, repository, tag)
    if release is not None and release.get("draft") is not True:
        raise GithubError(f"release_already_published tag={tag}")
    if release is None:
        release = _create_draft(http, repository, tag, channel == "rc")
    names = (zip_name(version), f"{zip_name(version)}.sha256", "release.json")
    existing = {asset["name"]: asset["id"] for asset in release.get("assets", [])}
    upload = str(release["upload_url"]).split("{", 1)[0]
    for name in names:
        if name in existing:
            _expect(
                http(
                    "DELETE",
                    f"{API}/repos/{repository}/releases/assets/{existing[name]}",
                    None,
                    "application/json",
                ),
                204,
                f"delete_asset name={name}",
            )
        body = (dist / name).read_bytes()
        kind = "application/zip" if name.endswith(".zip") else "application/octet-stream"
        _expect(
            http("POST", f"{upload}?name={quote(name)}", body, kind),
            201,
            f"upload_asset name={name}",
        )
        sys.stdout.write(f"github_release=asset tag={tag} name={name}\n")
    return release


def publish(http: Http, repository: str, tag: str) -> None:
    """Raises:
    GithubError: draft ausente ou resposta que não sai de draft.
    """
    release = find_release(http, repository, tag)
    if release is None or release.get("draft") is not True:
        raise GithubError(f"github=draft_missing tag={tag}")
    body = json.dumps({"draft": False}).encode("utf-8")
    url = f"{API}/repos/{repository}/releases/{release['id']}"
    status, result = http("PATCH", url, body, "application/json")
    if status != 200 or result.get("draft") is not False:
        raise GithubError(f"github=undraft status={status}")
    sys.stdout.write(f"github_release=published tag={tag}\n")


def _create_draft(http: Http, repository: str, tag: str, prerelease: bool) -> dict[str, Any]:
    payload = {
        "tag_name": tag,
        "name": f"dumpagent {tag}",
        "draft": True,
        "prerelease": prerelease,
        "generate_release_notes": True,
    }
    status, release = http(
        "POST",
        f"{API}/repos/{repository}/releases",
        json.dumps(payload).encode("utf-8"),
        "application/json",
    )
    _expect((status, release), 201, "create_draft")
    return release


def _expect(response: tuple[int, Any], status: int, action: str) -> None:
    if response[0] != status:
        raise GithubError(f"github={action} status={response[0]}")


def main(argv: list[str] | None = None) -> int:
    """Raises:
    GithubError: token ausente ou chamada recusada.
    """
    parser = argparse.ArgumentParser(description="GitHub Release do dumpagent")
    parser.add_argument("command", choices=("draft", "undraft"))
    parser.add_argument("--repository", required=True)
    parser.add_argument("--tag", required=True)
    parser.add_argument("--dist")
    arguments = parser.parse_args(argv)
    token = os.environ.get("GITHUB_TOKEN", "")
    if not token:
        raise GithubError("github=token_missing")
    http = urllib_http(token)
    if arguments.command == "draft":
        upload_draft(http, arguments.repository, arguments.tag, Path(arguments.dist))
    else:
        publish(http, arguments.repository, arguments.tag)
    return 0


if __name__ == "__main__":
    sys.exit(main())

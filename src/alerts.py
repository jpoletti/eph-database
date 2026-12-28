"""Stdlib-only GitHub Issue alerting for scheduled workflow failures and recovery.

Uses only the Python standard library so it can run even if ``setup-python``
or ``pip install`` fails, without relying on external Node.js GitHub Actions.
"""

from __future__ import annotations

import argparse
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import re
import sys
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

GITHUB_API_URL = "https://api.github.com"
DEFAULT_LABEL = "pipeline-failure"
DEFAULT_LABEL_COLOR = "d93f0b"
DEFAULT_LABEL_DESCRIPTION = (
    "Automated alerts for scheduled EPH data update failures"
)
DEFAULT_ISSUE_TITLE = "Scheduled EPH data update failed"

_HISTORY_MARKER_START = "<!-- eph-failure-history-start -->"
_HISTORY_MARKER_END = "<!-- eph-failure-history-end -->"
_COUNT_MARKER_RE = re.compile(r"<!--\s*eph-failure-count:(\d+)\s*-->")
_MAX_HISTORY_ENTRIES = 10
_MAX_LOG_LINES = 35
_MAX_LOG_CHARS = 3500


class GitHubApiError(RuntimeError):
    """Raised when a GitHub Issues API request fails."""

    def __init__(self, status: int, message: str) -> None:
        super().__init__(f"GitHub API HTTP {status}: {message}")
        self.status = status
        self.message = message


def _api_request(
    method: str,
    url: str,
    *,
    token: str,
    payload: dict[str, Any] | None = None,
    timeout: int = 30,
) -> tuple[int, Any]:
    headers = {
        "Authorization": f"Bearer {token}",
        "Accept": "application/vnd.github+json",
        "X-GitHub-Api-Version": "2022-11-28",
        "User-Agent": "eph-database-alerts",
    }
    data: bytes | None = None
    if payload is not None:
        data = json.dumps(payload).encode("utf-8")
        headers["Content-Type"] = "application/json"

    req = Request(url, data=data, headers=headers, method=method)
    try:
        with urlopen(req, timeout=timeout) as resp:
            raw = resp.read().decode("utf-8")
            body = json.loads(raw) if raw.strip() else None
            return resp.status, body
    except HTTPError as exc:
        err_body = exc.read().decode("utf-8", errors="replace")
        raise GitHubApiError(exc.code, err_body) from exc
    except URLError as exc:
        raise RuntimeError(f"GitHub API request failed: {exc}") from exc


def ensure_label(
    repo: str,
    *,
    token: str,
    label: str = DEFAULT_LABEL,
    request_fn=_api_request,
) -> None:
    """Create ``label`` on ``repo`` if it does not already exist."""
    url = f"{GITHUB_API_URL}/repos/{repo}/labels"
    try:
        request_fn(
            "POST",
            url,
            token=token,
            payload={
                "name": label,
                "color": DEFAULT_LABEL_COLOR,
                "description": DEFAULT_LABEL_DESCRIPTION,
            },
        )
    except GitHubApiError as exc:
        # 422 means the label already exists; ignore non-fatal permission errors
        if exc.status not in (422, 403):
            raise


def list_open_alert_issues(
    repo: str,
    *,
    token: str,
    label: str = DEFAULT_LABEL,
    request_fn=_api_request,
) -> list[dict[str, Any]]:
    """Return open non-PR issues carrying ``label`` ordered oldest-first."""
    query = urlencode(
        {
            "state": "open",
            "labels": label,
            "sort": "created",
            "direction": "asc",
            "per_page": 20,
        }
    )
    url = f"{GITHUB_API_URL}/repos/{repo}/issues?{query}"
    _, items = request_fn("GET", url, token=token)
    if not isinstance(items, list):
        return []
    return [item for item in items if "pull_request" not in item]


def read_log_tail(
    log_path: str | Path | None,
    *,
    max_lines: int = _MAX_LOG_LINES,
    max_chars: int = _MAX_LOG_CHARS,
) -> str:
    """Read the last ``max_lines`` of ``log_path``, bounded to ``max_chars``."""
    if not log_path:
        return ""
    path = Path(log_path)
    if not path.is_file():
        return ""
    text = path.read_text(encoding="utf-8", errors="replace")
    lines = text.splitlines()
    tail = "\n".join(lines[-max_lines:]).strip()
    if len(tail) > max_chars:
        tail = "... (truncated)\n" + tail[-max_chars:]
    return tail


def _extract_existing_failure_state(body: str) -> tuple[int, list[str]]:
    """Parse failure count and recent history bullet lines from an existing issue body."""
    match = _COUNT_MARKER_RE.search(body)
    count = int(match.group(1)) if match else 1

    history: list[str] = []
    start_idx = body.find(_HISTORY_MARKER_START)
    end_idx = body.find(_HISTORY_MARKER_END)
    if start_idx != -1 and end_idx != -1 and end_idx > start_idx:
        block = body[start_idx + len(_HISTORY_MARKER_START) : end_idx]
        history = [
            line.strip()
            for line in block.splitlines()
            if line.strip().startswith("- ")
        ]
    return count, history


def build_failure_issue_body(
    *,
    run_url: str,
    timestamp_utc: str,
    failure_count: int = 1,
    history_lines: list[str] | None = None,
    log_tail: str = "",
) -> str:
    """Render the Markdown body for a deduped scheduled-failure issue."""
    new_entry = f"- `{timestamp_utc}` — {run_url}"
    entries = list(history_lines or [])
    if not entries or entries[0] != new_entry:
        entries.insert(0, new_entry)
    entries = entries[:_MAX_HISTORY_ENTRIES]

    lines = [
        f"<!-- eph-failure-count:{failure_count} -->",
        "The scheduled **Update Data** workflow failed.",
        "",
        f"- **Consecutive failures**: {failure_count}",
        f"- **Latest failed run**: {run_url}",
        f"- **Timestamp (UTC)**: `{timestamp_utc}`",
        "",
        "This issue is updated in place on subsequent scheduled failures and "
        "will be **closed automatically** once a scheduled run succeeds.",
    ]

    if log_tail:
        safe_tail = log_tail.replace("```", "'''")
        lines.extend(
            [
                "",
                "<details>",
                "<summary>Latest error output (tail)</summary>",
                "",
                "```text",
                safe_tail,
                "```",
                "</details>",
            ]
        )

    lines.extend(
        [
            "",
            "<details>",
            f"<summary>Recent failed runs (showing {len(entries)})</summary>",
            "",
            _HISTORY_MARKER_START,
            *entries,
            _HISTORY_MARKER_END,
            "</details>",
        ]
    )
    return "\n".join(lines) + "\n"


def report_scheduled_failure(
    *,
    repo: str,
    run_url: str,
    token: str,
    label: str = DEFAULT_LABEL,
    title: str = DEFAULT_ISSUE_TITLE,
    log_path: str | Path | None = None,
    now: datetime | None = None,
    request_fn=_api_request,
) -> dict[str, Any]:
    """Open a new failure issue or update the existing open one in place."""
    timestamp = (now or datetime.now(timezone.utc)).astimezone(timezone.utc)
    timestamp_utc = timestamp.strftime("%Y-%m-%d %H:%M:%S UTC")
    log_tail = read_log_tail(log_path)

    ensure_label(repo, token=token, label=label, request_fn=request_fn)
    open_issues = list_open_alert_issues(
        repo, token=token, label=label, request_fn=request_fn
    )

    if not open_issues:
        body = build_failure_issue_body(
            run_url=run_url,
            timestamp_utc=timestamp_utc,
            failure_count=1,
            log_tail=log_tail,
        )
        _, created = request_fn(
            "POST",
            f"{GITHUB_API_URL}/repos/{repo}/issues",
            token=token,
            payload={"title": title, "body": body, "labels": [label]},
        )
        return {
            "action": "created",
            "number": created.get("number") if isinstance(created, dict) else None,
            "html_url": created.get("html_url") if isinstance(created, dict) else None,
            "failure_count": 1,
        }

    existing = open_issues[0]
    issue_number = existing["number"]
    prev_count, prev_history = _extract_existing_failure_state(
        existing.get("body") or ""
    )
    new_count = prev_count + 1
    body = build_failure_issue_body(
        run_url=run_url,
        timestamp_utc=timestamp_utc,
        failure_count=new_count,
        history_lines=prev_history,
        log_tail=log_tail,
    )
    _, updated = request_fn(
        "PATCH",
        f"{GITHUB_API_URL}/repos/{repo}/issues/{issue_number}",
        token=token,
        payload={"body": body},
    )
    return {
        "action": "updated",
        "number": issue_number,
        "html_url": (
            updated.get("html_url")
            if isinstance(updated, dict)
            else existing.get("html_url")
        ),
        "failure_count": new_count,
    }


def close_failure_issues_on_recovery(
    *,
    repo: str,
    run_url: str,
    token: str,
    label: str = DEFAULT_LABEL,
    now: datetime | None = None,
    request_fn=_api_request,
) -> list[int]:
    """Comment on and close any open failure alert issues after a successful run."""
    open_issues = list_open_alert_issues(
        repo, token=token, label=label, request_fn=request_fn
    )
    if not open_issues:
        return []

    timestamp = (now or datetime.now(timezone.utc)).astimezone(timezone.utc)
    timestamp_utc = timestamp.strftime("%Y-%m-%d %H:%M:%S UTC")
    closed_numbers: list[int] = []

    for issue in open_issues:
        number = issue["number"]
        comment_body = (
            f"Resolved: scheduled **Update Data** run succeeded at "
            f"`{timestamp_utc}` ({run_url}). Auto-closing this issue."
        )
        request_fn(
            "POST",
            f"{GITHUB_API_URL}/repos/{repo}/issues/{number}/comments",
            token=token,
            payload={"body": comment_body},
        )
        request_fn(
            "PATCH",
            f"{GITHUB_API_URL}/repos/{repo}/issues/{number}",
            token=token,
            payload={"state": "closed", "state_reason": "completed"},
        )
        closed_numbers.append(number)

    return closed_numbers


def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Manage deduped GitHub failure alert issues for scheduled runs."
    )
    subparsers = parser.add_subparsers(dest="command", required=True)

    for cmd in ("failure", "recover"):
        sub = subparsers.add_parser(cmd)
        sub.add_argument(
            "--repo",
            default=os.environ.get("GITHUB_REPOSITORY", ""),
            help="Target repository in 'owner/repo' format.",
        )
        sub.add_argument(
            "--run-url",
            required=True,
            help="URL of the GitHub Actions workflow run.",
        )
        sub.add_argument(
            "--label",
            default=DEFAULT_LABEL,
            help=f"Issue label used for deduplication (default: {DEFAULT_LABEL}).",
        )
        if cmd == "failure":
            sub.add_argument(
                "--log-file",
                default=None,
                help="Optional path to captured pipeline log for tail excerpt.",
            )

    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> None:
    args = _parse_args(argv)
    token = os.environ.get("GITHUB_TOKEN") or os.environ.get("GH_TOKEN")
    if not token:
        print(
            "GITHUB_TOKEN (or GH_TOKEN) is required for alert management.",
            file=sys.stderr,
        )
        sys.exit(1)
    if not args.repo:
        print("--repo (or GITHUB_REPOSITORY) is required.", file=sys.stderr)
        sys.exit(1)

    if args.command == "failure":
        result = report_scheduled_failure(
            repo=args.repo,
            run_url=args.run_url,
            token=token,
            label=args.label,
            log_path=args.log_file,
        )
        print(
            f"Failure alert {result['action']}: issue #{result['number']} "
            f"(consecutive failures: {result['failure_count']})"
        )
    else:
        closed = close_failure_issues_on_recovery(
            repo=args.repo,
            run_url=args.run_url,
            token=token,
            label=args.label,
        )
        if closed:
            print(f"Auto-closed recovered failure issue(s): {closed}")
        else:
            print("No open failure alert issues to close.")


if __name__ == "__main__":
    main()

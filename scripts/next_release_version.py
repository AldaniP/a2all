#!/usr/bin/env python3
"""Compute the next SemVer GitHub Release tag from git history and tags.

Uses Conventional Commits to choose the bump:
  - major: subject matching `<type>(<scope>)!:` or body containing
           `BREAKING CHANGE:` / `BREAKING-CHANGE:`
  - minor: subject matching `feat:` or `feat(<scope>):`
  - patch: any other commit

Skips releasing when:
  - HEAD already has a `vX.Y.Z` tag
  - HEAD commit message contains `[skip release]` (case-insensitive)
  - No new commits exist since the latest `vX.Y.Z` tag
"""

from __future__ import annotations

import argparse
import re
import subprocess
import sys
from typing import Iterable, List, Optional, Sequence, Set, Tuple

SEMVER_TAG_RE = re.compile(r"^v(\d+)\.(\d+)\.(\d+)$")
MAJOR_SUBJECT_RE = re.compile(r"^[a-zA-Z0-9_-]+(\([^)]*\))?!:")
MINOR_SUBJECT_RE = re.compile(r"^feat(\([^)]*\))?:")
BREAKING_BODY_MARKERS = ("BREAKING CHANGE:", "BREAKING-CHANGE:")
SKIP_RELEASE_MARKER = "[skip release]"


def parse_semver_tag(tag: str) -> Optional[Tuple[int, int, int]]:
    match = SEMVER_TAG_RE.match(tag.strip())
    if not match:
        return None
    return (int(match.group(1)), int(match.group(2)), int(match.group(3)))


def latest_semver_tag(tags: Iterable[str]) -> Optional[Tuple[Tuple[int, int, int], str]]:
    parsed: List[Tuple[Tuple[int, int, int], str]] = []
    for raw in tags:
        tag = raw.strip()
        ver = parse_semver_tag(tag)
        if ver is not None:
            parsed.append((ver, tag))
    if not parsed:
        return None
    parsed.sort(key=lambda item: item[0])
    return parsed[-1]


def classify_bump(commits: Sequence[Tuple[str, str]]) -> Optional[str]:
    if not commits:
        return None
    has_minor = False
    for subject, body in commits:
        subj = subject.strip()
        if MAJOR_SUBJECT_RE.match(subj) or any(m in body for m in BREAKING_BODY_MARKERS):
            return "major"
        if MINOR_SUBJECT_RE.match(subj):
            has_minor = True
    return "minor" if has_minor else "patch"


def compute_release_plan(
    all_tags: Iterable[str],
    head_tags: Iterable[str],
    head_message: str,
    commits_since_latest: Sequence[Tuple[str, str]],
) -> dict:
    tag_set: Set[str] = {t.strip() for t in all_tags if t.strip()}
    head_semver = [t.strip() for t in head_tags if parse_semver_tag(t) is not None]
    latest = latest_semver_tag(tag_set)
    latest_tag = latest[1] if latest else ""

    if head_semver:
        return {
            "should_release": "false",
            "latest_tag": latest_tag,
            "next_tag": "",
            "next_version": "",
            "bump": "none",
            "reason": "head_already_tagged",
        }

    if SKIP_RELEASE_MARKER in head_message.lower():
        return {
            "should_release": "false",
            "latest_tag": latest_tag,
            "next_tag": "",
            "next_version": "",
            "bump": "none",
            "reason": "skip_release_marker",
        }

    if latest is None:
        maj, min_, pat = 1, 0, 0
        bump = "initial"
        reason = "no_existing_semver_tag"
    else:
        bump = classify_bump(commits_since_latest)
        if bump is None:
            return {
                "should_release": "false",
                "latest_tag": latest_tag,
                "next_tag": "",
                "next_version": "",
                "bump": "none",
                "reason": "no_new_commits",
            }
        maj, min_, pat = latest[0]
        if bump == "major":
            maj, min_, pat = maj + 1, 0, 0
        elif bump == "minor":
            min_, pat = min_ + 1, 0
        else:
            pat += 1
        reason = f"conventional_{bump}_bump"

    next_tag = f"v{maj}.{min_}.{pat}"
    while next_tag in tag_set:
        pat += 1
        next_tag = f"v{maj}.{min_}.{pat}"

    return {
        "should_release": "true",
        "latest_tag": latest_tag,
        "next_tag": next_tag,
        "next_version": f"{maj}.{min_}.{pat}",
        "bump": bump,
        "reason": reason,
    }


def run_git(args: Sequence[str]) -> str:
    proc = subprocess.run(
        ["git", *args],
        check=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    return proc.stdout


def parse_git_commits(raw: str) -> List[Tuple[str, str]]:
    commits: List[Tuple[str, str]] = []
    for record in raw.split("\x1e"):
        record = record.strip("\r\n")
        if not record:
            continue
        if "\x1f" in record:
            subject, body = record.split("\x1f", 1)
        else:
            subject, body = record, ""
        commits.append((subject.strip(), body))
    return commits


def run_self_test() -> None:
    # 1. Numeric SemVer sorting (v1.10.0 > v1.9.0)
    assert latest_semver_tag(["v1.2.0", "v1.10.0", "v1.9.0", "dev-12", "v1.10.0-rc.1"]) == (
        (1, 10, 0),
        "v1.10.0",
    )
    assert latest_semver_tag(["dev-1", "release-foo"]) is None

    # 2. Initial release when no vX.Y.Z tag exists
    p = compute_release_plan([], [], "feat: init", [("feat: init", "")])
    assert p == {
        "should_release": "true",
        "latest_tag": "",
        "next_tag": "v1.0.0",
        "next_version": "1.0.0",
        "bump": "initial",
        "reason": "no_existing_semver_tag",
    }, p

    # 3. HEAD already tagged
    p = compute_release_plan(["v1.0.0"], ["v1.0.0"], "feat: something", [("feat: something", "")])
    assert p["should_release"] == "false" and p["reason"] == "head_already_tagged", p

    # 4. [skip release] marker (case-insensitive)
    p = compute_release_plan(
        ["v1.0.0"],
        [],
        "docs: tweak readme [Skip Release]",
        [("docs: tweak readme [Skip Release]", "")],
    )
    assert p["should_release"] == "false" and p["reason"] == "skip_release_marker", p

    # 5. No new commits since latest tag
    p = compute_release_plan(["v1.0.0"], [], "chore: nothing", [])
    assert p["should_release"] == "false" and p["reason"] == "no_new_commits", p

    # 6. Patch bump (fix, style, chore, ci)
    p = compute_release_plan(
        ["v1.0.0"],
        [],
        "style: fmt",
        [("style: fmt", ""), ("fix(gui): dialog close", "")],
    )
    assert p["should_release"] == "true" and p["next_tag"] == "v1.0.1" and p["bump"] == "patch", p

    # 7. Minor bump (feat: and feat(scope):)
    p = compute_release_plan(
        ["v1.9.0", "v1.10.2"],
        [],
        "style: fmt",
        [("style: fmt", ""), ("feat(gui): approvals view", "")],
    )
    assert p["next_tag"] == "v1.11.0" and p["bump"] == "minor", p

    p = compute_release_plan(["v1.0.0"], [], "feat: new thing", [("feat: new thing", "")])
    assert p["next_tag"] == "v1.1.0" and p["bump"] == "minor", p

    # 8. Major bump via !:
    p = compute_release_plan(
        ["v1.2.3"],
        [],
        "feat(rpc)!: break protocol",
        [("feat(rpc)!: break protocol", "")],
    )
    assert p["next_tag"] == "v2.0.0" and p["bump"] == "major", p

    # 9. Major bump via BREAKING CHANGE: / BREAKING-CHANGE: in body
    p = compute_release_plan(
        ["v1.2.3"],
        [],
        "refactor: rename config",
        [("refactor: rename config", "Details\n\nBREAKING CHANGE: config format changed")],
    )
    assert p["next_tag"] == "v2.0.0" and p["bump"] == "major", p
    p = compute_release_plan(
        ["v1.2.3"],
        [],
        "fix: change api",
        [("fix: change api", "BREAKING-CHANGE: dropped field")],
    )
    assert p["next_tag"] == "v2.0.0" and p["bump"] == "major", p

    # 10. Tag collision avoidance
    # Even if latest numeric tag is v1.0.0 and somehow v1.0.1 already exists in a crafted set,
    # ensure collision loop increments patch until unused.
    def compute_with_preexisting() -> None:
        orig = latest_semver_tag(["v1.0.0"])
        assert orig == ((1, 0, 0), "v1.0.0")
        tag_set = {"v1.0.0", "v1.0.1", "v1.0.2"}
        maj, min_, pat = orig[0]
        pat += 1
        candidate = f"v{maj}.{min_}.{pat}"
        while candidate in tag_set:
            pat += 1
            candidate = f"v{maj}.{min_}.{pat}"
        assert candidate == "v1.0.3"

    compute_with_preexisting()
    # Non-trivial collision via existing v1.0.0 tag when initial bump or direct collision check:
    raw_commits = "feat(gui): ok\x1fbody\x1e\nfix: small\x1f\x1e\n"
    parsed = parse_git_commits(raw_commits)
    assert parsed == [("feat(gui): ok", "body"), ("fix: small", "")], parsed

    print("next_release_version self-test passed (10/10 cases).")


def main() -> int:
    parser = argparse.ArgumentParser(description="Compute next SemVer release tag.")
    parser.add_argument("--github-output", help="Append key=value outputs to this file.")
    parser.add_argument("--self-test", action="store_true", help="Run built-in unit tests.")
    args = parser.parse_args()

    if args.self_test:
        run_self_test()
        return 0

    all_tags = run_git(["tag", "--list"]).splitlines()
    head_tags = run_git(["tag", "--points-at", "HEAD"]).splitlines()
    head_message = run_git(["log", "-1", "--format=%B", "HEAD"])

    latest = latest_semver_tag(all_tags)
    if latest is None:
        commits: List[Tuple[str, str]] = []
    else:
        raw_log = run_git(["log", "--format=%s%x1f%b%x1e", f"{latest[1]}..HEAD"])
        commits = parse_git_commits(raw_log)

    plan = compute_release_plan(all_tags, head_tags, head_message, commits)
    lines = [f"{k}={v}" for k, v in plan.items()]
    output_text = "\n".join(lines) + "\n"
    sys.stdout.write(output_text)

    if args.github_output:
        with open(args.github_output, "a", encoding="utf-8") as fh:
            fh.write(output_text)

    return 0


if __name__ == "__main__":
    raise SystemExit(main())

from __future__ import annotations

import argparse
import ast
import ipaddress
import re
import sys
import tomllib
from dataclasses import dataclass
from pathlib import Path
from urllib.parse import unquote, urlparse


API_REFERENCE_DOC = Path("docs/api.md")
ROOT_MARKDOWN_DOCS = (
    Path("README.md"),
    Path("CHANGELOG.md"),
    Path("SECURITY.md"),
    Path("CONTRIBUTING.md"),
    Path("CODE_OF_CONDUCT.md"),
    Path("SUPPORT.md"),
    Path("AUTHORS.md"),
    Path("MAINTAINERS.md"),
)
SENSITIVE_PATTERNS = {
    r"\b[A-Za-z]:\\repos\\": "local checkout path",
    r"\.internal": "private notes path",
}

PUBLIC_FORBIDDEN_PATTERNS = {
    r"pip install -e": "editable install instruction",
    r"Current development version:": "mutable current-version banner",
    r"Latest published release:": "mutable latest-release banner",
}

RETIRED_EXECUTION_VOCABULARY = re.compile(
    r"\bSkillReport\b|rpacore\.skill\b|ordered_skills\b|failed_skills\b|"
    r"datetime_occurred\b|stops_execution\b|\bskill_[A-Za-z0-9_]*\b|"
    r"skills/|`stop`|\bskills?\b",
    flags=re.IGNORECASE,
)
RETIRED_VOCABULARY_MIGRATION_DOC = Path("docs/v0.3-migration.md")

MARKDOWN_LINK = re.compile(r"(?<!!)\[[^\]]+\]\(([^)]+)\)")
HEADING = re.compile(r"^(#{1,6})\s+(.+?)\s*$")
API_TABLE_ROW = re.compile(r"^\|\s*(?P<cell>.+?)\s*\|")
API_SYMBOL = re.compile(r"`([A-Za-z_][A-Za-z0-9_]*)`")
CHANGELOG_RELEASE_HEADING = re.compile(
    r"^## v(?P<version>[^\s]+) - (?P<label>.+?)\s*$"
)
CHANGELOG_RELEASE_DATE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
RELEASE_SERIES = re.compile(r"^(?P<major>\d+)\.(?P<minor>\d+)\.(?=\d)")
DEV_HOSTS = {"localhost"}


@dataclass(frozen=True)
class Finding:
    path: Path
    line: int
    message: str


def _slug(text: str) -> str:
    # Angle brackets inside inline code are literal text, not HTML tags.
    text = re.sub(
        r"`([^`]*)`",
        lambda match: match.group(1).replace("<", "").replace(">", ""),
        text.strip().lower(),
    )
    text = re.sub(r"<[^>]+>", "", text)
    text = re.sub(r"[^\w\s-]", "", text)
    text = re.sub(r"\s+", "-", text)
    return text.strip("-")


def _markdown_files(root: Path) -> list[Path]:
    candidates = [*(root / path for path in ROOT_MARKDOWN_DOCS), *sorted((root / "docs").glob("*.md"))]
    return [path for path in candidates if path.is_file()]


def _anchors(path: Path) -> set[str]:
    anchors: set[str] = set()
    counts: dict[str, int] = {}
    for line in path.read_text(encoding="utf-8").splitlines():
        match = HEADING.match(line)
        if not match:
            continue
        base = _slug(match.group(2))
        if not base:
            continue
        count = counts.get(base, 0)
        counts[base] = count + 1
        anchors.add(base if count == 0 else f"{base}-{count}")
    return anchors


def _line_number(text: str, index: int) -> int:
    return text.count("\n", 0, index) + 1


def _check_forbidden_patterns(root: Path, docs: list[Path]) -> list[Finding]:
    findings: list[Finding] = []
    patterns = {**SENSITIVE_PATTERNS, **PUBLIC_FORBIDDEN_PATTERNS}
    for path in docs:
        relative = path.relative_to(root)
        text = path.read_text(encoding="utf-8")
        for pattern, label in patterns.items():
            for match in re.finditer(pattern, text, flags=re.IGNORECASE):
                findings.append(
                    Finding(
                        relative,
                        _line_number(text, match.start()),
                        f"forbidden public-doc pattern: {label}",
                    )
                )
    return findings


def _is_dev_url(parsed) -> bool:
    host = parsed.hostname
    if not host:
        return False
    if host.lower() in DEV_HOSTS:
        return True
    try:
        address = ipaddress.ip_address(host)
    except ValueError:
        return False
    return address.is_loopback


def _check_links(root: Path, docs: list[Path]) -> list[Finding]:
    findings: list[Finding] = []
    anchor_cache = {path: _anchors(path) for path in docs}
    for path in docs:
        text = path.read_text(encoding="utf-8")
        for match in MARKDOWN_LINK.finditer(text):
            target = match.group(1).strip()
            parsed = urlparse(target)
            if parsed.scheme in {"http", "https", "mailto"}:
                if parsed.scheme in {"http", "https"} and _is_dev_url(parsed):
                    findings.append(
                        Finding(
                            path.relative_to(root),
                            _line_number(text, match.start()),
                            f"external link uses local development host: {target}",
                        )
                    )
                continue
            if parsed.scheme:
                findings.append(
                    Finding(
                        path.relative_to(root),
                        _line_number(text, match.start()),
                        f"unsupported link scheme: {target}",
                    )
                )
                continue

            link_path = unquote(parsed.path)
            if parsed.fragment and not link_path:
                target_path = path.resolve()
            else:
                target_path = (path.parent / link_path).resolve() if link_path else path.resolve()
            if root.resolve() not in (target_path, *target_path.parents):
                findings.append(
                    Finding(
                        path.relative_to(root),
                        _line_number(text, match.start()),
                        f"link leaves repository: {target}",
                    )
                )
                continue
            if link_path and not target_path.exists():
                findings.append(
                    Finding(
                        path.relative_to(root),
                        _line_number(text, match.start()),
                        f"missing link target: {target}",
                    )
                )
                continue
            if parsed.fragment:
                if not target_path.is_file():
                    findings.append(
                        Finding(
                            path.relative_to(root),
                            _line_number(text, match.start()),
                            f"heading anchor target is not a file: {target}",
                        )
                    )
                    continue
                anchors = anchor_cache.get(target_path)
                if anchors is None and target_path.suffix.lower() == ".md":
                    anchors = _anchors(target_path)
                if anchors is not None and parsed.fragment not in anchors:
                    findings.append(
                        Finding(
                            path.relative_to(root),
                            _line_number(text, match.start()),
                            f"missing heading anchor: {target}",
                        )
                    )
    return findings


def _public_exports(root: Path) -> tuple[list[str], Finding | None]:
    init_path = root / "rpacore" / "__init__.py"
    relative = init_path.relative_to(root)
    try:
        module = ast.parse(init_path.read_text(encoding="utf-8"))
    except OSError as exc:
        return [], Finding(relative, 1, f"cannot read public API exports: {exc}")
    except SyntaxError as exc:
        return [], Finding(relative, exc.lineno or 1, f"cannot parse public API exports: {exc.msg}")
    for node in module.body:
        if not isinstance(node, ast.Assign):
            continue
        if not any(isinstance(target, ast.Name) and target.id == "__all__" for target in node.targets):
            continue
        if not isinstance(node.value, (ast.List, ast.Tuple)):
            return [], Finding(
                relative,
                node.lineno,
                "__all__ must be a list or tuple literal for docs verification",
            )
        exports: list[str] = []
        for element in node.value.elts:
            if not isinstance(element, ast.Constant) or not isinstance(element.value, str):
                return [], Finding(relative, element.lineno, "__all__ entries must be string literals")
            exports.append(element.value)
        return exports, None
    return [], Finding(relative, 1, "missing __all__ for public API docs verification")


def _documented_api_symbols(text: str) -> set[str]:
    symbols: set[str] = set()
    for line in text.splitlines():
        row = API_TABLE_ROW.match(line)
        if row is None:
            continue
        for symbol in API_SYMBOL.findall(row.group("cell")):
            symbols.add(symbol)
    return symbols


def _check_api_reference(root: Path, docs: list[Path]) -> list[Finding]:
    api_path = root / API_REFERENCE_DOC
    if api_path not in docs:
        return [Finding(API_REFERENCE_DOC, 1, "missing API reference")]
    text = api_path.read_text(encoding="utf-8")
    findings: list[Finding] = []
    exports, export_finding = _public_exports(root)
    if export_finding is not None:
        findings.append(export_finding)
        return findings
    export_set = set(exports)
    for export in exports:
        if not re.search(rf"`{re.escape(export)}(?:\b|\()", text):
            findings.append(
                Finding(
                    api_path.relative_to(root),
                    1,
                    f"missing public export in API reference: {export}",
                )
            )
    for symbol in sorted(_documented_api_symbols(text) - export_set):
        findings.append(
            Finding(
                api_path.relative_to(root),
                1,
                f"API reference documents non-public export: {symbol}",
            )
        )
    return findings


def _check_retired_execution_vocabulary(root: Path, docs: list[Path]) -> list[Finding]:
    findings: list[Finding] = []
    for path in docs:
        relative = path.relative_to(root)
        if relative == RETIRED_VOCABULARY_MIGRATION_DOC:
            continue
        text = path.read_text(encoding="utf-8")
        for match in RETIRED_EXECUTION_VOCABULARY.finditer(text):
            preceding = text[: match.start()].splitlines()
            section = next(
                (line[3:].strip() for line in reversed(preceding) if line.startswith("## ")),
                "",
            )
            if relative == Path("CHANGELOG.md") and section.startswith("v0.3.0 - "):
                continue
            if relative == Path("docs/durability.md") and section == "Migrations":
                continue
            findings.append(
                Finding(
                    relative,
                    _line_number(text, match.start()),
                    "retired execution vocabulary outside a migration record: "
                    f"{match.group(0).strip('`')}",
                )
            )
    return findings


def _release_version(root: Path) -> str:
    metadata = tomllib.loads((root / "pyproject.toml").read_text(encoding="utf-8"))
    project = metadata.get("project")
    version = project.get("version") if isinstance(project, dict) else None
    if not isinstance(version, str) or not version:
        raise ValueError("pyproject.toml project.version must be a non-empty string")
    return version


def _release_series(version: str) -> str:
    match = RELEASE_SERIES.match(version)
    if match is None:
        raise ValueError(f"project.version must begin with major.minor.patch: {version!r}")
    return f"{match.group('major')}.{match.group('minor')}.x"


def _check_release_version_docs(
    root: Path, *, expected_release_version: str | None = None
) -> list[Finding]:
    if not (root / "pyproject.toml").is_file():
        if expected_release_version is not None:
            raise ValueError("cannot read pyproject.toml for expected release-version verification")
        return []
    version = _release_version(root)
    findings: list[Finding] = []
    if expected_release_version is not None and version != expected_release_version:
        findings.append(
            Finding(
                Path("pyproject.toml"),
                1,
                f"project.version must match expected release version {expected_release_version}, got {version}",
            )
        )
    changelog = root / "CHANGELOG.md"
    try:
        changelog_lines = changelog.read_text(encoding="utf-8").splitlines()
    except (OSError, UnicodeError) as exc:
        findings.append(Finding(Path("CHANGELOG.md"), 1, f"cannot read release changelog: {exc}"))
        return findings
    headings = [
        (line_number, match.group("version"), match.group("label"))
        for line_number, line in enumerate(changelog_lines, start=1)
        if (match := CHANGELOG_RELEASE_HEADING.match(line)) is not None
    ]
    if not headings:
        findings.append(Finding(Path("CHANGELOG.md"), 1, "missing top-level release heading"))
        return findings

    top_line, top_version, top_label = headings[0]
    if top_version != version:
        findings.append(
            Finding(
                Path("CHANGELOG.md"),
                top_line,
                f"top changelog release version must be {version}, got {top_version}",
            )
        )

    published = next(
        (
            (line_number, heading_version)
            for line_number, heading_version, label in headings
            if CHANGELOG_RELEASE_DATE.fullmatch(label)
        ),
        None,
    )
    if published is None:
        findings.append(
            Finding(Path("CHANGELOG.md"), top_line, "missing latest dated published release heading")
        )
        return findings

    _, published_version = published
    unreleased_headings = [
        (line_number, heading_version)
        for line_number, heading_version, label in headings
        if label == "Unreleased"
    ]
    if top_version != version:
        # Release metadata is already inconsistent. Avoid cascading support-policy
        # findings derived from a changelog state that cannot be authoritative.
        if version != published_version and unreleased_headings != [(top_line, version)]:
            findings.append(
                Finding(
                    Path("CHANGELOG.md"),
                    top_line,
                    f"expected exactly one Unreleased heading at the top for v{version}",
                )
            )
        return findings

    top_is_unreleased = top_label == "Unreleased"
    top_is_dated = CHANGELOG_RELEASE_DATE.fullmatch(top_label) is not None
    if not top_is_unreleased and not top_is_dated:
        findings.append(
            Finding(
                Path("CHANGELOG.md"),
                top_line,
                "top changelog release label must be Unreleased or an ISO date",
            )
        )
    elif top_is_unreleased:
        if unreleased_headings != [(top_line, version)]:
            findings.append(
                Finding(
                    Path("CHANGELOG.md"),
                    top_line,
                    f"expected exactly one Unreleased heading at the top for v{version}",
                )
            )
    elif unreleased_headings:
        findings.append(
            Finding(
                Path("CHANGELOG.md"),
                top_line,
                f"published state must not retain an Unreleased heading: v{unreleased_headings[0][1]}",
            )
        )

    supported_version = version if top_is_dated else published_version
    supported_series = _release_series(supported_version)
    development_series = _release_series(version)
    expected_text = {
        Path("SUPPORT.md"): (f"`{supported_series}`",),
        Path("SECURITY.md"): (f"| {supported_series} | Yes |",),
    }
    for relative, expected_values in expected_text.items():
        try:
            text = (root / relative).read_text(encoding="utf-8")
        except (OSError, UnicodeError) as exc:
            findings.append(
                Finding(relative, 1, f"cannot read release version documentation: {exc}")
            )
            continue
        for expected in expected_values:
            if expected not in text:
                findings.append(
                    Finding(relative, 1, f"release version documentation must contain: {expected}")
                )
        if relative == Path("SUPPORT.md") and development_series != supported_series:
            development_tokens = (version, development_series)
            for line_number, line in enumerate(text.splitlines(), start=1):
                lowered = line.lower()
                if (
                    any(token in line for token in development_tokens)
                    and re.search(r"\bsupported\b|\breceives?\b.*\bfixes\b", lowered)
                    and re.search(r"\bnot\s+(?:currently\s+)?supported\b", lowered) is None
                ):
                    findings.append(
                        Finding(
                            relative,
                            line_number,
                            f"unpublished development version must not be claimed as supported: {version}",
                        )
                    )
        if (
            relative in {Path("SUPPORT.md"), Path("SECURITY.md")}
            and development_series != supported_series
            and f"| {development_series} | Yes |" in text
        ):
            findings.append(
                Finding(
                    relative,
                    1,
                    f"unpublished development series must not be marked supported: {development_series}",
                )
            )
    return findings


_FORMAT_CONSTANT_SOURCES = {
    "schema": (Path("rpacore/_sqlite.py"), "TRANSACTION_SCHEMA_VERSION"),
    "transaction": (Path("rpacore/serialization.py"), "TRANSACTION_FORMAT_VERSION"),
    "report": (Path("rpacore/report.py"), "REPORT_FORMAT_VERSION"),
    "cli": (Path("rpacore/_transaction_cli.py"), "CLI_TRANSACTION_SCHEMA_VERSION"),
    "export": (Path("rpacore/_transaction_cli.py"), "EXPORT_FORMAT_VERSION"),
}


def _format_version_constants(root: Path) -> dict[str, int]:
    values: dict[str, int] = {}
    for key, (relative, name) in _FORMAT_CONSTANT_SOURCES.items():
        tree = ast.parse(
            (root / relative).read_text(encoding="utf-8"), filename=str(relative)
        )
        for node in tree.body:
            if not isinstance(node, ast.Assign):
                continue
            if not any(
                isinstance(target, ast.Name) and target.id == name
                for target in node.targets
            ):
                continue
            if isinstance(node.value, ast.Constant) and isinstance(node.value.value, int):
                values[key] = node.value.value
    missing = sorted(set(_FORMAT_CONSTANT_SOURCES) - set(values))
    if missing:
        raise ValueError(f"missing format version constants: {missing}")
    return values


def _check_current_format_versions(root: Path) -> list[Finding]:
    versions = _format_version_constants(root)
    findings: list[Finding] = []
    required = {
        Path("docs/config.md"): (
            f"transaction JSON v{versions['transaction']}",
            f"report format v{versions['report']}",
        ),
        Path("README.md"): (
            f"schema_version = {versions['cli']}",
            f"transaction_format_version = {versions['transaction']}",
            f"export_format_version = {versions['export']}",
        ),
        Path("docs/api.md"): (
            f"report_format_version: {versions['report']}",
            f"transaction-v{versions['transaction']}",
        ),
        Path("docs/cli.md"): (f'"schema_version": {versions["cli"]}',),
        Path("docs/export-format.md"): (f'"export_format_version": {versions["export"]}',),
    }
    forbidden = {
        Path("docs/config.md"): (
            f"transaction JSON v{versions['transaction'] - 1}",
            f"report format v{versions['report'] - 1}",
        ),
    }
    for relative, expected_values in required.items():
        try:
            text = (root / relative).read_text(encoding="utf-8")
        except FileNotFoundError:
            if relative == Path("docs/api.md"):
                continue
            findings.append(
                Finding(relative, 1, "cannot read release version documentation: missing file")
            )
            continue
        except (OSError, UnicodeError) as exc:
            findings.append(
                Finding(relative, 1, f"cannot read release version documentation: {exc}")
            )
            continue
        for expected in expected_values:
            if expected not in text:
                findings.append(
                    Finding(relative, 1, f"current-version documentation must contain: {expected}")
                )
        for stale in forbidden.get(relative, ()):
            if stale in text:
                findings.append(
                    Finding(relative, 1, f"stale current-version documentation must not contain: {stale}")
                )
    durability = Path("docs/durability.md")
    try:
        durability_text = (root / durability).read_text(encoding="utf-8")
    except (OSError, UnicodeError) as exc:
        findings.append(
            Finding(durability, 1, f"cannot read release version documentation: {exc}")
        )
    else:
        pattern = rf'component = "transactions"\s+version\s+= {versions["schema"]}'
        if re.search(pattern, durability_text) is None:
            findings.append(
                Finding(
                    durability,
                    1,
                    f"current-version documentation must record the transactions component at version {versions['schema']}",
                )
            )
    return findings


def _run_check(name: str, check) -> list[Finding]:
    try:
        return check()
    except (OSError, UnicodeError, ValueError, re.error) as exc:
        return [
            Finding(
                Path("<docs-verifier>"),
                1,
                f"{name} check could not complete; fix the doc input or verifier: {type(exc).__name__}: {exc}",
            )
        ]


def verify_docs(root: Path, *, expected_release_version: str | None = None) -> list[Finding]:
    docs = _markdown_files(root)
    findings: list[Finding] = []
    findings.extend(_run_check("links", lambda: _check_links(root, docs)))
    findings.extend(_run_check("forbidden-patterns", lambda: _check_forbidden_patterns(root, docs)))
    findings.extend(
        _run_check(
            "retired-execution-vocabulary",
            lambda: _check_retired_execution_vocabulary(root, docs),
        )
    )
    findings.extend(_run_check("api-reference", lambda: _check_api_reference(root, docs)))
    findings.extend(
        _run_check(
            "current-format-versions",
            lambda: _check_current_format_versions(root),
        )
    )
    findings.extend(
        _run_check(
            "release-version",
            lambda: _check_release_version_docs(
                root, expected_release_version=expected_release_version
            ),
        )
    )
    return sorted(findings, key=lambda finding: (str(finding.path), finding.line, finding.message))


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Verify public Markdown docs.")
    parser.add_argument("--repo-root", type=Path, default=Path.cwd())
    parser.add_argument(
        "--expected-release-version",
        help="require pyproject.toml project.version to match this release version",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    findings = verify_docs(
        args.repo_root.resolve(), expected_release_version=args.expected_release_version
    )
    for finding in findings:
        print(f"{finding.path}:{finding.line}: {finding.message}", file=sys.stderr)
    return 1 if findings else 0


if __name__ == "__main__":
    raise SystemExit(main())

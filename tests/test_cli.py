"""Tests for the bharat-courts CLI.

All tests are offline. Network-touching subcommands are exercised by
patching the underlying SDK client method to return canned data.
"""

from __future__ import annotations

import json
from datetime import date
from pathlib import Path

import pytest
from click.core import Group
from click.testing import CliRunner

from bharat_courts import cli as cli_module
from bharat_courts._version import __version__
from bharat_courts.cli import main
from bharat_courts.courts import get_court
from bharat_courts.models import (
    CaseInfo,
    CaseOrder,
    Judgment,
    JudgmentResult,
    SearchResult,
)

# ---------------------------------------------------------------------------
# Top-level commands
# ---------------------------------------------------------------------------


def test_version_subcommand():
    runner = CliRunner()
    result = runner.invoke(main, ["version"])
    assert result.exit_code == 0
    assert __version__ in result.output


def test_version_flag():
    runner = CliRunner()
    result = runner.invoke(main, ["--version"])
    assert result.exit_code == 0
    assert __version__ in result.output


def test_courts_command():
    runner = CliRunner()
    result = runner.invoke(main, ["courts"])
    assert result.exit_code == 0
    assert "Delhi" in result.output
    assert "Supreme Court" in result.output


def test_courts_hc_filter():
    runner = CliRunner()
    result = runner.invoke(main, ["courts", "--type", "hc"])
    assert result.exit_code == 0
    assert "Delhi" in result.output
    assert "Supreme Court of India" not in result.output


def test_courts_sc_filter():
    runner = CliRunner()
    result = runner.invoke(main, ["courts", "--type", "sc"])
    assert result.exit_code == 0
    assert "Supreme Court" in result.output


def test_courts_json_is_valid_json():
    runner = CliRunner()
    result = runner.invoke(main, ["--json", "courts", "--type", "sc"])
    assert result.exit_code == 0
    payload = json.loads(result.output)
    assert isinstance(payload, list)
    assert len(payload) == 1
    assert payload[0]["code"] == "sci"
    assert payload[0]["court_type"] == "supreme_court"


def test_top_level_help_lists_groups():
    runner = CliRunner()
    result = runner.invoke(main, ["--help"])
    assert result.exit_code == 0
    for group in (
        "hcservices",
        "districtcourts",
        "calcuttahc",
        "judgments",
        "sci",
        "courts",
        "version",
    ):
        assert group in result.output


# ---------------------------------------------------------------------------
# hcservices group
# ---------------------------------------------------------------------------


def test_hcservices_search_unknown_court():
    runner = CliRunner()
    result = runner.invoke(
        main,
        [
            "hcservices",
            "search",
            "nonexistent-court",
            "--case-type",
            "WP",
            "--case-number",
            "1",
            "--year",
            "2024",
        ],
    )
    assert result.exit_code == 1
    assert "Unknown court" in result.output


def test_hcservices_orders_unknown_court():
    runner = CliRunner()
    result = runner.invoke(
        main,
        [
            "hcservices",
            "orders",
            "no-such-court",
            "--case-type",
            "1",
            "--case-number",
            "1",
            "--year",
            "2024",
        ],
    )
    assert result.exit_code == 1
    assert "Unknown court" in result.output


def _patch_async_method(monkeypatch, client_path: str, method: str, fake):
    """Replace an async method on a client class with an async lambda
    that returns ``fake``."""
    mod_name, _, cls_name = client_path.rpartition(".")
    mod = __import__(mod_name, fromlist=[cls_name])
    cls = getattr(mod, cls_name)
    calls = []

    async def _impl(self, *args, **kwargs):
        calls.append((args, kwargs))
        return fake

    monkeypatch.setattr(cls, method, _impl, raising=True)
    return calls


_CLI_API_CASES = [
    (
        "find",
        ["find", "--cnr", "DLHC010230802020"],
        "bharat_courts.facade.Judgments",
        "find",
        [],
    ),
    (
        "hcservices benches",
        ["hcservices", "benches", "delhi"],
        "bharat_courts.hcservices.client.HCServicesClient",
        "list_benches",
        {},
    ),
    (
        "hcservices case-types",
        ["hcservices", "case-types", "delhi"],
        "bharat_courts.hcservices.client.HCServicesClient",
        "list_case_types",
        {},
    ),
    (
        "hcservices search",
        [
            "hcservices",
            "search",
            "delhi",
            "--case-type",
            "134",
            "--case-number",
            "3",
            "--year",
            "2024",
        ],
        "bharat_courts.hcservices.client.HCServicesClient",
        "case_status",
        [],
    ),
    (
        "hcservices search-by-party",
        ["hcservices", "search-by-party", "delhi", "--party", "Synthetic Party", "--year", "2024"],
        "bharat_courts.hcservices.client.HCServicesClient",
        "case_status_by_party",
        [],
    ),
    (
        "hcservices orders",
        [
            "hcservices",
            "orders",
            "delhi",
            "--case-type",
            "134",
            "--case-number",
            "3",
            "--year",
            "2024",
        ],
        "bharat_courts.hcservices.client.HCServicesClient",
        "court_orders",
        [],
    ),
    (
        "hcservices cause-list",
        ["hcservices", "cause-list", "delhi"],
        "bharat_courts.hcservices.client.HCServicesClient",
        "cause_list",
        [],
    ),
    (
        "districtcourts states",
        ["districtcourts", "states"],
        "bharat_courts.districtcourts.client.DistrictCourtClient",
        "list_states",
        {},
    ),
    (
        "districtcourts districts",
        ["districtcourts", "districts", "--state", "8"],
        "bharat_courts.districtcourts.client.DistrictCourtClient",
        "list_districts",
        {},
    ),
    (
        "districtcourts complexes",
        ["districtcourts", "complexes", "--state", "8", "--dist", "1"],
        "bharat_courts.districtcourts.client.DistrictCourtClient",
        "list_complexes",
        {},
    ),
    (
        "districtcourts establishments",
        ["districtcourts", "establishments", "--state", "8", "--dist", "1", "--complex", "1080010"],
        "bharat_courts.districtcourts.client.DistrictCourtClient",
        "list_establishments",
        {},
    ),
    (
        "districtcourts case-types",
        ["districtcourts", "case-types", "--state", "8", "--dist", "1", "--complex", "1080010"],
        "bharat_courts.districtcourts.client.DistrictCourtClient",
        "list_case_types",
        {},
    ),
    (
        "districtcourts courts",
        ["districtcourts", "courts", "--state", "8", "--dist", "1", "--complex", "1080010"],
        "bharat_courts.districtcourts.client.DistrictCourtClient",
        "list_cause_list_courts",
        {},
    ),
    (
        "districtcourts search",
        [
            "districtcourts",
            "search",
            "--state",
            "8",
            "--dist",
            "1",
            "--complex",
            "1080010",
            "--case-type",
            "89^2",
            "--case-number",
            "100",
            "--year",
            "2024",
        ],
        "bharat_courts.districtcourts.client.DistrictCourtClient",
        "case_status",
        [],
    ),
    (
        "districtcourts search-by-party",
        [
            "districtcourts",
            "search-by-party",
            "--state",
            "8",
            "--dist",
            "1",
            "--complex",
            "1080010",
            "--party",
            "Synthetic Party",
            "--year",
            "2024",
        ],
        "bharat_courts.districtcourts.client.DistrictCourtClient",
        "case_status_by_party",
        [],
    ),
    (
        "districtcourts orders",
        [
            "districtcourts",
            "orders",
            "--state",
            "8",
            "--dist",
            "1",
            "--complex",
            "1080010",
            "--case-type",
            "89^2",
            "--case-number",
            "100",
            "--year",
            "2024",
        ],
        "bharat_courts.districtcourts.client.DistrictCourtClient",
        "court_orders",
        [],
    ),
    (
        "districtcourts cause-list",
        [
            "districtcourts",
            "cause-list",
            "--state",
            "8",
            "--dist",
            "1",
            "--complex",
            "1080010",
            "--court-no",
            "1@2",
        ],
        "bharat_courts.districtcourts.client.DistrictCourtClient",
        "cause_list",
        [],
    ),
    (
        "calcuttahc search",
        ["calcuttahc", "search", "--case-type", "12", "--case-number", "12886", "--year", "2024"],
        "bharat_courts.calcuttahc.client.CalcuttaHCClient",
        "search_orders",
        (None, []),
    ),
    (
        "judgments search",
        ["judgments", "search", "--text", "synthetic query"],
        "bharat_courts.judgments.client.JudgmentSearchClient",
        "search",
        SearchResult(items=[], total_count=0, page=1, page_size=10, has_next=False),
    ),
    (
        "judgments search-all",
        ["judgments", "search-all", "--text", "synthetic query"],
        "bharat_courts.judgments.client.JudgmentSearchClient",
        "search_all",
        "async-generator",
    ),
    (
        "sci recent",
        ["sci", "recent"],
        "bharat_courts.sci.client.SCIClient",
        "list_recent_judgments",
        [],
    ),
    (
        "archive query",
        ["archive", "query", "--court", "sci", "--year", "2020"],
        "bharat_courts.archive.client.ArchiveClient",
        "search",
        [],
    ),
    (
        "archive get",
        ["archive", "get", "--cnr", "DLHC010230802020"],
        "bharat_courts.archive.client.ArchiveClient",
        "search",
        [
            Judgment(
                cnr="DLHC010230802020",
                title="Synthetic Matter",
                court=get_court("delhi"),
            )
        ],
    ),
    (
        "archive download",
        ["archive", "download", "--court", "sci", "--year", "2020"],
        "bharat_courts.archive.client.ArchiveClient",
        "prefetch_sci_year",
        "/tmp/synthetic-sci-2020.tar",
    ),
    (
        "archive cache",
        ["archive", "cache"],
        "bharat_courts.archive.client.ArchiveClient",
        "cache_info",
        None,
    ),
    (
        "archive count",
        ["archive", "count", "--court", "sci", "--year", "2020"],
        "bharat_courts.archive.client.ArchiveClient",
        "count",
        {"sci": 0},
    ),
]


def _leaf_command_paths(group: Group, prefix: str = "") -> set[str]:
    paths = set()
    for name, command in group.commands.items():
        path = f"{prefix} {name}".strip()
        if isinstance(command, Group):
            paths.update(_leaf_command_paths(command, path))
        else:
            paths.add(path)
    return paths


def test_every_cli_command_has_offline_coverage_case():
    local_commands = {"version", "courts", "install-skills", "grpc serve"}
    api_commands = {case[0] for case in _CLI_API_CASES}
    assert _leaf_command_paths(main) == local_commands | api_commands


def test_grpc_serve_cli_forwards_mtls_files(monkeypatch, tmp_path):
    from bharat_courts.grpc_api import server as grpc_server

    calls = []

    async def fake_serve(host, port, certificate_chain, private_key, client_ca):
        calls.append((host, port, certificate_chain, private_key, client_ca))

    monkeypatch.setattr(grpc_server, "serve", fake_serve)
    paths = [tmp_path / name for name in ("server.pem", "server.key", "client-ca.pem")]
    for path in paths:
        path.write_text("test-only")

    result = CliRunner().invoke(
        main,
        [
            "grpc",
            "serve",
            "--server-cert",
            str(paths[0]),
            "--server-key",
            str(paths[1]),
            "--client-ca",
            str(paths[2]),
        ],
    )

    assert result.exit_code == 0, result.output
    assert calls == [("127.0.0.1", 50051, *paths)]


@pytest.mark.parametrize(
    ("command_name", "args", "client_path", "method", "fake"),
    _CLI_API_CASES,
    ids=[case[0] for case in _CLI_API_CASES],
)
def test_cli_api_commands_call_sdk_and_emit_json(
    monkeypatch, command_name, args, client_path, method, fake
):
    if command_name == "archive cache":
        from bharat_courts.archive.client import ArchiveClient

        calls = []

        def _cache_info(self):
            calls.append(((), {}))
            return {
                "cache_dir": "/tmp/synthetic-cache",
                "files": 0,
                "bytes": 0,
                "max_bytes": 1024,
            }

        monkeypatch.setattr(ArchiveClient, "cache_info", _cache_info, raising=True)
    elif fake == "async-generator":
        mod_name, _, cls_name = client_path.rpartition(".")
        mod = __import__(mod_name, fromlist=[cls_name])
        cls = getattr(mod, cls_name)
        calls = []

        async def _empty_search_all(self, *call_args, **kwargs):
            calls.append((call_args, kwargs))
            if False:
                yield None

        monkeypatch.setattr(cls, method, _empty_search_all, raising=True)
    else:
        calls = _patch_async_method(monkeypatch, client_path, method, fake)

    result = CliRunner().invoke(main, ["--json", *args])

    assert result.exit_code == 0, f"{command_name}: {result.output}"
    json.loads(result.output)
    assert len(calls) == 1, f"{command_name} did not call {method}"


def test_install_skills_writes_into_current_directory(tmp_path, monkeypatch):
    runner = CliRunner()
    monkeypatch.chdir(tmp_path)
    result = runner.invoke(main, ["install-skills"])
    assert result.exit_code == 0, result.output
    assert "Skills installed" in result.output
    assert Path(".claude/skills/bharat-courts/SKILL.md").is_file()


def test_hcservices_benches_human_output(monkeypatch):
    _patch_async_method(
        monkeypatch,
        "bharat_courts.hcservices.client.HCServicesClient",
        "list_benches",
        {"1": "Principal Bench at Delhi", "2": "Some Other Bench"},
    )
    runner = CliRunner()
    result = runner.invoke(main, ["hcservices", "benches", "delhi"])
    assert result.exit_code == 0, result.output
    assert "Principal Bench at Delhi" in result.output
    assert "Some Other Bench" in result.output


def test_hcservices_benches_json(monkeypatch):
    _patch_async_method(
        monkeypatch,
        "bharat_courts.hcservices.client.HCServicesClient",
        "list_benches",
        {"1": "Principal Bench at Delhi"},
    )
    runner = CliRunner()
    result = runner.invoke(main, ["--json", "hcservices", "benches", "delhi"])
    assert result.exit_code == 0, result.output
    data = json.loads(result.output)
    assert data == {"1": "Principal Bench at Delhi"}


def test_hcservices_case_types(monkeypatch):
    _patch_async_method(
        monkeypatch,
        "bharat_courts.hcservices.client.HCServicesClient",
        "list_case_types",
        {"134": "W.P.(C)(CIVIL WRITS)-134"},
    )
    runner = CliRunner()
    result = runner.invoke(main, ["hcservices", "case-types", "delhi"])
    assert result.exit_code == 0, result.output
    assert "W.P.(C)" in result.output
    assert "134" in result.output


def test_hcservices_search_json(monkeypatch):
    fake = [
        CaseInfo(
            case_number="3/2024",
            case_type="W.P.(C)",
            cnr_number="DLHC010582482024",
            petitioner="ALICE",
            respondent="BOB",
            status="Pending",
            registration_date=date(2024, 1, 5),
        )
    ]
    _patch_async_method(
        monkeypatch,
        "bharat_courts.hcservices.client.HCServicesClient",
        "case_status",
        fake,
    )
    runner = CliRunner()
    result = runner.invoke(
        main,
        [
            "--json",
            "hcservices",
            "search",
            "delhi",
            "--case-type",
            "134",
            "--case-number",
            "3",
            "--year",
            "2024",
        ],
    )
    assert result.exit_code == 0, result.output
    data = json.loads(result.output)
    assert isinstance(data, list)
    assert data[0]["cnr_number"] == "DLHC010582482024"
    assert data[0]["registration_date"] == "2024-01-05"


# ---------------------------------------------------------------------------
# districtcourts group
# ---------------------------------------------------------------------------


def test_districtcourts_states_human(monkeypatch):
    _patch_async_method(
        monkeypatch,
        "bharat_courts.districtcourts.client.DistrictCourtClient",
        "list_states",
        {"8": "Bihar", "26": "Delhi"},
    )
    runner = CliRunner()
    result = runner.invoke(main, ["districtcourts", "states"])
    assert result.exit_code == 0, result.output
    assert "Bihar" in result.output
    assert "Delhi" in result.output


def test_districtcourts_states_json(monkeypatch):
    _patch_async_method(
        monkeypatch,
        "bharat_courts.districtcourts.client.DistrictCourtClient",
        "list_states",
        {"8": "Bihar"},
    )
    runner = CliRunner()
    result = runner.invoke(main, ["--json", "districtcourts", "states"])
    assert result.exit_code == 0, result.output
    data = json.loads(result.output)
    assert data == {"8": "Bihar"}


def test_districtcourts_districts(monkeypatch):
    _patch_async_method(
        monkeypatch,
        "bharat_courts.districtcourts.client.DistrictCourtClient",
        "list_districts",
        {"1": "Patna", "2": "Gaya"},
    )
    runner = CliRunner()
    result = runner.invoke(
        main,
        ["districtcourts", "districts", "--state", "8"],
    )
    assert result.exit_code == 0, result.output
    assert "Patna" in result.output
    assert "Gaya" in result.output


def test_districtcourts_complexes(monkeypatch):
    _patch_async_method(
        monkeypatch,
        "bharat_courts.districtcourts.client.DistrictCourtClient",
        "list_complexes",
        {"1080010@N@Y": "District Court Patna"},
    )
    runner = CliRunner()
    result = runner.invoke(
        main,
        [
            "districtcourts",
            "complexes",
            "--state",
            "8",
            "--dist",
            "1",
        ],
    )
    assert result.exit_code == 0, result.output
    assert "District Court Patna" in result.output


# ---------------------------------------------------------------------------
# calcuttahc group
# ---------------------------------------------------------------------------


def test_calcuttahc_search_human(monkeypatch):
    fake_case = CaseInfo(
        case_number="WPA/12886/2024",
        case_type="WPA",
        cnr_number="WBCHCA0239512024",
        petitioner="ALICE",
        respondent="UNION OF INDIA",
        court_name="Calcutta High Court - Appellate Side",
    )
    fake_orders = [
        CaseOrder(
            order_date=date(2024, 5, 10),
            order_type="Order",
            judge="J. SOMEONE",
            neutral_citation="2024:CHC-AS:1277",
            pdf_url="https://example/foo.pdf",
        )
    ]

    async def _impl(self, *args, **kwargs):
        return fake_case, fake_orders

    from bharat_courts.calcuttahc.client import CalcuttaHCClient

    monkeypatch.setattr(CalcuttaHCClient, "search_orders", _impl, raising=True)

    runner = CliRunner()
    result = runner.invoke(
        main,
        [
            "calcuttahc",
            "search",
            "--case-type",
            "12",
            "--case-number",
            "12886",
            "--year",
            "2024",
        ],
    )
    assert result.exit_code == 0, result.output
    assert "WPA/12886/2024" in result.output
    assert "ALICE" in result.output
    assert "2024:CHC-AS:1277" in result.output


def test_calcuttahc_search_json(monkeypatch):
    fake_case = CaseInfo(
        case_number="WPA/12886/2024",
        case_type="WPA",
        cnr_number="WBCHCA0239512024",
        petitioner="ALICE",
        respondent="UNION OF INDIA",
    )
    fake_orders = [
        CaseOrder(
            order_date=date(2024, 5, 10),
            order_type="Order",
            judge="J. SOMEONE",
            neutral_citation="2024:CHC-AS:1277",
        )
    ]

    async def _impl(self, *args, **kwargs):
        return fake_case, fake_orders

    from bharat_courts.calcuttahc.client import CalcuttaHCClient

    monkeypatch.setattr(CalcuttaHCClient, "search_orders", _impl, raising=True)

    runner = CliRunner()
    result = runner.invoke(
        main,
        [
            "--json",
            "calcuttahc",
            "search",
            "--case-type",
            "12",
            "--case-number",
            "12886",
            "--year",
            "2024",
        ],
    )
    assert result.exit_code == 0, result.output
    data = json.loads(result.output)
    assert data["case_info"]["cnr_number"] == "WBCHCA0239512024"
    assert isinstance(data["orders"], list)
    assert data["orders"][0]["order_date"] == "2024-05-10"


# ---------------------------------------------------------------------------
# judgments group
# ---------------------------------------------------------------------------


def test_judgments_search_human(monkeypatch):
    fake_sr = SearchResult(
        items=[
            JudgmentResult(
                title="State vs Foo",
                court_name="Delhi High Court",
                case_number="WP/1/2024",
                judgment_date=date(2024, 6, 1),
            )
        ],
        total_count=1,
        page=1,
        page_size=10,
        has_next=False,
    )
    _patch_async_method(
        monkeypatch,
        "bharat_courts.judgments.client.JudgmentSearchClient",
        "search",
        fake_sr,
    )

    runner = CliRunner()
    result = runner.invoke(main, ["judgments", "search", "--text", "section 498A"])
    assert result.exit_code == 0, result.output
    assert "State vs Foo" in result.output
    assert "WP/1/2024" in result.output


# ---------------------------------------------------------------------------
# sci group
# ---------------------------------------------------------------------------


def test_sci_recent_human(monkeypatch):
    fake = [
        JudgmentResult(
            title="UoI vs Bar",
            court_name="Supreme Court of India",
            case_number="C.A. 1/2024",
            judgment_date=date(2024, 6, 15),
            source_id="12345",
        )
    ]
    _patch_async_method(
        monkeypatch,
        "bharat_courts.sci.client.SCIClient",
        "list_recent_judgments",
        fake,
    )
    runner = CliRunner()
    result = runner.invoke(main, ["sci", "recent", "--limit", "1"])
    assert result.exit_code == 0, result.output
    assert "UoI vs Bar" in result.output
    assert "Diary: 12345" in result.output


# ---------------------------------------------------------------------------
# Helper coverage
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "raw, expected_prefix",
    [
        ("WPA/12886/2024", "WPA_12886_2024"),
        ("hello world!", "hello_world"),
        ("///", "unnamed_"),
        ("  spaced name  ", "spaced_name"),
    ],
)
def test_safe_filename(raw, expected_prefix):
    out = cli_module._safe_filename(raw)
    assert out.startswith(expected_prefix) or out == expected_prefix

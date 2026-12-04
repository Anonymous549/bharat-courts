"""Mutually authenticated gRPC adapter for the public court-data clients."""

from __future__ import annotations

import asyncio
import importlib
import ipaddress
import json
import logging
import re
from dataclasses import dataclass
from datetime import date
from pathlib import Path
from typing import Any, Literal
from urllib.parse import urlsplit

import grpc
from google.protobuf import json_format
from google.protobuf.struct_pb2 import Value

from bharat_courts.courts import get_court
from bharat_courts.grpc_api.limits import MAX_REQUEST_BYTES, MAX_RESPONSE_BYTES
from bharat_courts.grpc_api.proto import bharat_courts_pb2 as pb2
from bharat_courts.grpc_api.proto import bharat_courts_pb2_grpc as pb2_grpc

logger = logging.getLogger(__name__)

MAX_CONCURRENT_CALLS = 8
MAX_RESULT_LIMIT = 1000
MAX_TEXT_LENGTH = 2048


@dataclass(frozen=True)
class Endpoint:
    client: str
    method: str
    required: frozenset[str] = frozenset()
    optional: frozenset[str] = frozenset()
    response: Literal["json", "pdf", "pdf_batch"] = "json"
    streaming: bool = False
    year_range: bool = False
    pdf_host: str | None = None
    pdf_model_result: bool = False


CLIENTS = {
    "hc": ("bharat_courts.hcservices.client", "HCServicesClient"),
    "district": ("bharat_courts.districtcourts.client", "DistrictCourtClient"),
    "calcutta": ("bharat_courts.calcuttahc.client", "CalcuttaHCClient"),
    "judgments": ("bharat_courts.judgments.client", "JudgmentSearchClient"),
    "sci": ("bharat_courts.sci.client", "SCIClient"),
    "archive": ("bharat_courts.archive.client", "ArchiveClient"),
    "facade": ("bharat_courts.facade", "Judgments"),
}

ENDPOINTS: dict[str, Endpoint] = {
    "HcCaseStatus": Endpoint(
        "hc",
        "case_status",
        frozenset({"court_code", "case_type", "case_number", "year"}),
        frozenset({"bench_code"}),
    ),
    "HcCaseStatusByParty": Endpoint(
        "hc",
        "case_status_by_party",
        frozenset({"court_code", "party_name", "year"}),
        frozenset({"bench_code", "status_filter"}),
    ),
    "HcCaseStatusByAdvocate": Endpoint(
        "hc",
        "case_status_by_advocate",
        frozenset({"court_code"}),
        frozenset({"advocate_name", "bar_code", "bench_code", "status_filter"}),
    ),
    "HcAdvocateSearch": Endpoint(
        "hc",
        "advocate_search",
        frozenset({"court_code"}),
        frozenset({"advocate_name", "bar_code", "bench_code", "status_filter"}),
    ),
    "HcAdvocateCauseList": Endpoint(
        "hc",
        "advocate_cause_list",
        frozenset({"court_code", "bar_code", "causelist_date"}),
        frozenset({"bench_code"}),
    ),
    "HcCaseStatusByCnr": Endpoint("hc", "case_status_by_cnr", frozenset({"cnr"})),
    "HcCourtOrders": Endpoint(
        "hc",
        "court_orders",
        frozenset({"court_code", "case_type", "case_number", "year"}),
        frozenset({"bench_code"}),
    ),
    "HcCauseList": Endpoint(
        "hc",
        "cause_list",
        frozenset({"court_code"}),
        frozenset({"civil", "bench_code", "causelist_date"}),
    ),
    "HcListBenches": Endpoint("hc", "list_benches", frozenset({"court_code"})),
    "HcListCaseTypes": Endpoint(
        "hc", "list_case_types", frozenset({"court_code"}), frozenset({"bench_code"})
    ),
    "HcDownloadOrderPdf": Endpoint(
        "hc",
        "download_order_pdf",
        frozenset({"pdf_url"}),
        response="pdf",
        pdf_host="hcservices.ecourts.gov.in",
    ),
    "DistrictListStates": Endpoint("district", "list_states"),
    "DistrictListDistricts": Endpoint("district", "list_districts", frozenset({"state_code"})),
    "DistrictListComplexes": Endpoint(
        "district", "list_complexes", frozenset({"state_code", "dist_code"})
    ),
    "DistrictListEstablishments": Endpoint(
        "district",
        "list_establishments",
        frozenset({"state_code", "dist_code", "court_complex_code"}),
    ),
    "DistrictListCauseListCourts": Endpoint(
        "district",
        "list_cause_list_courts",
        frozenset({"state_code", "dist_code", "court_complex_code"}),
        frozenset({"est_code"}),
    ),
    "DistrictListCaseTypes": Endpoint(
        "district",
        "list_case_types",
        frozenset({"state_code", "dist_code", "court_complex_code"}),
        frozenset({"est_code"}),
    ),
    "DistrictCaseStatusByCnr": Endpoint("district", "case_status_by_cnr", frozenset({"cnr"})),
    "DistrictCaseStatus": Endpoint(
        "district",
        "case_status",
        frozenset(
            {
                "state_code",
                "dist_code",
                "court_complex_code",
                "case_type",
                "case_number",
                "year",
            }
        ),
        frozenset({"est_code"}),
    ),
    "DistrictCaseStatusByParty": Endpoint(
        "district",
        "case_status_by_party",
        frozenset({"state_code", "dist_code", "court_complex_code", "party_name", "year"}),
        frozenset({"est_code", "status_filter"}),
    ),
    "DistrictCourtOrders": Endpoint(
        "district",
        "court_orders",
        frozenset(
            {
                "state_code",
                "dist_code",
                "court_complex_code",
                "case_type",
                "case_number",
                "year",
            }
        ),
        frozenset({"est_code"}),
    ),
    "DistrictCauseList": Endpoint(
        "district",
        "cause_list",
        frozenset({"state_code", "dist_code", "court_complex_code", "court_no"}),
        frozenset({"est_code", "court_name", "causelist_date", "civil"}),
    ),
    "CalcuttaSearchOrders": Endpoint(
        "calcutta",
        "search_orders",
        frozenset({"case_type", "case_number", "year"}),
        frozenset({"establishment", "max_captcha_attempts"}),
    ),
    "CalcuttaDownloadOrderPdf": Endpoint(
        "calcutta",
        "download_order_pdf",
        frozenset({"pdf_url"}),
        response="pdf",
        pdf_host="calcuttahighcourt.gov.in",
    ),
    "JudgmentSearch": Endpoint(
        "judgments",
        "search",
        frozenset({"search_text"}),
        frozenset({"page", "page_size", "search_opt", "court_type", "max_captcha_attempts"}),
    ),
    "JudgmentSearchAll": Endpoint(
        "judgments",
        "search_all",
        frozenset({"search_text"}),
        frozenset({"page_size", "search_opt", "court_type", "max_captcha_attempts"}),
        streaming=True,
    ),
    "JudgmentDownloadPdf": Endpoint(
        "judgments",
        "download_pdf",
        frozenset({"judgment"}),
        frozenset({"court_type"}),
        response="pdf",
        pdf_host="judgments.ecourts.gov.in",
        pdf_model_result=True,
    ),
    "JudgmentDownloadPdfs": Endpoint(
        "judgments",
        "download_pdfs",
        frozenset({"judgments"}),
        frozenset({"court_type", "stop_on_error"}),
        response="pdf_batch",
        streaming=True,
        pdf_host="judgments.ecourts.gov.in",
    ),
    "SciListRecentJudgments": Endpoint(
        "sci", "list_recent_judgments", optional=frozenset({"limit"})
    ),
    "SciDownloadPdf": Endpoint(
        "sci",
        "download_pdf",
        frozenset({"judgment"}),
        response="pdf",
        pdf_host="www.sci.gov.in",
        pdf_model_result=True,
    ),
    "ArchiveSearch": Endpoint(
        "archive",
        "search",
        optional=frozenset({"court", "year", "judge", "party", "citation", "cnr", "limit"}),
        year_range=True,
    ),
    "ArchiveIterJudgments": Endpoint(
        "archive",
        "iter_judgments",
        optional=frozenset(
            {
                "court",
                "year",
                "judge",
                "party",
                "citation",
                "cnr",
                "batch_size",
                "max_results",
            }
        ),
        streaming=True,
        year_range=True,
    ),
    "ArchiveFetchPdf": Endpoint(
        "archive",
        "fetch_pdf",
        frozenset({"cnr"}),
        frozenset({"language"}),
        response="pdf",
    ),
    "ArchivePrefetchSciYear": Endpoint(
        "archive",
        "prefetch_sci_year",
        frozenset({"year"}),
        frozenset({"language"}),
    ),
    "ArchiveCount": Endpoint("archive", "count", optional=frozenset({"court", "year"})),
    "FederatedFind": Endpoint(
        "facade",
        "find",
        optional=frozenset(
            {"text", "court", "year", "judge", "party", "citation", "cnr", "source", "limit"}
        ),
        year_range=True,
    ),
    "FederatedFetchPdf": Endpoint(
        "facade",
        "fetch_pdf",
        frozenset({"cnr"}),
        frozenset({"language"}),
        response="pdf",
    ),
}

_STRING_FIELDS = frozenset(
    {
        "court_code",
        "case_type",
        "case_number",
        "year",
        "party_name",
        "bench_code",
        "status_filter",
        "advocate_name",
        "bar_code",
        "causelist_date",
        "cnr",
        "pdf_url",
        "state_code",
        "dist_code",
        "court_complex_code",
        "est_code",
        "court_no",
        "court_name",
        "establishment",
        "search_text",
        "search_opt",
        "court_type",
        "language",
        "court",
        "judge",
        "party",
        "citation",
        "text",
        "source",
    }
)
_INTEGER_FIELDS = frozenset(
    {"page", "page_size", "limit", "max_captcha_attempts", "batch_size", "max_results"}
)
_BOOLEAN_FIELDS = frozenset({"civil", "stop_on_error"})
_YEAR_RANGE_METHODS = frozenset({"ArchiveSearch", "ArchiveIterJudgments", "FederatedFind"})
_PDF_HOSTS = {
    "HcDownloadOrderPdf": "hcservices.ecourts.gov.in",
    "CalcuttaDownloadOrderPdf": "calcuttahighcourt.gov.in",
    "JudgmentDownloadPdf": "judgments.ecourts.gov.in",
    "SciDownloadPdf": "www.sci.gov.in",
}
_CNR_PATTERN = re.compile(r"^[A-Za-z0-9 -]{1,32}$")


def _read_file(path: str | Path, label: str) -> bytes:
    try:
        content = Path(path).expanduser().read_bytes()
    except OSError as exc:
        raise ValueError(f"Unable to read {label} file: {path}") from exc
    if not content:
        raise ValueError(f"{label} file is empty: {path}")
    return content


def server_credentials(
    certificate_chain: str | Path,
    private_key: str | Path,
    client_ca: str | Path,
) -> grpc.ServerCredentials:
    """Build TLS credentials that reject clients without a trusted certificate."""
    return grpc.ssl_server_credentials(
        (
            (
                _read_file(private_key, "server private key"),
                _read_file(certificate_chain, "server certificate"),
            ),
        ),
        root_certificates=_read_file(client_ca, "client CA"),
        require_client_auth=True,
    )


def _as_int(value: Any, key: str) -> int:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError(f"{key} must be an integer")
    if not float(value).is_integer():
        raise ValueError(f"{key} must be an integer")
    return int(value)


def _year_filter(value: Any) -> int | tuple[int, int]:
    if isinstance(value, str):
        if re.fullmatch(r"\d{4}", value):
            return int(value)
        match = re.fullmatch(r"(\d{4})-(\d{4})", value)
        if match:
            low, high = map(int, match.groups())
            if low <= high:
                return low, high
        raise ValueError("year must be YYYY or an inclusive YYYY-YYYY range")
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        year = _as_int(value, "year")
        if 1000 <= year <= 9999:
            return year
    if isinstance(value, list) and len(value) == 2:
        low = _as_int(value[0], "year[0]")
        high = _as_int(value[1], "year[1]")
        if 1000 <= low <= high <= 9999:
            return low, high
    raise ValueError("year must be YYYY or an inclusive [start_year, end_year] range")


def _safe_pdf_url(value: str, host: str, *, allow_relative: bool = False) -> str:
    if "\\" in value or any(ord(char) < 32 for char in value):
        raise ValueError("pdf_url contains invalid characters")
    parsed = urlsplit(value)
    if allow_relative and not parsed.scheme and not parsed.netloc:
        if not value.startswith("/") or value.startswith("//") or ".." in parsed.path.split("/"):
            raise ValueError("pdf_url must be a same-origin path")
        return value
    if (
        parsed.scheme != "https"
        or parsed.hostname != host
        or parsed.username is not None
        or parsed.password is not None
        or parsed.port is not None
    ):
        raise ValueError(f"pdf_url must use HTTPS on the approved host {host}")
    return value


def _judgment_result(value: Any, pdf_host: str) -> Any:
    from bharat_courts.models import JudgmentResult

    if not isinstance(value, dict):
        raise ValueError("judgment must be an object")
    allowed = {
        "title",
        "court_name",
        "case_number",
        "judgment_date",
        "judges",
        "pdf_url",
        "citation",
        "bench_type",
        "source_url",
        "source_id",
        "metadata",
    }
    if set(value) - allowed:
        raise ValueError("judgment contains unsupported fields")
    if not isinstance(value.get("title"), str) or not isinstance(value.get("court_name"), str):
        raise ValueError("judgment.title and judgment.court_name must be strings")
    pdf_url = value.get("pdf_url")
    if not isinstance(pdf_url, str):
        raise ValueError("judgment.pdf_url must be a string")
    relative = pdf_host == "judgments.ecourts.gov.in"
    _safe_pdf_url(pdf_url, pdf_host, allow_relative=relative)
    source_url = value.get("source_url", "")
    if source_url:
        _safe_pdf_url(source_url, pdf_host)
    day = value.get("judgment_date")
    if day is not None:
        if not isinstance(day, str):
            raise ValueError("judgment.judgment_date must be an ISO date string")
        try:
            day = date.fromisoformat(day)
        except ValueError as exc:
            raise ValueError("judgment.judgment_date must be an ISO date string") from exc
    judges = value.get("judges", [])
    metadata = value.get("metadata", {})
    if not isinstance(judges, list) or not all(isinstance(item, str) for item in judges):
        raise ValueError("judgment.judges must be a list of strings")
    if not isinstance(metadata, dict):
        raise ValueError("judgment.metadata must be an object")
    return JudgmentResult(
        title=value["title"],
        court_name=value["court_name"],
        case_number=value.get("case_number", ""),
        judgment_date=day,
        judges=judges,
        pdf_url=pdf_url,
        citation=value.get("citation", ""),
        bench_type=value.get("bench_type", ""),
        source_url=source_url,
        source_id=value.get("source_id", ""),
        metadata=metadata,
    )


def _validated_parameters(name: str, request: pb2.JsonRequest) -> dict[str, Any]:
    spec = ENDPOINTS[name]
    try:
        params = json_format.MessageToDict(request.parameters, preserving_proto_field_name=True)
    except (TypeError, ValueError) as exc:
        raise ValueError("parameters must be a JSON object") from exc
    if not isinstance(params, dict):
        raise ValueError("parameters must be a JSON object")
    allowed = spec.required | spec.optional
    unknown = params.keys() - allowed
    if unknown:
        raise ValueError(f"unsupported parameter(s): {', '.join(sorted(unknown))}")
    missing = spec.required - params.keys()
    if missing:
        raise ValueError(f"missing required parameter(s): {', '.join(sorted(missing))}")

    for key, value in params.items():
        if value is None:
            if key == "max_results":
                continue
            raise ValueError(f"{key} cannot be null")
        if key in _STRING_FIELDS and key != "year" and not isinstance(value, str):
            raise ValueError(f"{key} must be a string")
        if key in _INTEGER_FIELDS:
            params[key] = _as_int(value, key)
        if key in _BOOLEAN_FIELDS and not isinstance(value, bool):
            raise ValueError(f"{key} must be a boolean")
        if key == "judgment":
            params[key] = _judgment_result(value, spec.pdf_host or "")
        if key == "judgments":
            if not isinstance(value, list) or not value:
                raise ValueError("judgments must be a non-empty list")
            if len(value) > MAX_RESULT_LIMIT:
                raise ValueError(f"judgments cannot contain more than {MAX_RESULT_LIMIT} items")
            params[key] = [_judgment_result(item, spec.pdf_host or "") for item in value]
        if key == "pdf_url":
            if not isinstance(value, str):
                raise ValueError("pdf_url must be a string")
            allow_relative = name == "JudgmentDownloadPdf"
            params[key] = _safe_pdf_url(value, spec.pdf_host or "", allow_relative=allow_relative)

    if "year" in params:
        if name in _YEAR_RANGE_METHODS:
            params["year"] = _year_filter(params["year"])
        elif name in {"ArchiveCount", "ArchivePrefetchSciYear"}:
            params["year"] = _as_int(params["year"], "year")
        elif not isinstance(params["year"], str):
            raise ValueError("year must be a string")

    if name in {"HcCaseStatusByAdvocate", "HcAdvocateSearch"}:
        if bool(params.get("advocate_name")) == bool(params.get("bar_code")):
            raise ValueError("provide exactly one of advocate_name or bar_code")
    if "cnr" in params and not _CNR_PATTERN.fullmatch(params["cnr"]):
        raise ValueError("cnr contains invalid characters")
    if "court_code" in params:
        court = get_court(params.pop("court_code"))
        if court is None:
            raise ValueError("unknown court_code")
        params["court"] = court
    if "source" in params and params["source"] not in {"auto", "archive", "live"}:
        raise ValueError("source must be auto, archive, or live")
    if "status_filter" in params and params["status_filter"] not in {
        "Pending",
        "Disposed",
        "Both",
    }:
        raise ValueError("status_filter must be Pending, Disposed, or Both")
    if "search_opt" in params and params["search_opt"] not in {"PHRASE", "ANY", "ALL"}:
        raise ValueError("search_opt must be PHRASE, ANY, or ALL")
    if "court_type" in params and params["court_type"] not in {"2", "3"}:
        raise ValueError("court_type must be 2 (High Courts) or 3 (Supreme Court)")
    for key in (
        "search_text",
        "text",
        "party_name",
        "advocate_name",
        "bar_code",
        "judge",
        "party",
        "citation",
    ):
        if key in params and len(params[key]) > MAX_TEXT_LENGTH:
            raise ValueError(f"{key} exceeds the {MAX_TEXT_LENGTH}-character limit")
    for key in ("page", "page_size", "batch_size", "max_captcha_attempts"):
        if key in params and params[key] < 1:
            raise ValueError(f"{key} must be positive")
    if "max_results" in params and params["max_results"] is not None and params["max_results"] < 0:
        raise ValueError("max_results cannot be negative")
    if "limit" in params and params["limit"] < 0:
        raise ValueError("limit cannot be negative")
    if "max_captcha_attempts" in params and params["max_captcha_attempts"] > 10:
        raise ValueError("max_captcha_attempts cannot exceed 10")
    if "limit" in params and params["limit"] > MAX_RESULT_LIMIT:
        raise ValueError(f"limit cannot exceed {MAX_RESULT_LIMIT}")
    if "page_size" in params and params["page_size"] > MAX_RESULT_LIMIT:
        raise ValueError(f"page_size cannot exceed {MAX_RESULT_LIMIT}")
    if "batch_size" in params and params["batch_size"] > MAX_RESULT_LIMIT:
        raise ValueError(f"batch_size cannot exceed {MAX_RESULT_LIMIT}")
    if (
        "max_results" in params
        and params["max_results"] is not None
        and params["max_results"] > MAX_RESULT_LIMIT
    ):
        raise ValueError(f"max_results cannot exceed {MAX_RESULT_LIMIT}")
    return params


def _jsonable(value: Any) -> Any:
    if hasattr(value, "to_dict"):
        return value.to_dict(exclude_none=True)
    if isinstance(value, dict):
        return {key: _jsonable(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [_jsonable(item) for item in value]
    if isinstance(value, date):
        return value.isoformat()
    return value


def _json_response(value: Any) -> pb2.JsonResponse:
    result = Value()
    json_format.Parse(json.dumps(_jsonable(value)), result)
    return pb2.JsonResponse(result=result)


def _json_value(value: Any) -> Value:
    result = Value()
    json_format.Parse(json.dumps(_jsonable(value)), result)
    return result


def _pdf_response(content: bytes) -> pb2.PdfResponse:
    if len(content) > MAX_RESPONSE_BYTES:
        raise RuntimeError(f"PDF response exceeds the {MAX_RESPONSE_BYTES}-byte transport limit")
    return pb2.PdfResponse(content=content)


def _client_url_hosts() -> dict[str, set[str]]:
    return {
        "hc": {"hcservices.ecourts.gov.in"},
        "district": {"services.ecourts.gov.in"},
        "calcutta": {"calcuttahighcourt.gov.in"},
        "judgments": {"judgments.ecourts.gov.in"},
        "sci": {"www.sci.gov.in"},
    }


class BharatCourtsService(pb2_grpc.BharatCourtsServicer):
    """RPC adapter. Each SDK client is reused and serialized to retain sessions and rate limits."""

    def __init__(self) -> None:
        self._clients: dict[str, Any] = {}
        self._locks = {name: asyncio.Lock() for name in CLIENTS}

    async def _get_client(self, key: str) -> Any:
        if key in self._clients:
            return self._clients[key]
        module_name, class_name = CLIENTS[key]
        client_class = getattr(importlib.import_module(module_name), class_name)
        kwargs: dict[str, Any] = {}
        if key in _client_url_hosts():
            from bharat_courts.http import RateLimitedClient

            http_kwargs: dict[str, Any] = {"allowed_redirect_hosts": _client_url_hosts()[key]}
            if key == "calcutta":
                from bharat_courts.http import create_legacy_ssl_context

                http_kwargs["ssl_context"] = create_legacy_ssl_context()
            kwargs["http_client"] = RateLimitedClient(**http_kwargs)
        client = client_class(**kwargs)
        await client.__aenter__()
        self._clients[key] = client
        return client

    async def _run_unary(
        self, name: str, request: pb2.JsonRequest, context: grpc.aio.ServicerContext
    ) -> pb2.JsonResponse | pb2.PdfResponse:
        spec = ENDPOINTS[name]
        try:
            params = _validated_parameters(name, request)
        except (TypeError, ValueError) as exc:
            await context.abort(grpc.StatusCode.INVALID_ARGUMENT, str(exc))

        try:
            async with self._locks[spec.client]:
                client = await self._get_client(spec.client)
                result = await getattr(client, spec.method)(**params)
            if spec.response == "pdf":
                content = result.pdf_bytes if spec.pdf_model_result else result
                if not isinstance(content, bytes):
                    raise RuntimeError("SDK returned no PDF bytes")
                return _pdf_response(content)
            if name == "CalcuttaSearchOrders":
                case_info, orders = result
                result = {"case_info": case_info, "orders": orders}
            return _json_response(result)
        except NotImplementedError as exc:
            await context.abort(grpc.StatusCode.UNIMPLEMENTED, str(exc))
        except ImportError:
            await context.abort(
                grpc.StatusCode.FAILED_PRECONDITION,
                "This endpoint requires an optional bharat-courts extra",
            )
        except (TypeError, ValueError) as exc:
            await context.abort(grpc.StatusCode.INVALID_ARGUMENT, str(exc))
        except Exception as exc:
            logger.warning("gRPC endpoint %s failed (%s)", name, type(exc).__name__)
            await context.abort(
                grpc.StatusCode.UNAVAILABLE,
                "Court data provider request failed",
            )

    async def _run_stream(
        self, name: str, request: pb2.JsonRequest, context: grpc.aio.ServicerContext
    ):
        spec = ENDPOINTS[name]
        try:
            params = _validated_parameters(name, request)
        except (TypeError, ValueError) as exc:
            await context.abort(grpc.StatusCode.INVALID_ARGUMENT, str(exc))
        try:
            async with self._locks[spec.client]:
                client = await self._get_client(spec.client)
                result = getattr(client, spec.method)(**params)
                if spec.response == "pdf_batch":
                    for judgment in await result:
                        content = judgment.pdf_bytes or b""
                        if len(content) > MAX_RESPONSE_BYTES:
                            raise RuntimeError(
                                f"PDF response exceeds the {MAX_RESPONSE_BYTES}-byte "
                                "transport limit"
                            )
                        yield pb2.JudgmentPdfResult(
                            judgment=_json_value(judgment.to_dict(exclude_none=True)),
                            content=content,
                            downloaded=bool(content),
                        )
                else:
                    async for item in result:
                        yield _json_response(item)
        except NotImplementedError as exc:
            await context.abort(grpc.StatusCode.UNIMPLEMENTED, str(exc))
        except ImportError:
            await context.abort(
                grpc.StatusCode.FAILED_PRECONDITION,
                "This endpoint requires an optional bharat-courts extra",
            )
        except (TypeError, ValueError) as exc:
            await context.abort(grpc.StatusCode.INVALID_ARGUMENT, str(exc))
        except Exception as exc:
            logger.warning("gRPC endpoint %s failed (%s)", name, type(exc).__name__)
            await context.abort(
                grpc.StatusCode.UNAVAILABLE,
                "Court data provider request failed",
            )

    async def close(self) -> None:
        for key, client in reversed(tuple(self._clients.items())):
            if key == "facade":
                await client.aclose()
            else:
                await client.__aexit__(None, None, None)
        self._clients.clear()


def _bind_rpc(name: str, endpoint: Endpoint):
    if endpoint.streaming:

        async def rpc(self, request, context):
            async for item in self._run_stream(name, request, context):
                yield item

    else:

        async def rpc(self, request, context):
            return await self._run_unary(name, request, context)

    rpc.__name__ = name
    return rpc


for _rpc_name, _endpoint in ENDPOINTS.items():
    setattr(BharatCourtsService, _rpc_name, _bind_rpc(_rpc_name, _endpoint))


def create_server() -> tuple[grpc.aio.Server, BharatCourtsService]:
    """Create an unbound gRPC server and register the API implementation."""
    server = grpc.aio.server(
        maximum_concurrent_rpcs=MAX_CONCURRENT_CALLS,
        options=[
            ("grpc.max_receive_message_length", MAX_REQUEST_BYTES),
            ("grpc.max_send_message_length", MAX_RESPONSE_BYTES),
        ],
    )
    service = BharatCourtsService()
    pb2_grpc.add_BharatCourtsServicer_to_server(service, server)
    return server, service


async def serve(
    host: str,
    port: int,
    certificate_chain: str | Path,
    private_key: str | Path,
    client_ca: str | Path,
) -> None:
    """Run the gRPC service; the server always requires mTLS client certificates."""
    if not host or any(char.isspace() for char in host):
        raise ValueError("host must be a non-empty hostname or IP address")
    try:
        ipaddress.ip_address(host)
    except ValueError:
        if not re.fullmatch(r"[A-Za-z0-9.-]+", host):
            raise ValueError("host must be a hostname or IP address")
    if not 0 <= port <= 65535:
        raise ValueError("port must be between 0 and 65535")
    credentials = server_credentials(certificate_chain, private_key, client_ca)
    server, service = create_server()
    address = f"{host}:{port}"
    bound_port = server.add_secure_port(address, credentials)
    if bound_port == 0:
        raise RuntimeError(f"Could not bind secure gRPC listener at {address}")
    await server.start()
    logger.info("Bharat Courts gRPC listener started on %s:%d (mTLS required)", host, bound_port)
    try:
        await server.wait_for_termination()
    finally:
        await server.stop(grace=5)
        await service.close()


__all__ = [
    "CLIENTS",
    "ENDPOINTS",
    "BharatCourtsService",
    "create_server",
    "server_credentials",
    "serve",
]

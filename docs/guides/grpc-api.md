# gRPC API

The optional gRPC server exposes the implemented read-only fetch/search operations
from the Python SDK for service-to-service use. It requires mutual TLS (mTLS):
the server verifies client certificates against the configured CA, and clients
verify the server certificate. There are no unauthenticated or plaintext
listeners.

Install the CLI and gRPC extras:

```bash
pip install "bharat-courts[cli,grpc]"
```

The server defaults to `127.0.0.1:50051` and requires a server certificate,
matching private key, and client CA certificate:

```bash
bharat-courts grpc serve \
  --server-cert /run/secrets/bharat-courts-server.pem \
  --server-key /run/secrets/bharat-courts-server-key.pem \
  --client-ca /run/secrets/bharat-courts-client-ca.pem
```

Keep private keys in an approved secret store. Bind beyond loopback only when
network access is restricted to intended callers; every caller trusted by the
configured CA can invoke the full read-only API. mTLS authenticates the
connection, but this service does not currently implement per-client or
per-RPC authorization. The API returns public court data and does not provide
tenant-specific data isolation.

## Calling the API

`bharat-courts` does not ship a `.proto` schema or force a single language SDK on external callers. Generate client stubs in your own language by running your language's `protoc` / gRPC compiler against your service contract:

```bash
# Python
python -m grpc_tools.protoc -I path/to/proto --python_out=. --grpc_python_out=. bharat_courts.proto

# Go
protoc -I path/to/proto --go_out=. --go-grpc_out=. bharat_courts.proto

# Java (or via protobuf-maven-plugin: mvn compile)
protoc -I path/to/proto --java_out=. --grpc-java_out=. bharat_courts.proto
```

The Python server's pre-generated stubs are in
[`src/bharat_courts/grpc_api/proto/`](../../src/bharat_courts/grpc_api/proto/).
The Python helper builds a secure async channel from PEM files or PEM bytes:

```python
import asyncio
from google.protobuf.json_format import MessageToDict

from bharat_courts.grpc_api.client import secure_channel
from bharat_courts.grpc_api.proto import bharat_courts_pb2 as pb2
from bharat_courts.grpc_api.proto import bharat_courts_pb2_grpc as pb2_grpc


async def main():
    async with secure_channel(
        "127.0.0.1:50051",
        root_certificate="/run/secrets/bharat-courts-server-ca.pem",
        client_certificate="/run/secrets/caller.pem",
        client_key="/run/secrets/caller-key.pem",
    ) as channel:
        stub = pb2_grpc.BharatCourtsStub(channel)
        request = pb2.JsonRequest()
        request.parameters.update({"state_code": "8"})
        response = await stub.DistrictListDistricts(request)
        print(MessageToDict(response.result))


asyncio.run(main())
```

`JsonResponse.result` is a protobuf `Value` and represents JSON-compatible
objects, arrays, strings, numbers, booleans, or null. PDF methods return raw
bytes in `PdfResponse.content`. `JudgmentSearchAll`, `JudgmentDownloadPdfs`, and `ArchiveIterJudgments` are
server-streaming RPCs. Batch PDF results include each judgment's metadata,
downloaded bytes when available, and a `downloaded` flag. The server caps request
messages at 1 MiB, responses at 16 MiB, and concurrent calls at eight.

## RPC coverage

These are the RPCs currently registered by the service; the mapping and
validation are tested against the protobuf descriptor and SDK client methods so
an implemented public operation cannot silently be omitted.

| RPC | Required `parameters` keys | Optional `parameters` keys | Response |
|---|---|---|---|
| `HcCaseStatus` | `court_code`, `case_type`, `case_number`, `year` | `bench_code` | JSON |
| `HcCaseStatusByParty` | `court_code`, `party_name`, `year` | `bench_code`, `status_filter` | JSON |
| `HcCaseStatusByAdvocate` | `court_code` | `advocate_name` or `bar_code`, `bench_code`, `status_filter` | JSON |
| `HcAdvocateSearch` | `court_code` | `advocate_name` or `bar_code`, `bench_code`, `status_filter` | JSON |
| `HcAdvocateCauseList` | `court_code`, `bar_code`, `causelist_date` | `bench_code` | JSON |
| `HcCaseStatusByCnr` | `cnr` | — | JSON |
| `HcCourtOrders` | `court_code`, `case_type`, `case_number`, `year` | `bench_code` | JSON |
| `HcCauseList` | `court_code` | `bench_code`, `causelist_date`, `civil` | JSON |
| `HcListBenches` | `court_code` | — | JSON |
| `HcListCaseTypes` | `court_code` | `bench_code` | JSON |
| `HcDownloadOrderPdf` | `pdf_url` | — | PDF bytes |
| `DistrictListStates` | — | — | JSON |
| `DistrictListDistricts` | `state_code` | — | JSON |
| `DistrictListComplexes` | `state_code`, `dist_code` | — | JSON |
| `DistrictListEstablishments` | `state_code`, `dist_code`, `court_complex_code` | — | JSON |
| `DistrictListCauseListCourts` | `state_code`, `dist_code`, `court_complex_code` | `est_code` | JSON |
| `DistrictListCaseTypes` | `state_code`, `dist_code`, `court_complex_code` | `est_code` | JSON |
| `DistrictCaseStatusByCnr` | `cnr` | — | JSON |
| `DistrictCaseStatus` | `state_code`, `dist_code`, `court_complex_code`, `case_type`, `case_number`, `year` | `est_code` | JSON |
| `DistrictCaseStatusByParty` | `state_code`, `dist_code`, `court_complex_code`, `party_name`, `year` | `est_code`, `status_filter` | JSON |
| `DistrictCourtOrders` | `state_code`, `dist_code`, `court_complex_code`, `case_type`, `case_number`, `year` | `est_code` | JSON |
| `DistrictCauseList` | `state_code`, `dist_code`, `court_complex_code`, `court_no` | `est_code`, `court_name`, `causelist_date`, `civil` | JSON |
| `CalcuttaSearchOrders` | `case_type`, `case_number`, `year` | `establishment`, `max_captcha_attempts` | JSON |
| `CalcuttaDownloadOrderPdf` | `pdf_url` | — | PDF bytes |
| `JudgmentSearch` | `search_text` | `page`, `page_size`, `search_opt`, `court_type`, `max_captcha_attempts` | JSON |
| `JudgmentSearchAll` | `search_text` | `page_size`, `search_opt`, `court_type`, `max_captcha_attempts` | JSON stream |
| `JudgmentDownloadPdf` | `judgment` | `court_type` | PDF bytes |
| `JudgmentDownloadPdfs` | non-empty `judgments` list | `court_type`, `stop_on_error` | Stream of judgment metadata and PDF bytes |
| `SciListRecentJudgments` | — | `limit` | JSON |
| `SciDownloadPdf` | `judgment` | — | PDF bytes |
| `ArchiveSearch` | — | `court`, `year`, `judge`, `party`, `citation`, `cnr`, `limit` | JSON |
| `ArchiveIterJudgments` | — | `court`, `year`, `judge`, `party`, `citation`, `cnr`, `batch_size`, `max_results` | JSON stream |
| `ArchiveFetchPdf` | `cnr` | `language` | PDF bytes |
| `ArchivePrefetchSciYear` | `year` | `language` | JSON |
| `ArchiveCount` | — | `court`, `year` | JSON |
| `FederatedFind` | — | `text`, `court`, `year`, `judge`, `party`, `citation`, `cnr`, `source`, `limit` | JSON |
| `FederatedFetchPdf` | `cnr` | `language` | PDF bytes |

`parameters` is a protobuf `Struct` containing a JSON object. Keys match the
SDK method keyword names, except `court_code` is resolved through the court
registry and passed to the SDK as a `Court`. Optional values omitted from the
object use the SDK defaults. `status_filter` accepts `Pending`, `Disposed`, or
`Both`; `search_opt` accepts `PHRASE`, `ANY`, or `ALL`; and `court_type` accepts
`"2"` (High Courts) or `"3"` (Supreme Court). `year` accepts `YYYY` or an inclusive
`YYYY-YYYY` range for archive/federated searches; `ArchiveCount` and
`ArchivePrefetchSciYear` take a numeric year.

`FederatedFind` requires at least one search filter. `limit`, `page_size`, and
batch sizes are capped at 1,000; CAPTCHA attempts are capped at 10.

The `judgment` object accepted by PDF methods supports `title`, `court_name`,
`case_number`, `judgment_date`, `judges`, `pdf_url`, `citation`, `bench_type`,
`source_url`, `source_id`, and `metadata`. PDF URLs are restricted to their
corresponding official host; relative paths are accepted only for the live
judgment-search portal. Result limits and numeric values are bounded and
validated before the SDK is called.

This covers all implemented public async fetch/search operations across those
clients, including the batch PDF helper.
District Courts does not expose a public PDF-download method, and the Supreme
Court client's `search_by_year` / `search_by_party` methods are not implemented;
neither is presented as an available RPC. Portal CAPTCHAs remain manual by
default; the service does not implicitly enable automated solving.

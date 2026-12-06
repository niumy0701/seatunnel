import ChangeLog from '../changelog/connector-openai.md';

# OpenAI

## Support Those Engines

> SeaTunnel Zeta<br/>
> Flink<br/>
> Spark

## Description

The OpenAI source reads LLM platform asset listings from the OpenAI API: uploaded `files` metadata,
`vector_stores` state (including file processing counts), and Batch API `batches` job state. It is
a bounded, read-only batch source: one resource per source instance, one job reads the whole
listing once, and every column it emits is fixed per resource.

Reads use a plain API key with `Authorization: Bearer` authentication only. The deprecated
Assistants API (assistants/threads/runs, sunset 2026-08-26) and the `/organization/*` admin
endpoints are not covered; see the design note for the scope.

## Source Options

| Name | Type | Required | Default | Description |
| --- | --- | --- | --- | --- |
| api_key | String | Yes | - | OpenAI API key, sent only as the `Authorization: Bearer` request header. Treat it as secret material; see [Credential safety](#credential-safety). |
| resource | String | Yes | - | Which OpenAI list to read: `files`, `vector_stores` or `batches`. One resource per source instance. |
| purpose | String | No | - | Only return files with the given purpose (`assistants`, `batch`, `fine-tune`, `vision`, `user_data`, ...). Only accepted for `resource = "files"`. |
| page_size | Integer | No | 100 | `limit` list parameter, clamped to 1..100 (the endpoint maximum for `vector_stores` and `batches`). |
| order | String | No | `desc` | Sort order by `created_at`: `desc` (the API default, newest first - a snapshot tail read) or `asc` (a full export read). |
| max_records | Integer | No | - | Fail, never truncate, once more records than this bound would be read across the whole walk; unlimited when omitted. |
| request_timeout_ms | Integer | No | 10000 | Per-request HTTP timeout, 100 to 120000 ms. |
| retry_attempts | Integer | No | 3 | Additional attempts per request for 429, 5xx or transport failure, 0 to 10; a `Retry-After` header is honored and capped at 60 s. |
| base_url | String | No | `https://api.openai.com/v1` | API origin ending with the version path; override for gateways or a test double. |

## Pagination and restart

All three list endpoints share one envelope: `{data, first_id, last_id, has_more}` with `created_at`
ordering and an `after` cursor (the previous page's `last_id`). The reader walks pages until
`has_more=false`; 16 consecutive empty pages that still claim `has_more=true` fail as a malformed
response instead of trusting the cursor, and a repeated cursor fails instead of looping.

The listing endpoints expose no server-side time filter, so the source offers no
`start_date`/`end_date`: rows carry `created_at` (and `last_active_at`, `completed_at`, ... where
present) for downstream filtering. A `max_records` bound is checked per page before any row is
emitted, so an over-limit read fails the job rather than truncating silently.

The read is bounded, single split and persists no cursor state: a restart re-reads the whole
listing from the first page (at-least-once; rows already emitted before a failure can be
re-emitted). Because listings change between runs, a file or batch removed in the meantime is no
longer readable at any cursor.

## Error handling

A `429` or `5xx` page is retried honoring `Retry-After` (capped at 60 s) up to `retry_attempts`
per request; `401`/`403` and any other 4xx fail immediately. Failure messages report the HTTP
status plus a bounded provider error summary (`error.type` / `error.code`) - provider response
text never reaches job diagnostics.

## Output columns

`resource = "files"` (fixed, 9 columns):

| Column | Type | Notes |
| --- | --- | --- |
| id | STRING | The file identifier, e.g. `file-abc123` |
| object | STRING | Always `file` |
| bytes | BIGINT | File size in bytes; null while not yet available |
| created_at | BIGINT | Unix-time seconds |
| expires_at | BIGINT | Null when no expiry is set |
| filename | STRING | |
| purpose | STRING | `batch`, `fine-tune`, ... |
| status | STRING | Deprecated by the API but still returned |
| status_details | STRING | Deprecated by the API; null unless set |

`resource = "vector_stores"` (fixed, 9 columns): `id`, `object`, `created_at` (BIGINT), `name`,
`usage_bytes` (BIGINT), `file_counts` (STRING, the JSON map verbatim), `status`,
`last_active_at` (BIGINT), `metadata` (STRING, the JSON map verbatim).

`resource = "batches"` (fixed, 13 columns): `id`, `object`, `endpoint`, `model`, `errors`
(STRING, JSON verbatim; null when the batch has no errors), `input_file_id`, `completion_window`,
`status` (`validating`/`failed`/`in_progress`/`finalizing`/`completed`/`expired`/`cancelling`/
`cancelled`), `created_at`, `in_progress_at`, `completed_at` (BIGINT, null until reached),
`request_counts` and `usage` (STRING, JSON verbatim).

## Task Example

The example reads the key from the environment, so the real credential never lands in the job
file:

```hocon
env {
  parallelism = 1
  job.mode = "BATCH"
}

source {
  OpenAI {
    api_key = "${env:OPENAI_API_KEY}"
    resource = "files"
    purpose = "batch"
    order = "desc"
    page_size = 100
  }
}

sink {
  Console {}
}
```

## Credential safety

- `api_key` is **not** part of SeaTunnel's built-in config-shading sensitive keywords (password, username, auth, token, access_key, secret_key). If you rely on config shading to protect your job files, add `api_key` to your shade configuration's sensitive keyword list explicitly.
- Prefer runtime substitution from the environment (`${env:OPENAI_API_KEY}`) over hardcoded keys in shared job files.
- The connector sends the key only in the `Authorization: Bearer` header. It never appears in request URLs, and provider response text is never copied into job diagnostics.

## Changelog

<ChangeLog />

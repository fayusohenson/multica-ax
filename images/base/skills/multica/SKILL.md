---
name: multica
description: How to call the Multica API from the sandbox — comment on the issue, update its status, download attachments. Use when the task calls for reporting progress or results back to Multica directly.
---

# Calling the Multica API from this sandbox

The bridge injects your Multica credential at the egress gateway: requests to
the Multica server get their `Authorization` header replaced with the run's
task-scoped token in flight. The token never enters the sandbox — never ask
for one, and never echo header values.

## What the task credential authorizes

Against the Multica server (`$MULTICA_SERVER_URL`, set in the environment):

- `GET /api/issues/{issue-id}` — read the issue
- `POST /api/issues/{issue-id}/comments` — post a comment (JSON body)
- `PUT /api/issues/{issue-id}` — update the issue (status, fields)
- `GET /api/attachments/{id}/download` — download an attachment

`{issue-id}` is the prompt's `Issue ID` (a UUID), never the Multica task ID.

## Using the multica CLI

The `multica` CLI is preinstalled and reads `MULTICA_SERVER_URL` and
`MULTICA_TOKEN` from the environment. Run `multica --help` to discover the
command surface (issue comments, status updates, attachments) — it targets
the same server with the same injected credential. Prefer it over raw curl.

A quick-create run has no issue yet: run the prompt's single
`multica issue create ... --output json` command with its environment
assignments kept verbatim, exactly once, and never retry it.

## Raw curl fallback

```sh
curl -sS -X POST "$MULTICA_SERVER_URL/api/issues/<issue-id>/comments" \
  -H 'Authorization: Bearer placeholder-injected-at-egress' \
  -H 'Content-Type: application/json' \
  -d '{"body":"progress update ..."}'
```

The placeholder token value is intentional: the gateway discards it and
injects the real credential. Requests to any other host get no credential.

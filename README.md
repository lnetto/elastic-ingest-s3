# elastic-ingest-s3

An Elasticsearch plugin that looks like an **S3 bucket**. Anything that can upload files to S3 (the AWS CLI
and SDKs, rclone, Fluent Bit, a log shipper's S3 output) can point at your Elasticsearch endpoint instead:
the plugin checks the AWS signature, reads the object and indexes every line. No file is stored anywhere.

```bash
aws s3 cp app.ndjson.zst s3://logs/app/app.ndjson.zst --endpoint-url https://<elasticsearch-endpoint>
```

* **Uploads:** `PutObject` and multipart uploads, signed with AWS Signature V4 (including the aws-chunked
  bodies and trailing checksums current AWS SDKs send), path-style.
* **Content:** ndjson, plain text lines, or a `.json` file holding one JSON array; gzip, zstd, lz4 or
  uncompressed, recognized from the content.
* **Answer:** `200` only once every line is indexed. Anything else makes the client retry, and a retry
  never duplicates a line.

> **Community project**, not an official Elastic product. Each zip works with exactly one Elasticsearch
> version. Elastic and Elasticsearch are trademarks of Elasticsearch B.V.; Amazon S3 and AWS are trademarks of
> Amazon.com, Inc. or its affiliates.

```mermaid
flowchart LR
    client["S3 client<br/>(AWS CLI, SDK, rclone,<br/>Fluent Bit, ...)"]
    subgraph es["Elasticsearch"]
        direction LR
        rest["ingest-s3<br/>checks the signature,<br/>one document per line"]
        parts[(".s3-uploads<br/>multipart parts")]
        pipe["logs-s3@default-pipeline<br/>→ your logs-s3@custom"]
        ds[("logs-s3.generic-default")]
    end
    client -- "HTTPS PutObject / UploadPart<br/>AWS4-HMAC-SHA256" --> rest
    rest -. "until completed" .-> parts
    rest --> pipe --> ds
```

Retries are safe: each document's `_id` comes from the bucket, key, ETag and line number. Multipart parts can
reach different nodes, so they wait in a system index until the upload completes; uploads never completed are
deleted after `s3.multipart_expiry` (24 hours).

## Install

Download the zip for your Elasticsearch version from [Releases](../../releases/latest).

* **Self-managed:** `bin/elasticsearch-plugin install file:///path/to/ingest-s3-<version>-es<es>.zip` on every node, then a rolling restart.
* **Elastic Cloud:** Extensions → create a *plugin* extension with the zip, then enable it on the deployment.

## Set up

**1. Let S3 requests reach the plugin.** S3 clients sign requests the AWS way, which no Elasticsearch realm
understands. In the user settings or `elasticsearch.yml`:

```yaml
xpack.security.authc.anonymous.username: s3_anonymous
xpack.security.authc.anonymous.roles: s3_anonymous
xpack.security.authc.anonymous.authz_exception: false
```

`s3_anonymous` is built into the plugin and has **no privileges**: every other API still answers 401. Never
create a role with that name yourself. With anonymous access on, Elasticsearch reads a request's whole body
(up to `http.max_content_length`, 100 MB) before refusing it, so **allow only your senders** (Cloud traffic
filters or a firewall).

**2. Give the plugin a key to write with**, and store its `encoded` value in the keystore as `s3.api_key`
(Cloud: Security → Elasticsearch keystore), then `POST _nodes/reload_secure_settings`:

```
POST _security/api_key
{"name":"ingest-s3","role_descriptors":{"writer":{"indices":[{"names":["logs-*-*","metrics-*-*"],"privileges":["create_doc","auto_configure"]}]}}}
```

The key must be able to write every data stream a line can end up in, including any a pipeline reroutes to,
and should be able to write nothing else: narrow `names` to the streams you use (`logs-s3.*-*` if nothing is
rerouted).
Install the plugin first: Elasticsearch won't start with a keystore entry no plugin knows.

**3. Create access keys for your senders.** Make up an id and a secret:

```bash
echo "AKIA$(openssl rand -hex 8 | tr a-f A-F)"; openssl rand -base64 30
```

```
PUT _cluster/settings
{"persistent":{"s3.access_keys":["web-tier=AKIA0123456789ABCDEF:<secret>"],"s3.buckets":["logs"]}}
```

`web-tier=` is an optional name, recorded as `s3.access_key_name`. Each `PUT` replaces the list; revoke a key by
leaving it out. `s3.buckets` is optional. The secrets are hidden from the settings APIs, but they are in the
cluster state: on every master-eligible node's disk, and in any snapshot that includes the global state. Treat
both like the secrets themselves.

To limit a key to some buckets, list it in `s3.access_key_buckets` by its id; `*` is a wildcard:

```
PUT _cluster/settings
{"persistent":{"s3.access_key_buckets":["AKIA0123456789ABCDEF=logs|app-*"]}}
```

A key with no entry may write to every bucket in `s3.buckets`. Anywhere else a limited key gets `403 AccessDenied`.

**4. Point your senders at it**, path-style, with a read timeout of a few minutes (the answer comes once every
line is indexed):

```ini
# ~/.aws/config
[profile es]
endpoint_url = https://<elasticsearch-endpoint>
s3 =
  addressing_style = path
```

* **AWS CLI and `.txt` files:** add `--no-guess-mime-type` (or `--content-type application/octet-stream`). The CLI
  sends `Content-Type: text/plain` for `.txt`, and Elasticsearch refuses that type on every endpoint (406).
* **rclone:** `--s3-force-path-style --s3-no-check-bucket --s3-no-head` (provider `Other`).
* **Fluent Bit (`s3` output):** leave `compression` unset; compress the file instead. `Content-Encoding: gzip`
  is decoded by Elasticsearch before the plugin sees the body, which breaks the signature.
* **curl:** `curl --aws-sigv4 "aws:amz:us-east-1:s3" --user "$AK:$SK" -H "x-amz-content-sha256: <sha256>" -T app.ndjson https://<elasticsearch-endpoint>/logs/app/app.ndjson`

Not supported: GET, HEAD, LIST, DELETE, creating buckets (nothing is stored), virtual-hosted addressing,
presigned URLs, SigV4a.

Multipart parts can be 64 MiB at most (clients send 5 to 16 MiB unless told otherwise; the AWS CLI picks larger
ones by itself only past 80 GB), and the parts a node is storing at one moment an eighth of its heap together:
past that it answers `503 SlowDown` and the client retries. With a 1 GB heap that is 16 parts of 8 MiB at once.

## Test it

```bash
ES_URL=https://<elasticsearch-endpoint> ACCESS_KEY=AKIA0123456789ABCDEF SECRET_KEY='<secret>' ./scripts/test-s3.sh
```

```esql
FROM logs-* | WHERE event.module == "s3"
| STATS lines = COUNT(*), last_seen = MAX(event.ingested) BY s3.access_key_name, s3.bucket, agent.type
```

| answer | cause |
|---|---|
| 403 `InvalidAccessKeyId` / `SignatureDoesNotMatch` | access key not in `s3.access_keys`, wrong secret, or a proxy changed `Host` without `X-Forwarded-Host` |
| 400 `XAmzContentSHA256Mismatch` | the client sent `Content-Encoding: gzip` |
| 406 `Not Acceptable` | the client sent `Content-Type: text/plain` (AWS CLI with a `.txt` file): add `--no-guess-mime-type` |
| 403 `RequestTimeTooSkewed` | the sender's clock is more than 15 minutes off |
| 404 `NoSuchBucket` | bucket not in `s3.buckets` |
| 403 `AccessDenied` | the access key is limited to other buckets by `s3.access_key_buckets` (or the request is not signed) |
| 503 `SlowDown` | Elasticsearch is busy, too many parts are arriving at once, or the API key can't write the target; the client retries |
| 400 `EntityTooLarge` | a multipart part over 64 MiB: lower the client's part size |
| 400 `MalformedXML` | a `CompleteMultipartUpload` that isn't a list of at most 10,000 closed `<Part>`s, each with a `<PartNumber>` |
| 401 | the anonymous settings are missing |

## Data streams and parsing

Lines land in `logs-s3.generic-default`, with the line in `message`. `s3.target` changes that: `{bucket}` is the
bucket and `{name}` the value of a `name=value` folder in the key, so with `logs-s3.{service}-default` an upload
to `s3://logs/app/service=cart/x.ndjson` goes to `logs-s3.cart-default`. With a placeholder, whoever holds an
access key chooses the name, and so can create any number of data streams, anywhere the API key can write:
set `s3.buckets`, and keep the API key to the plugin's own pattern (`logs-s3.*-*`).

The plugin installs an index template for `logs-s3.*-*` (the `logs` settings and mappings, `s3.*` fields, the
failure store) whose default pipeline calls `global@custom`, `logs@custom`, `logs-s3@custom` and
`logs-<dataset>@custom`, each if it exists. Your parsing goes there:

```
PUT _ingest/pipeline/logs-s3@custom
{"processors":[
  {"json":{"field":"message","add_to_root":true,"if":"ctx.message.startsWith('{')"}},
  {"reroute":{"dataset":"s3.cart","if":"ctx._index == 'logs-s3.generic-default' && ctx.message.contains('cart')"}}
]}
```

**Metrics** go through the same pipeline: parse the line, then reroute it to a `metrics-*` stream, where
Elasticsearch's built-in `metrics` template maps numbers as numbers. Say metrics are uploaded to a bucket named
`metrics`:

```
PUT _ingest/pipeline/logs-s3@custom
{"processors":[
  {"json":{"field":"message","add_to_root":true,"if":"ctx.s3?.bucket == 'metrics'"}},
  {"remove":{"field":"message","if":"ctx.s3?.bucket == 'metrics'"}},
  {"reroute":{"destination":"metrics-s3.generic-default","if":"ctx.s3?.bucket == 'metrics'"}}
]}
```

Do all the shaping before the `reroute`: the built-in `metrics` template runs no pipeline of its own.

Keep the `ctx._index` condition on a reroute: a line rerouted to another `logs-s3.*` stream runs
`logs-s3@custom` again there. Keep the failure store on: a line Elasticsearch refuses for good is otherwise
dropped, and the upload still answers `200`.

## Documents

| field | |
|---|---|
| `message` | the line (or JSON array element) exactly as written |
| `@timestamp`, `event.ingested` | when the object was received; a pipeline can set `@timestamp` from the line |
| `agent.type`, `agent.version` | the sender, from the `User-Agent` (`aws-cli`, `2.17.0`) |
| `event.module` | `s3` |
| `s3.bucket`, `.key`, `.etag`, `.line` | the object, and the line's number in it |
| `s3.format`, `.compression` | `lines` or `json_array`; `gzip`, `zstd`, `lz4` or `none` |
| `s3.partition.*` | the key's `name=value` folders |
| `s3.access_key_name`, `.access_key_id` | who uploaded it |
| `s3.request.*` | the upload: `id`, `received`, `node`, `remote_address`, `user_agent`, `bytes` |

An object that can't be read (corrupt, a line over 16 MiB, past 50 million lines, or decompressing to more than
100 times its uploaded size and more than 64 MiB) keeps the lines before the problem and adds one document with
`error.message`; the upload answers `200` so the client doesn't resend it forever.

## Settings

| setting | default | |
|---|---|---|
| `s3.access_keys` | — | `[name=]ACCESS_KEY_ID:SECRET`; never shown by `GET`, but stored in the cluster state |
| `s3.access_key_buckets` | — | `ACCESS_KEY_ID=bucket[|bucket...]`, `*` as a wildcard: the only buckets that key may write to; a key not listed is not limited |
| `s3.buckets` | any | accepted bucket names |
| `s3.trusted_proxies` | — | IP addresses or CIDR blocks of the proxies whose `X-Forwarded-For` is believed; empty: the header is ignored |
| `s3.target` | `logs-s3.generic-default` | data stream; `{bucket}` and `{<key partition>}` placeholders |
| `s3.templates.enabled` | `true` | `false`: manage the `logs-s3.*-*` template yourself |
| `s3.metadata` | `full` | `minimal`: only `s3.bucket`, `.key`, `.line`, `.access_key_name`, `agent.*`, `event.module`; 25–38% faster |
| `s3.retry_delay` | `10s` | how long a 503/500, or a wrong signature for a known key, is held back (at most 1,000 answers at a time, and an eighth of the heap in request bodies; the rest are answered at once) |
| `s3.multipart_expiry` | `24h` | uploads neither completed nor aborted are deleted after this |
| `s3.api_key` | — | keystore; the identity lines are written with |

All but the keystore entry are cluster settings: change one at any time, no restart.

## Security

* **Who can upload.** Every request must carry a valid SigV4 signature from a key in `s3.access_keys`; nothing
  else of Elasticsearch is opened by the anonymous settings (see *Set up* 1), but allow only your senders' addresses.
* **Where a key can write.** `s3.buckets` names the buckets that exist, and `s3.access_key_buckets` limits a key
  to some of them. The limit is checked once the signature is verified, on every operation (`PutObject` and each
  step of a multipart upload), and a limited key gets `403 AccessDenied` for any other bucket, listed in
  `s3.buckets` or not. With a `{bucket}` or partition placeholder in `s3.target`, the bucket and key choose the
  data stream: give each sender its own key and buckets.
* **Where the secrets are.** `s3.access_keys` holds the secrets themselves (SigV4 needs them), so it is the one
  setting the settings APIs never return (`GET _cluster/settings`, `GET _nodes/settings`): keep your own record
  of what you set, a `PUT` replaces the whole list. It is still in the cluster state, on disk and in snapshots
  of the global state. `s3.access_key_buckets` and `s3.trusted_proxies` hold no secret and can be read back;
  no error message quotes an entry of any of them. `s3.api_key` lives in the keystore.
* **Whose address is recorded.** `s3.request.remote_address` is the address the connection came from.
  `X-Forwarded-For` is only believed when that address is in `s3.trusted_proxies`: then the right-most entry of
  the header that is not itself a trusted proxy is recorded, the one your outermost proxy saw. Anything a client
  writes into the header itself is never recorded.

### Upgrading from 0.7.3

* `X-Forwarded-For` is now ignored unless `s3.trusted_proxies` is set. Until 0.7.3 its last entry was recorded
  as `s3.request.remote_address`, whoever sent it. Behind a proxy or load balancer (Elastic Cloud included) the
  field now holds the proxy's address until you list the proxy:
  `PUT _cluster/settings {"persistent":{"s3.trusted_proxies":["10.0.0.0/8"]}}`, with the addresses your proxies
  connect from (the ones `s3.request.remote_address` shows after the upgrade). Nothing else depends on the header.
* `s3.access_key_buckets` is new and empty: existing keys keep writing to every bucket in `s3.buckets`.

## Performance

200,000 JSON log lines (160 bytes each) as 40 objects or requests of 5,000 lines, one Elasticsearch 9.5.4 node
(4 GB heap, 8 cores), median of 5 runs ([`scripts/benchmark.sh`](scripts/benchmark.sh)):

| path | sent | 1 at a time | 8 parallel |
|---|---|---|---|
| plugin, `zstd`, `s3.metadata: minimal` | 5.6 MB | 32,900 lines/s | 140,700 |
| plugin, `zstd` | 5.6 MB | 25,300 | 112,600 |
| `_bulk`, gzip, the same documents | 11.3 MB | 27,000 | 125,700 |

With the same documents the plugin is 85–94% as fast as `_bulk`, and sends half the bytes.

## Build

```bash
./build-plugin.sh                     # Elasticsearch 9.5.4 -> dist/ (Docker only; runs the tests)
ES_VERSION=9.5.5 ./build-plugin.sh
```

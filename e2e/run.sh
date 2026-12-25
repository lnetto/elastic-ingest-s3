#!/usr/bin/env bash
# End-to-end test: the plugin in a real Elasticsearch, for every supported version, with real S3 clients.
#   e2e/run.sh                 every release from minEsVersion on, with the published zips
#   e2e/run.sh 9.5.4 9.6.0     those versions
#   e2e/run.sh --local 9.6.0   one version, built from this checkout
# Sets Elasticsearch up as the README's "Set up" says (anonymous settings, an API key in the keystore,
# access keys and buckets), uploads with scripts/test-s3.sh (curl), the AWS CLI (current and 2.17.0) and
# rclone, then checks the indexed documents line by line. Needs Docker, jq, curl >= 7.75, zstd and gh.
ZIP_PREFIX=ingest-s3
source "$(dirname "$0")/lib.sh"

# the sender's access key (made up, as README "Set up" 3 says); a second one, unnamed
S3_AK=AKIAE2E0000000000001
S3_SK=$(openssl rand -base64 30)
S3_AK2=AKIAE2E0000000000002
S3_SK2=$(openssl rand -base64 30)
E2E_DATA="$WORK/data"
export S3_AK S3_SK E2E_DATA
AWS_CLI_IMAGE=${AWS_CLI_IMAGE:-amazon/aws-cli:latest}
AWS_CLI_OLD_IMAGE=${AWS_CLI_OLD_IMAGE:-amazon/aws-cli:2.17.0}
RCLONE_IMAGE=${RCLONE_IMAGE:-rclone/rclone:latest}
export AWS_CLI_IMAGE AWS_CLI_OLD_IMAGE RCLONE_IMAGE
PART=$((5 * 1024 * 1024))   # multipart_chunksize 5MB in the AWS CLI is 5 MiB; rclone's 5M too
BIG_LINES=60000             # 60,000 lines of 218 bytes: 13.1 MB, three 5 MiB parts
STREAMS='logs-s3.*,metrics-s3.*'
# compose.yml needs ES_IMAGE even to tear down: lib.sh's first "compose down" runs before any image is built
export ES_IMAGE=${ES_IMAGE:-none}

# --- test objects and clients ------------------------------------------------------------------

backends_up() {  # the plugin needs no backend: write the test objects (once per run) and pull the clients
  rm -rf "$E2E_DATA" && mkdir -p "$E2E_DATA"
  local d=$E2E_DATA
  cat >"$d/aws-config" <<'INI'
[default]
region = us-east-1
endpoint_url = http://es:9200
s3 =
  addressing_style = path
  multipart_threshold = 5MB
  multipart_chunksize = 5MB
INI
  printf '%s\n' '{"@timestamp":"2026-01-01T00:00:00Z","message":"first","n":1}' \
    '{"message":"second, with \"quotes\" and ünïcödé"}' 'third: plain text, not JSON' >"$d/small.ndjson"
  printf '%s\n' '{"v":"changed 1"}' '{"v":"changed 2"}' '{"v":"changed 3"}' >"$d/small-changed.ndjson"
  printf 'plain one\r\nplain two\r\n\r\nplain four\r\n' >"$d/crlf.txt"        # CRLF, line 3 blank
  cp "$d/crlf.txt" "$d/crlf.log"
  printf '%s\n' '{"c":"gzip 1"}' '{"c":"gzip 2"}' '{"c":"gzip 3"}' '{"c":"gzip 4"}' | gzip -9 >"$d/lines.ndjson.gz"
  printf '%s\n' '{"c":"zstd 1"}' '{"c":"zstd 2"}' '{"c":"zstd 3"}' '{"c":"zstd 4"}' '{"c":"zstd 5"}' | zstd -q -19 >"$d/lines.ndjson.zst"
  printf '%s\n' '{"c":"lz4 1"}' '{"c":"lz4 2"}' >"$d/lz4-src.ndjson"     # compressed with Elasticsearch's own lz4-java, in test_version
  # one JSON array, spacing inside elements kept: "exactly as written"
  printf '[ {"a": 1, "b": [1, 2]},\n  {"msg": "comma, bracket ] inside"} ,{"c":3} ]\n' >"$d/array.json"
  printf '%s\n' '{"p":1}' '{"p":2}' >"$d/part.ndjson"
  printf '%s\n' '{"user":"ann","action":"cart checkout"}' '{"user":"bob","action":"login"}' 'plain text line' >"$d/pipeline.ndjson"
  printf '%s\n' '{"host":{"name":"h1"},"cpu":{"pct":0.25}}' '{"host":{"name":"h2"},"cpu":{"pct":0.75}}' >"$d/metrics.ndjson"
  printf '%s\n' '{"m":1}' '{"m":2}' >"$d/minimal.ndjson"
  printf '%s\n' '{"r":"rclone 1"}' '{"r":"rclone 2"}' '{"r":"rclone 3"}' '{"r":"rclone 4"}' >"$d/rclone.ndjson"
  # every line 220 bytes with its own number, so content, numbering and part boundaries can all be checked
  awk -v n="$BIG_LINES" 'BEGIN { pad = sprintf("%194s", ""); gsub(/ /, "x", pad);
      for (i = 1; i <= n; i++) printf "{\"seq\":%06d,\"pad\":\"%s\"}\n", i, pad }' >"$d/big.ndjson"
  # a gzip cut in half: the lines before the cut, then one error document
  seq 1 20000 | sed 's/.*/{"t":&,"pad":"truncated gzip line"}/' | gzip -1 >"$d/full.gz"
  head -c $(( $(stat -c %s "$d/full.gz") / 2 )) "$d/full.gz" >"$d/truncated.ndjson.gz" && rm "$d/full.gz"
  chmod -R a+rX "$d"
  local img
  for img in "$AWS_CLI_IMAGE" "$AWS_CLI_OLD_IMAGE" "$RCLONE_IMAGE"; do
    docker image inspect "$img" >/dev/null 2>&1 || docker pull -q "$img" >/dev/null
  done
  AWS_VERSION=$(docker run --rm "$AWS_CLI_IMAGE" --version | sed -n 's|^aws-cli/\([^ ]*\).*|\1|p')
  AWS_OLD_VERSION=$(docker run --rm "$AWS_CLI_OLD_IMAGE" --version | sed -n 's|^aws-cli/\([^ ]*\).*|\1|p')
  RCLONE_VERSION=$(docker run --rm "$RCLONE_IMAGE" version | sed -n '1s/^rclone //p')
  log "clients: aws-cli $AWS_VERSION, aws-cli $AWS_OLD_VERSION, rclone $RCLONE_VERSION"
}

client() {  # client <service> <args...>: run an S3 client container next to es; prints its output, keeps its exit status
  compose --progress quiet run --rm -T "$@" 2>&1
}
aws_cli() { client aws "$@"; }
s3put() {  # s3put <access key> <secret> <file> <bucket/key> [<curl args>...]: a curl --aws-sigv4 PutObject; prints the HTTP status
  curl -s -o "$WORK/s3put.body" -w '%{http_code}' --aws-sigv4 "aws:amz:us-east-1:s3" --user "$1:$2" \
    -H "x-amz-content-sha256: $(sha256sum "$3" | cut -d' ' -f1)" "${@:5}" -T "$3" "$ES_URL/$4"
}
md5() { md5sum "$1" | cut -c1-32; }
mp_etag() {  # mp_etag <file> <part size>: S3's multipart ETag, md5 of the parts' md5s, -<parts>
  local d; d=$(mktemp -d -p "$WORK")
  split -b "$2" -d -a 4 "$1" "$d/p"
  echo "$(for p in "$d"/p*; do md5 "$p"; done | xxd -r -p | md5sum | cut -c1-32)-$(find "$d" -type f | wc -l)"
  rm -rf "$d"
}

# --- reading what was indexed ------------------------------------------------------------------

key_q() { jq -nc --arg k "$1" '{term: {"s3.key": $k}}'; }
count() {  # count <indices> <query>: matching documents, after a refresh
  es POST "/$1/_refresh?ignore_unavailable=true" >/dev/null
  es POST "/$1/_count?ignore_unavailable=true" "{\"query\":$2}" | jq -r '.count // "error: \(.error.type // .)"'
}
wait_count() {  # wait_count <want> <indices> <query>: polls (refresh + count) until <want>, 30s at most; prints the last count
  local i n
  for i in $(seq 1 30); do
    n=$(count "$2" "$3"); [ "$n" = "$1" ] && break; sleep 1
  done
  echo "$n"
}
key_count() { wait_count "$1" "$STREAMS" "$(key_q "$2")"; }   # key_count <want> <s3.key>
docs() {  # docs <s3.key>: that object's documents, by line, each with _index
  es POST "/$STREAMS/_search?ignore_unavailable=true" \
    "{\"size\":100,\"query\":$(key_q "$1"),\"sort\":[{\"s3.line\":\"asc\"}]}" \
    | jq -c '[.hits.hits[] | ._source + {_index: ._index}]'
}
setting() {  # setting <name> <json value or null>: a persistent cluster setting; prints acknowledged
  es PUT /_cluster/settings "{\"persistent\":{\"$1\":$2}}" | jq -r '.acknowledged // .'
}
readme_block() {  # readme_block <n> <line>: the body of the README's <n>th code block that starts with <line>
  awk -v want="$2" -v n="$1" '$0 == want { i++; if (i == n) { on = 1; next } } on && /^```/ { exit } on' "$REPO_DIR/README.md"
}

# --- the tests ---------------------------------------------------------------------------------

test_version() {
  if ! es_up; then
    check "Elasticsearch starts with the plugin" "started" \
      "$(compose logs es 2>&1 | grep -o '"error.message":"[^"]*"' | head -1)"
    return 0
  fi
  local r d k n
  check "plugin installed" "$ZIP_PREFIX" "$(es GET '/_cat/plugins?h=component' | sort -u | grep -x "$ZIP_PREFIX" || true)"
  # README: with the anonymous settings, every other API still answers 401
  check "anonymous: GET / is 401" "401" "$(curl -s -o /dev/null -w '%{http_code}' "$ES_URL/")"
  check "anonymous: GET /_cat/indices is 401" "401" "$(curl -s -o /dev/null -w '%{http_code}' "$ES_URL/_cat/indices")"
  local i; for i in $(seq 1 30); do
    [ "$(es GET /_index_template/logs-s3@template | jq -r '.index_templates[0].name // empty')" = logs-s3@template ] && break; sleep 1
  done
  check "index template logs-s3@template installed" "logs-s3@template" "$(es GET /_index_template/logs-s3@template | jq -r '.index_templates[0].name // .')"
  check "pipeline logs-s3@default-pipeline installed" "1" "$(es GET /_ingest/pipeline/logs-s3@default-pipeline | jq -r 'length')"

  # README "Set up" 2: the API key the plugin writes with, from the README's own request, into the keystore
  local key_body encoded
  key_body=$(readme_block 1 'POST _security/api_key')
  encoded=$(es POST /_security/api_key "$key_body" | jq -r '.encoded // empty')
  check "API key created from the README's request" "~^.{20,}$" "$encoded"
  printf '%s' "$encoded" | compose exec -T es bin/elasticsearch-keystore add -x -f s3.api_key >/dev/null 2>&1
  check "s3.api_key in the keystore" "s3.api_key" "$(compose exec -T es bin/elasticsearch-keystore list 2>&1 | grep -x s3.api_key || true)"
  r=$(es POST /_nodes/reload_secure_settings)
  check "reload_secure_settings" "1/0" "$(jq -r '"\(._nodes.successful)/\(._nodes.failed)"' <<<"$r")"
  local since; since=$(date -u +%FT%TZ)   # the plugin warns about the missing key until here

  # README "Set up" 3: access keys (one named, one not) and buckets
  check "set s3.access_keys and s3.buckets" "true" "$(es PUT /_cluster/settings "$(jq -nc --arg a "web-tier=$S3_AK:$S3_SK" --arg b "$S3_AK2:$S3_SK2" \
    '{persistent: {"s3.access_keys": [$a, $b], "s3.buckets": ["logs", "metrics"]}}')" | jq -r '.acknowledged // .')"
  r=$(es GET '/_cluster/settings?include_defaults=false&flat_settings=true')
  check "GET _cluster/settings never shows the secrets" "0" "$(grep -cF -e "$S3_SK" -e "$S3_SK2" <<<"$r" || true)"
  check "GET _nodes/settings never shows the secrets" "0" "$(es GET '/_nodes/settings?flat_settings=true' | grep -cF -e "$S3_SK" -e "$S3_SK2" || true)"
  check "GET _cluster/state/metadata never shows the secrets" "0" "$(es GET '/_cluster/state/metadata?flat_settings=true' | grep -cF -e "$S3_SK" -e "$S3_SK2" || true)"
  check "s3.buckets readable" '["logs","metrics"]' "$(jq -c '.persistent["s3.buckets"]' <<<"$r")"

  # --- scripts/test-s3.sh, unchanged (curl --aws-sigv4) ---
  local out rc
  out=$(cd "$E2E_DATA" && ES_URL=$ES_URL ACCESS_KEY=$S3_AK SECRET_KEY=$S3_SK "$REPO_DIR/scripts/test-s3.sh" 2>&1); rc=$?
  printf '%s\n' "$out" | sed 's/^/    test-s3.sh: /'
  check "test-s3.sh exits 0" "0" "$rc"
  check "test-s3.sh: 5 ok lines" "5" "$(grep -c '^ok ' <<<"$out" || true)"
  check "test-s3.sh: 5 documents under test-s3/" "5" "$(wait_count 5 "$STREAMS" '{"prefix":{"s3.key":"test-s3/"}}')"
  r=$(es POST "/$STREAMS/_search" '{"size":10,"query":{"prefix":{"s3.key":"test-s3/"}}}')
  check "test-s3.sh: agent.type curl" "curl" "$(jq -r '[.hits.hits[]._source.agent.type] | unique | join(",")' <<<"$r")"
  check "test-s3.sh: formats" "json_array,lines" "$(jq -r '[.hits.hits[]._source.s3.format] | unique | join(",")' <<<"$r")"
  check "test-s3.sh: compressions" "gzip,none" "$(jq -r '[.hits.hits[]._source.s3.compression] | unique | join(",")' <<<"$r")"

  # --- AWS CLI: PutObject, every field of the README's Documents table ---
  out=$(aws_cli s3 cp /data/small.ndjson s3://logs/cli/small.ndjson); rc=$?
  check "aws s3 cp small (PutObject)" "0" "$rc$( [ $rc = 0 ] || echo " $out")"
  check "small: 3 documents" "3" "$(key_count 3 cli/small.ndjson)"
  d=$(docs cli/small.ndjson)
  check "small: message is each line exactly" "$(jq -Rsc 'split("\n") | map(select(. != ""))' "$E2E_DATA/small.ndjson")" "$(jq -c 'map(.message)' <<<"$d")"
  check "small: s3.line" "[1,2,3]" "$(jq -c 'map(.s3.line)' <<<"$d")"
  check "small: data stream" ".ds-logs-s3.generic-default-" "$(jq -r '.[0]._index' <<<"$d" | grep -o '^\.ds-logs-s3\.generic-default-')"
  check "small: s3.bucket" "logs" "$(jq -r '.[0].s3.bucket' <<<"$d")"
  check "small: s3.key" "cli/small.ndjson" "$(jq -r '.[0].s3.key' <<<"$d")"
  check "small: s3.etag is the object's MD5" "$(md5 "$E2E_DATA/small.ndjson")" "$(jq -r '.[0].s3.etag' <<<"$d")"
  check "small: s3.format" "lines" "$(jq -r '.[0].s3.format' <<<"$d")"
  check "small: s3.compression" "none" "$(jq -r '.[0].s3.compression' <<<"$d")"
  check "small: s3.access_key_name" "web-tier" "$(jq -r '.[0].s3.access_key_name' <<<"$d")"
  check "small: s3.access_key_id" "$S3_AK" "$(jq -r '.[0].s3.access_key_id' <<<"$d")"
  check "small: no s3.partition" "null" "$(jq -c '.[0].s3.partition' <<<"$d")"
  check "small: agent.type" "aws-cli" "$(jq -r '.[0].agent.type' <<<"$d")"
  check "small: agent.version" "$AWS_VERSION" "$(jq -r '.[0].agent.version' <<<"$d")"
  check "small: event.module" "s3" "$(jq -r '.[0].event.module' <<<"$d")"
  check "small: event.ingested set" "~^20[0-9]{2}-" "$(jq -r '.[0].event.ingested' <<<"$d")"
  check "small: @timestamp is when received, not the line's" "~^20[0-9]{2}-" "$(jq -r '.[0]["@timestamp"] | select(startswith("2026-01-01T00:00:00") | not)' <<<"$d")"
  check "small: s3.request.bytes" "$(stat -c %s "$E2E_DATA/small.ndjson")" "$(jq -r '.[0].s3.request.bytes' <<<"$d")"
  check "small: s3.request.user_agent" "~^aws-cli/$AWS_VERSION " "$(jq -r '.[0].s3.request.user_agent' <<<"$d")"
  check "small: s3.request.{id,received,node,remote_address}" "4" "$(jq -r '.[0].s3.request | [.id, .received, .node, .remote_address] | map(select(. != null and . != "")) | length' <<<"$d")"
  check "small: one request id for the object" "1" "$(jq -r 'map(.s3.request.id) | unique | length' <<<"$d")"

  # retries: the same object again, by the same and another client, adds nothing; a changed one is new lines
  out=$(aws_cli s3 cp /data/small.ndjson s3://logs/cli/small.ndjson); rc=$?
  check "re-upload small (aws)" "0" "$rc"
  check "re-upload small: still 3 documents" "3" "$(key_count 3 cli/small.ndjson)"
  check "re-upload small (curl): 200" "200" "$(s3put "$S3_AK" "$S3_SK" "$E2E_DATA/small.ndjson" logs/cli/small.ndjson)"
  check "re-upload small (curl): still 3 documents" "3" "$(key_count 3 cli/small.ndjson)"
  out=$(aws_cli s3 cp /data/small-changed.ndjson s3://logs/cli/small.ndjson); rc=$?
  check "changed object, same key: 3 more documents" "6" "$(key_count 6 cli/small.ndjson)"

  # the other access key, unnamed; and the README's example client version
  check "second (unnamed) access key: 200" "200" "$(s3put "$S3_AK2" "$S3_SK2" "$E2E_DATA/part.ndjson" logs/cli/key2.ndjson)"
  check "second key: 2 documents" "2" "$(key_count 2 cli/key2.ndjson)"
  d=$(docs cli/key2.ndjson)
  check "second key: unnamed, so s3.access_key_name is the id" "$S3_AK2/$S3_AK2" "$(jq -r '.[0].s3 | "\(.access_key_id)/\(.access_key_name)"' <<<"$d")"
  out=$(client aws-old s3 cp /data/small.ndjson s3://logs/cli/old-cli.ndjson); rc=$?
  check "aws-cli $AWS_OLD_VERSION PutObject" "0" "$rc$( [ $rc = 0 ] || echo " $out")"
  check "aws-cli $AWS_OLD_VERSION: 3 documents" "3" "$(key_count 3 cli/old-cli.ndjson)"
  check "aws-cli $AWS_OLD_VERSION: agent" "aws-cli/$AWS_OLD_VERSION" "$(docs cli/old-cli.ndjson | jq -r '.[0].agent | "\(.type)/\(.version)"')"

  # --- multipart: 13.2 MB in three 5 MiB parts ---
  local big=$E2E_DATA/big.ndjson big_etag; big_etag=$(mp_etag "$big" $PART)
  out=$(aws_cli s3 cp /data/big.ndjson s3://logs/cli/big.ndjson); rc=$?
  check "aws s3 cp big (multipart)" "0" "$rc$( [ $rc = 0 ] || tail -5 <<<"$out")"
  big_checks() {  # big_checks <client> <key> <etag>
    local c=$1 k=$2 e=$3 r len
    len=$(( $(head -1 "$big" | wc -c) - 1 ))
    check "$c big: $BIG_LINES documents" "$BIG_LINES" "$(key_count "$BIG_LINES" "$k")"
    # every line whole, numbered right, full length: its "seq" is its s3.line
    r=$(esql "FROM logs-s3.generic-default | WHERE s3.key == \"$k\"
      | EVAL seq = TO_INTEGER(SUBSTRING(message, 8, 6)), len = LENGTH(message)
      | STATS n = COUNT(*), bad = COUNT(CASE(seq != s3.line OR len != $len, 1, null)), lo = MIN(s3.line), hi = MAX(s3.line), sum = SUM(s3.line)")
    check "$c big: every line intact and numbered (n/bad/min/max/sum)" "$BIG_LINES/0/1/$BIG_LINES/$((BIG_LINES * (BIG_LINES + 1) / 2))" \
      "$(jq -r 'if .error then "error: \(.error.reason)" else (.values[0] | map(tostring) | join("/")) end' <<<"$r")"
    r=$(es POST "/logs-s3.generic-default/_search" "{\"size\":1,\"query\":$(key_q "$k")}")
    check "$c big: s3.etag is the multipart ETag of 5 MiB parts" "$e" "$(jq -r '.hits.hits[0]._source.s3.etag' <<<"$r")"
    check "$c big: s3.request.bytes" "$(stat -c %s "$big")" "$(jq -r '.hits.hits[0]._source.s3.request.bytes' <<<"$r")"
    local b ln want got
    for b in 1 2; do  # the lines across each part boundary
      ln=$(( $(head -c $((b * PART)) "$big" | wc -l) + 1 ))
      want=$(sed -n "${ln}p" "$big")
      got=$(es POST "/logs-s3.generic-default/_search" "{\"query\":{\"bool\":{\"filter\":[$(key_q "$k"),{\"term\":{\"s3.line\":$ln}}]}}}" \
        | jq -r '.hits.hits[0]._source.message')
      check "$c big: line $ln across part boundary $b" "$want" "$got"
    done
  }
  big_checks aws cli/big.ndjson "$big_etag"
  out=$(aws_cli s3 cp /data/big.ndjson s3://logs/cli/big.ndjson); rc=$?
  check "re-upload big (multipart)" "0" "$rc"
  check "re-upload big: still $BIG_LINES documents" "$BIG_LINES" "$(key_count "$BIG_LINES" cli/big.ndjson)"

  # an aborted multipart upload indexes nothing
  r=$(aws_cli s3api create-multipart-upload --bucket logs --key cli/aborted.ndjson); rc=$?
  local upload_id; upload_id=$(jq -r '.UploadId // empty' <<<"$r" 2>/dev/null)
  check "create-multipart-upload" "~^.{8,}$" "$upload_id$( [ $rc = 0 ] || echo " $r")"
  r=$(aws_cli s3api upload-part --bucket logs --key cli/aborted.ndjson --upload-id "$upload_id" --part-number 1 --body /data/part.ndjson); rc=$?
  check "upload-part" "0" "$rc$( [ $rc = 0 ] || echo " $r")"
  r=$(aws_cli s3api abort-multipart-upload --bucket logs --key cli/aborted.ndjson --upload-id "$upload_id"); rc=$?
  check "abort-multipart-upload" "0" "$rc$( [ $rc = 0 ] || echo " $r")"
  r=$(aws_cli s3api complete-multipart-upload --bucket logs --key cli/aborted.ndjson --upload-id "$upload_id" \
    --multipart-upload '{"Parts":[{"PartNumber":1,"ETag":"'"$(md5 "$E2E_DATA/part.ndjson")"'"}]}')
  check "complete after abort: NoSuchUpload" "~NoSuchUpload" "$r"
  check "aborted upload: 0 documents" "0" "$(count "$STREAMS" "$(key_q cli/aborted.ndjson)")"

  # --- content: compression and formats ---
  for k in lines.ndjson.gz:gzip:4 lines.ndjson.zst:zstd:5; do
    IFS=: read -r f comp n <<<"$k"
    out=$(aws_cli s3 cp "/data/$f" "s3://logs/cli/$f"); rc=$?
    check "$comp: upload" "0" "$rc$( [ $rc = 0 ] || echo " $out")"
    check "$comp: $n documents" "$n" "$(key_count "$n" "cli/$f")"
    d=$(docs "cli/$f")
    check "$comp: s3.compression" "$comp" "$(jq -r 'map(.s3.compression) | unique | join(",")' <<<"$d")"
    check "$comp: messages decompressed" "$(jq -nc --arg c "$comp" "[range(1; $n + 1) | \"{\\\"c\\\":\\\"\\(\$c) \\(.)\\\"}\"]")" "$(jq -c 'map(.message)' <<<"$d")"
  done
  # lz4 frame, made with the lz4-java Elasticsearch itself ships
  compose exec -T es sh -c 'cat > /tmp/Lz4.java' <<'JAVA'
import net.jpountz.lz4.LZ4FrameOutputStream;
public class Lz4 { public static void main(String[] a) throws Exception {
  try (var out = new LZ4FrameOutputStream(System.out)) { System.in.transferTo(out); } } }
JAVA
  compose exec -T es sh -c 'jdk/bin/java -cp "$(ls lib/lz4-java-*.jar)" /tmp/Lz4.java' <"$E2E_DATA/lz4-src.ndjson" >"$WORK/lines.ndjson.lz4" 2>/dev/null
  check "lz4: frame magic" "04224d18" "$(head -c 4 "$WORK/lines.ndjson.lz4" | xxd -p)"
  check "lz4: upload (curl)" "200" "$(s3put "$S3_AK" "$S3_SK" "$WORK/lines.ndjson.lz4" logs/cli/lines.ndjson.lz4)"
  check "lz4: 2 documents" "2" "$(key_count 2 cli/lines.ndjson.lz4)"
  d=$(docs cli/lines.ndjson.lz4)
  check "lz4: s3.compression" "lz4" "$(jq -r 'map(.s3.compression) | unique | join(",")' <<<"$d")"
  check "lz4: messages" '["{\"c\":\"lz4 1\"}","{\"c\":\"lz4 2\"}"]' "$(jq -c 'map(.message)' <<<"$d")"

  out=$(aws_cli s3 cp /data/array.json s3://logs/cli/array.json); rc=$?
  check "JSON array: upload" "0" "$rc"
  check "JSON array: 3 documents" "3" "$(key_count 3 cli/array.json)"
  d=$(docs cli/array.json)
  check "JSON array: s3.format" "json_array" "$(jq -r 'map(.s3.format) | unique | join(",")' <<<"$d")"
  check "JSON array: elements exactly as written" '["{\"a\": 1, \"b\": [1, 2]}","{\"msg\": \"comma, bracket ] inside\"}","{\"c\":3}"]' "$(jq -c 'map(.message)' <<<"$d")"
  check "JSON array: s3.line is the element number" "[1,2,3]" "$(jq -c 'map(.s3.line)' <<<"$d")"

  # plain text: the same CRLF file, with a blank line, as .log (no Content-Type from the CLI) and as .txt
  # (the CLI guesses Content-Type: text/plain from the file name)
  out=$(aws_cli s3 cp /data/crlf.log s3://logs/cli/crlf.log); rc=$?
  check "plain text .log: upload" "0" "$rc$( [ $rc = 0 ] || echo " $out")"
  check "plain text .log, CRLF, a blank line: 3 documents" "3" "$(key_count 3 cli/crlf.log)"
  d=$(docs cli/crlf.log)
  check "plain text .log: messages without CR" '["plain one","plain two","plain four"]' "$(jq -c 'map(.message)' <<<"$d")"
  check "plain text .log: s3.line counts the blank line" "[1,2,4]" "$(jq -c 'map(.s3.line)' <<<"$d")"
  # Elasticsearch refuses Content-Type: text/plain before any handler sees the request (a browser-safelisted
  # type, CSRF protection), so the CLI must not guess it from .txt: the README says to use --no-guess-mime-type
  out=$(aws_cli s3 cp /data/crlf.txt s3://logs/cli/crlf.txt); rc=$?
  check "plain text .txt, CLI guessing text/plain: refused 406, as the README says" "~406" "$out"
  out=$(aws_cli s3 cp --no-guess-mime-type /data/crlf.txt s3://logs/cli/crlf.txt); rc=$?
  check "plain text .txt with --no-guess-mime-type: upload" "0" "$rc$( [ $rc = 0 ] || echo " $out")"
  check "plain text .txt: 3 documents" "3" "$(key_count 3 cli/crlf.txt)"
  check "curl, Content-Type: text/plain: 406 from Elasticsearch" "406" "$(curl -s -o "$WORK/s3put.body" -w '%{http_code}' --aws-sigv4 "aws:amz:us-east-1:s3" \
    --user "$S3_AK:$S3_SK" -H "x-amz-content-sha256: $(sha256sum "$E2E_DATA/crlf.txt" | cut -d' ' -f1)" -H 'Content-Type: text/plain' \
    -T "$E2E_DATA/crlf.txt" "$ES_URL/logs/cli/crlf-curl.txt")"

  # an object that can't be read: the lines before the problem, one error document, and 200
  out=$(aws_cli s3 cp /data/truncated.ndjson.gz s3://logs/cli/truncated.ndjson.gz); rc=$?
  check "truncated gzip: answered 200" "0" "$rc$( [ $rc = 0 ] || echo " $out")"
  check "truncated gzip: one error document" "1" "$(wait_count 1 "$STREAMS" "{\"bool\":{\"filter\":[$(key_q cli/truncated.ndjson.gz),{\"exists\":{\"field\":\"error.message\"}}]}}")"
  n=$(count "$STREAMS" "{\"bool\":{\"filter\":[$(key_q cli/truncated.ndjson.gz)],\"must_not\":[{\"exists\":{\"field\":\"error.message\"}}]}}")
  check "truncated gzip: some lines kept (of 20000)" "~^[1-9][0-9]*$" "$( [ "$n" -lt 20000 ] 2>/dev/null && echo "$n" || echo "$n (want < 20000)")"

  # --- refusals ---
  r=$(client -e AWS_SECRET_ACCESS_KEY=wrong-secret aws s3api put-object --bucket logs --key cli/bad-secret.ndjson --body /data/small.ndjson); rc=$?
  check "aws, wrong secret: SignatureDoesNotMatch" "~SignatureDoesNotMatch" "$rc $r"
  check "curl, wrong secret: 403" "403" "$(s3put "$S3_AK" wrong-secret "$E2E_DATA/small.ndjson" logs/cli/bad-secret.ndjson)"
  check "wrong secret: 0 documents" "0" "$(count "$STREAMS" "$(key_q cli/bad-secret.ndjson)")"
  r=$(aws_cli s3api put-object --bucket other --key cli/x.ndjson --body /data/small.ndjson); rc=$?
  check "aws, bucket not in s3.buckets: NoSuchBucket" "~NoSuchBucket" "$rc $r"
  check "curl, bucket not in s3.buckets: 404" "404" "$(s3put "$S3_AK" "$S3_SK" "$E2E_DATA/small.ndjson" other/cli/x.ndjson)"
  check "curl, bucket not in s3.buckets: NoSuchBucket" "~<Code>NoSuchBucket</Code>" "$(cat "$WORK/s3put.body")"
  check "unknown bucket: 0 documents" "0" "$(count "$STREAMS" "$(key_q cli/x.ndjson)")"
  check "unsigned PUT refused" "~^4" "$(curl -s -o /dev/null -w '%{http_code}' -T "$E2E_DATA/small.ndjson" "$ES_URL/logs/cli/unsigned.ndjson")"

  # --- s3.access_key_buckets: the second key limited to the bucket metrics ---
  check "set s3.access_key_buckets" "true" "$(setting s3.access_key_buckets "[\"$S3_AK2=metrics\"]")"
  check "s3.access_key_buckets readable" "[\"$S3_AK2=metrics\"]" \
    "$(es GET '/_cluster/settings?flat_settings=true' | jq -c '.persistent["s3.access_key_buckets"]')"
  check "limited key, another bucket: 403" "403" "$(s3put "$S3_AK2" "$S3_SK2" "$E2E_DATA/part.ndjson" logs/cli/scoped-denied.ndjson)"
  check "limited key, another bucket: AccessDenied" "~<Code>AccessDenied</Code>" "$(cat "$WORK/s3put.body")"
  check "limited key, a bucket not in s3.buckets: 403 too" "403" "$(s3put "$S3_AK2" "$S3_SK2" "$E2E_DATA/part.ndjson" other/cli/scoped-denied.ndjson)"
  r=$(client -e AWS_ACCESS_KEY_ID="$S3_AK2" -e AWS_SECRET_ACCESS_KEY="$S3_SK2" aws s3api create-multipart-upload --bucket logs --key cli/scoped-denied.ndjson); rc=$?
  check "limited key, create-multipart-upload in another bucket: AccessDenied" "~AccessDenied" "$rc $r"
  # without the secret the answer is the same as for any key: the limit is no hint about a key
  s3put "$S3_AK2" wrong-secret "$E2E_DATA/part.ndjson" logs/cli/scoped-denied.ndjson >/dev/null
  check "limited key, wrong secret, another bucket: SignatureDoesNotMatch" "~<Code>SignatureDoesNotMatch</Code>" "$(cat "$WORK/s3put.body")"
  check "limited key, another bucket: 0 documents" "0" "$(count "$STREAMS" "$(key_q cli/scoped-denied.ndjson)")"
  check "limited key, its own bucket: 200" "200" "$(s3put "$S3_AK2" "$S3_SK2" "$E2E_DATA/part.ndjson" metrics/scoped/own.ndjson)"
  check "limited key, its own bucket: 2 documents" "2" "$(key_count 2 scoped/own.ndjson)"
  check "a key that is not limited: still 200" "200" "$(s3put "$S3_AK" "$S3_SK" "$E2E_DATA/part.ndjson" logs/cli/unscoped.ndjson)"
  check "reset s3.access_key_buckets" "true" "$(setting s3.access_key_buckets null)"
  check "limit lifted: 200" "200" "$(s3put "$S3_AK2" "$S3_SK2" "$E2E_DATA/part.ndjson" logs/cli/scope-lifted.ndjson)"

  # --- X-Forwarded-For: ignored unless the connection comes from s3.trusted_proxies ---
  check "X-Forwarded-For, no trusted proxies: 200" "200" \
    "$(s3put "$S3_AK" "$S3_SK" "$E2E_DATA/part.ndjson" logs/cli/xff-default.ndjson -H 'X-Forwarded-For: 203.0.113.9')"
  check "X-Forwarded-For, no trusted proxies: 2 documents" "2" "$(key_count 2 cli/xff-default.ndjson)"
  local peer; peer=$(docs cli/xff-default.ndjson | jq -r '.[0].s3.request.remote_address')
  check "X-Forwarded-For ignored by default: remote_address is the connection's" "~^[0-9a-fA-F.:]+$" "$( [ "$peer" = 203.0.113.9 ] && echo "the header's" || echo "$peer")"
  check "set s3.trusted_proxies to that address" "true" "$(setting s3.trusted_proxies "[\"$peer\"]")"
  check "X-Forwarded-For from a trusted proxy: 200" "200" \
    "$(s3put "$S3_AK" "$S3_SK" "$E2E_DATA/part.ndjson" logs/cli/xff-trusted.ndjson -H 'X-Forwarded-For: 198.51.100.7, 203.0.113.9')"
  check "X-Forwarded-For from a trusted proxy: 2 documents" "2" "$(key_count 2 cli/xff-trusted.ndjson)"
  check "X-Forwarded-For from a trusted proxy: its last entry" "203.0.113.9" "$(docs cli/xff-trusted.ndjson | jq -r '.[0].s3.request.remote_address')"
  check "malformed X-Forwarded-For from a trusted proxy: 200" "200" \
    "$(s3put "$S3_AK" "$S3_SK" "$E2E_DATA/part.ndjson" logs/cli/xff-malformed.ndjson -H 'X-Forwarded-For: not-an-address')"
  check "malformed X-Forwarded-For: 2 documents" "2" "$(key_count 2 cli/xff-malformed.ndjson)"
  check "malformed X-Forwarded-For: the connection's address" "$peer" "$(docs cli/xff-malformed.ndjson | jq -r '.[0].s3.request.remote_address')"
  check "reset s3.trusted_proxies" "true" "$(setting s3.trusted_proxies null)"

  # --- partitions and s3.target ---
  check "set s3.target logs-s3.{service}-default" "true" "$(setting s3.target '"logs-s3.{service}-default"')"
  out=$(aws_cli s3 cp /data/part.ndjson s3://logs/app/year=2026/service=cart/part-0001.ndjson); rc=$?
  check "partitioned key: upload" "0" "$rc"
  check "partitioned key: 2 documents" "2" "$(key_count 2 app/year=2026/service=cart/part-0001.ndjson)"
  d=$(docs app/year=2026/service=cart/part-0001.ndjson)
  check "partitioned key: s3.partition" '{"service":"cart","year":"2026"}' "$(jq -c '.[0].s3.partition | to_entries | sort_by(.key) | from_entries' <<<"$d")"
  check "partitioned key: into logs-s3.cart-default" "logs-s3.cart-default" "$(jq -r 'map(._index | sub("^\\.ds-(?<n>.*)-[0-9.]+-[0-9]+$"; "\(.n)")) | unique | join(",")' <<<"$d")"
  out=$(aws_cli s3 cp /data/part.ndjson s3://logs/app/nopartition.ndjson); rc=$?
  check "key without the partition: into logs-s3.unknown-default" "2" "$(wait_count 2 logs-s3.unknown-default "$(key_q app/nopartition.ndjson)")"
  check "set s3.target logs-s3.{bucket}-default" "true" "$(setting s3.target '"logs-s3.{bucket}-default"')"
  out=$(aws_cli s3 cp /data/part.ndjson s3://logs/app/bucket-target.ndjson); rc=$?
  check "{bucket}: into logs-s3.logs-default" "2" "$(wait_count 2 logs-s3.logs-default "$(key_q app/bucket-target.ndjson)")"
  check "reset s3.target" "true" "$(setting s3.target null)"

  # --- the README's logs-s3@custom pipelines ---
  check "README pipeline 1 (json + reroute) created" "true" "$(es PUT /_ingest/pipeline/logs-s3@custom "$(readme_block 1 'PUT _ingest/pipeline/logs-s3@custom')" | jq -r '.acknowledged // .')"
  out=$(aws_cli s3 cp /data/pipeline.ndjson s3://logs/cli/pipeline.ndjson); rc=$?
  check "pipeline 1: upload" "0" "$rc"
  check "pipeline 1: 3 documents" "3" "$(key_count 3 cli/pipeline.ndjson)"
  d=$(docs cli/pipeline.ndjson)
  check "pipeline 1: line 1 (cart) rerouted, parsed" "logs-s3.cart-default/ann/cart checkout" "$(jq -r '.[0] | "\(._index | sub("^\\.ds-(?<n>.*)-[0-9.]+-[0-9]+$"; "\(.n)"))/\(.user)/\(.action)"' <<<"$d")"
  check "pipeline 1: line 2 stays, parsed" "logs-s3.generic-default/bob/login" "$(jq -r '.[1] | "\(._index | sub("^\\.ds-(?<n>.*)-[0-9.]+-[0-9]+$"; "\(.n)"))/\(.user)/\(.action)"' <<<"$d")"
  check "pipeline 1: line 3 (text) stays, unparsed" "logs-s3.generic-default/null/plain text line" "$(jq -r '.[2] | "\(._index | sub("^\\.ds-(?<n>.*)-[0-9.]+-[0-9]+$"; "\(.n)"))/\(.user)/\(.message)"' <<<"$d")"
  check "README pipeline 2 (metrics) created" "true" "$(es PUT /_ingest/pipeline/logs-s3@custom "$(readme_block 2 'PUT _ingest/pipeline/logs-s3@custom')" | jq -r '.acknowledged // .')"
  out=$(aws_cli s3 cp /data/metrics.ndjson s3://metrics/host/metrics.ndjson); rc=$?
  check "pipeline 2: upload to bucket metrics" "0" "$rc$( [ $rc = 0 ] || echo " $out")"
  check "pipeline 2: 2 documents in metrics-s3.generic-default" "2" "$(wait_count 2 metrics-s3.generic-default "$(key_q host/metrics.ndjson)")"
  d=$(docs host/metrics.ndjson)
  check "pipeline 2: parsed, message removed" "0.25/null/0.75/null" "$(jq -r 'map("\(.cpu.pct)/\(.message)") | join("/")' <<<"$d")"
  check "pipeline 2: cpu.pct mapped as a number" "~^(float|double|scaled_float|half_float)$" \
    "$(es GET '/metrics-s3.generic-default/_mapping/field/cpu.pct' | jq -r '[.[].mappings["cpu.pct"].mapping.pct.type][0]')"
  es DELETE /_ingest/pipeline/logs-s3@custom >/dev/null

  # the README's "Test it" query
  r=$(esql 'FROM logs-* | WHERE event.module == "s3"
| STATS lines = COUNT(*), last_seen = MAX(event.ingested) BY s3.access_key_name, s3.bucket, agent.type')
  check "README Test it query: web-tier/logs/aws-cli row" "~^[0-9]+$" \
    "$(jq -r 'if .error then "error: \(.error.reason)" else ([.columns[].name] as $c | .values[] | [$c, .] | transpose | map({(.[0]): .[1]}) | add
      | select(.["s3.access_key_name"] == "web-tier" and .["s3.bucket"] == "logs" and .["agent.type"] == "aws-cli") | .lines) end' <<<"$r")"

  # --- s3.metadata: minimal ---
  check "set s3.metadata minimal" "true" "$(setting s3.metadata '"minimal"')"
  out=$(aws_cli s3 cp /data/minimal.ndjson s3://logs/cli/minimal.ndjson); rc=$?
  check "minimal: 2 documents" "2" "$(key_count 2 cli/minimal.ndjson)"
  d=$(docs cli/minimal.ndjson)
  check "minimal: s3 fields" "access_key_name,bucket,key,line" "$(jq -r '.[0].s3 | keys | join(",")' <<<"$d")"
  check "minimal: top-level fields" "@timestamp,_index,agent,event,message,s3" "$(jq -r '.[0] | keys | join(",")' <<<"$d")"
  check "minimal: event, agent.type" '{"module":"s3"}/aws-cli' "$(jq -r '.[0] | "\(.event | tojson)/\(.agent.type)"' <<<"$d")"
  check "reset s3.metadata" "true" "$(setting s3.metadata null)"

  # --- rclone, with the README's flags ---
  local rflags=(--s3-force-path-style --s3-no-check-bucket --s3-no-head)
  out=$(client rclone copyto /data/rclone.ndjson es:logs/rclone/rclone.ndjson "${rflags[@]}"); rc=$?
  check "rclone copyto" "0" "$rc$( [ $rc = 0 ] || echo " $out")"
  check "rclone: 4 documents" "4" "$(key_count 4 rclone/rclone.ndjson)"
  check "rclone: agent.type" "rclone" "$(docs rclone/rclone.ndjson | jq -r '.[0].agent.type')"
  out=$(client rclone copyto /data/big.ndjson es:logs/rclone/big.ndjson "${rflags[@]}" --s3-upload-cutoff 5M --s3-chunk-size 5M -vv); rc=$?
  check "rclone multipart copyto" "0" "$rc$( [ $rc = 0 ] || tail -5 <<<"$out")"
  big_checks rclone rclone/big.ndjson "$big_etag"

  # nothing went to the failure store, nothing was dropped
  check "no failure-store documents" "0" "$(es GET "/logs-s3.*::failures/_count" | jq -r '.count // 0')"
  check "no WARN/ERROR from the plugin in the ES log" "" "$(compose logs --since "$since" es 2>&1 | grep -E '"log.level": ?"(WARN|ERROR)"' | grep -i 's3' | grep -v 'cli/truncated.ndjson.gz\] failed to decode' | head -3)"
}

main

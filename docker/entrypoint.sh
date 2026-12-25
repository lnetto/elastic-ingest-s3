#!/bin/bash
# Put S3_API_KEY in the Elasticsearch keystore, then hand off to the stock entrypoint.
set -e
[ -f config/elasticsearch.keystore ] || bin/elasticsearch-keystore create
[ -z "$S3_API_KEY" ] || printf '%s' "$S3_API_KEY" | bin/elasticsearch-keystore add -x -f s3.api_key
# it is in the keystore now (or was already): Elasticsearch and what it starts need not have it in their environment
unset S3_API_KEY
exec /bin/tini -- /usr/local/bin/docker-entrypoint.sh "$@"

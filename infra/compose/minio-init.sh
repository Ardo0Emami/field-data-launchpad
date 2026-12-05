#!/bin/sh
# Buckets, versioning and the app user. Safe to re-run.
set -eu
export HOME=/tmp
BUCKETS="fdl-landing fdl-normalized fdl-releases"

mc alias set local http://minio:9000 "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" >/dev/null
for b in $BUCKETS; do
  mc mb --ignore-existing "local/$b"
  mc version enable "local/$b"
done

{
  echo '{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["s3:*"],"Resource":['
  sep=""
  for b in $BUCKETS; do
    printf '%s"arn:aws:s3:::%s","arn:aws:s3:::%s/*"' "$sep" "$b" "$b"
    sep=","
  done
  echo ']}]}'
} > /tmp/policy.json
mc admin policy create local fdl-app /tmp/policy.json
mc admin user add local "$LP_S3_ACCESS_KEY" "$LP_S3_SECRET_KEY"
mc admin user info local "$LP_S3_ACCESS_KEY" | grep -q fdl-app \
  || mc admin policy attach local fdl-app --user "$LP_S3_ACCESS_KEY"

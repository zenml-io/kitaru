#!/bin/sh
set -eu

if [ "$#" -eq 0 ]; then
  set -- kitaru "$KITARU_VERSION"
fi
package=$1
version=$2

attempt=1
max_attempts=${KITARU_INSTALL_ATTEMPTS:-10}
retry_delay=${KITARU_INSTALL_RETRY_DELAY:-15}

while ! uv pip install \
  --no-deps \
  --only-binary=:all: \
  --exclude-newer-package "$package=0 days" \
  --refresh-package "$package" \
  "$package==$version"
do
  if [ "$attempt" -ge "$max_attempts" ]; then
    exit 1
  fi
  echo "$package $version is not available yet; retrying"
  sleep "$retry_delay"
  attempt=$((attempt + 1))
done

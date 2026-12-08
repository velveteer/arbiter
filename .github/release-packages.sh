#!/usr/bin/env bash
# Usage: release-packages.sh [tag]
# No tag lists every package.
# v<version> releases every package at <version>.
# <package>-v<version> releases one package at <version>.
# Prints the space-separated package list.
set -euo pipefail

all_packages="arbiter-core arbiter-migrations arbiter-worker arbiter-test arbiter-libpq arbiter-simple arbiter-hasql arbiter-orville arbiter-servant arbiter-servant-openapi arbiter-servant-ui arbiter-otel"

if [[ $# -eq 0 ]]; then
  echo "$all_packages"
  exit 0
fi

tag=$1

case "$tag" in
  v*)
    packages=$all_packages
    expected=${tag#v}
    ;;
  arbiter-*-v*)
    packages=${tag%-v*}
    expected=${tag##*-v}
    [[ " $all_packages " == *" $packages "* ]] || { echo "Tag $tag names $packages, which is not a release package" >&2; exit 1; }
    ;;
  *)
    echo "Tag $tag is neither v<version> nor <package>-v<version>" >&2
    exit 1
    ;;
esac

for pkg in $packages; do
  version=$(awk '/^version:/ { print $2; exit }' "$pkg/$pkg.cabal")
  test "$version" = "$expected" || { echo "Tag $tag does not match $pkg version $version" >&2; exit 1; }
done

echo "$packages"

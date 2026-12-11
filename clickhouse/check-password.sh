#!/bin/sh
set -eu
export LC_ALL=C

IFS= read -r password || exit 1
if IFS= read -r extra || [ -n "${extra:-}" ]; then
    exit 1
fi
[ "${#password}" -eq 64 ] || exit 1
case "$password" in
    *[!0-9a-f]*) exit 1 ;;
esac

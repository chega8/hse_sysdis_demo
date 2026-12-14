#!/bin/sh
set -eu
root=/var/lib/postgresql/data
if [ ! -s "$root/standby/PG_VERSION" ]; then
    # Only a complete backup becomes the running data directory.
    stage=$(mktemp -d "$root/basebackup.XXXXXX")
    trap 'rm -rf "$stage"' EXIT
    pg_basebackup -d 'host=db user=orders application_name=orders_read_replica' \
        -D "$stage" -R --wal-method=stream --checkpoint=fast
    mv "$stage" "$root/standby"
    trap - EXIT
fi
exec postgres -D "$root/standby"

#!/bin/bash
# patches/mot-fdw-allow-mot-mirror-source.sh
# Adds "mot_mirror_source" to the openGauss mot_fdw_validator's
# valid_options[] array so tfp_mot can store source OIDs in
# pg_foreign_table.ftoptions. Required for production deployment of
# tfp_mot 0.2+ on openGauss 7.x.
#
# Background: openGauss's stock mot_fdw_validator rejects unknown
# options on CREATE/ALTER FOREIGN TABLE. Without this fix, mirror
# creation fails with:
#
#   ERROR:  invalid option "mot_mirror_source"
#
# Tested on openGauss 7.0.0-RC3 (gcc 10.3) with --enable-mot.
#
# Usage:
#   cd openGauss-server
#   bash contrib/TimeFluxPlus/mot/patches/mot-fdw-allow-mot-mirror-source.sh apply
#   bash contrib/TimeFluxPlus/mot/patches/mot-fdw-allow-mot-mirror-source.sh revert

set -euo pipefail

ACTION="${1:-apply}"
TARGET="src/gausskernel/storage/mot/fdw_adapter/mot_fdw.cpp"

if [ ! -f "$TARGET" ]; then
    echo "ERROR: $TARGET not found; run from openGauss-server root" >&2
    exit 1
fi

MARKER='    {"mot_mirror_source", ForeignTableRelationId},'
NEIGHBOR='    {"force_not_null", AttributeRelationId},'

case "$ACTION" in
    apply)
        if grep -qF "$MARKER" "$TARGET"; then
            echo "mot_mirror_source already whitelisted; nothing to do"
            exit 0
        fi
        if ! grep -qF "$NEIGHBOR" "$TARGET"; then
            echo "ERROR: $NEIGHBOR not found; the file layout may have changed" >&2
            exit 1
        fi
        # Insert the marker line after the force_not_null line.
        sed -i "/$NEIGHBOR/a\\
$MARKER" "$TARGET"
        echo "Applied: mot_mirror_source added to valid_options[] in $TARGET"
        echo "Next: rebuild openGauss (cd openGauss-server && make -j\$(nproc) && make install)"
        ;;
    revert)
        if ! grep -qF "$MARKER" "$TARGET"; then
            echo "mot_mirror_source not present; nothing to do"
            exit 0
        fi
        sed -i "/$MARKER/d" "$TARGET"
        echo "Reverted: mot_mirror_source removed from valid_options[] in $TARGET"
        echo "Next: rebuild openGauss (cd openGauss-server && make -j\$(nproc) && make install)"
        ;;
    *)
        echo "Usage: $0 {apply|revert}" >&2
        exit 1
        ;;
esac

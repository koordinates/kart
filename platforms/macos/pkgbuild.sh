#!/bin/sh
# Used by CPack in place of pkgbuild. "latest" compression is much smaller than the default,
# and needs a minimum OS version. Keep it the same as VCPKG_OSX_DEPLOYMENT_TARGET.
exec /usr/bin/pkgbuild --compression latest --min-os-version 13.0 "$@"

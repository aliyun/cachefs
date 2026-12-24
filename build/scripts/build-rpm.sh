#!/bin/bash

set -o nounset
set -o errexit
set -o pipefail

export LANG=en_US.UTF-8
tmp=/tmp/$$
arch=$(arch)
trap "rm -f $tmp.*" 0 1 2 3 15

if [ $(id -u) -ne 0 ]; then
	echo "Require root"
	exit 1
fi

curDir=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
srcroot="${curDir}/../../"
cd "${srcroot}" || exit 1

source build/common

RELEASE="1"
if [ "$BUILD_MODE" != "release" ]; then
	RELEASE+=".$GIT_COMMIT"
fi

# Build the RPM from $tmp.spec and copy the resulting package to the current
# directory.
do_rpmbuild() {
	rpmbuild -bb "$tmp.spec" >"$tmp.build" 2>&1
	cat "$tmp.build"
	local rpm
	rpm=$(grep "Wrote:.*/RPMS/" "$tmp.build" | awk '{print $2}')
	cp "$rpm" ./
	rm -rf ./rpm
}

cat >$tmp.spec << EOF
Name: cachefs
Version: $VERSION
Release: $RELEASE
License: Apache License 2.0
Summary: File system that cache & accelerate any POSIX directory with distributed cache

BuildArch: $arch

%description

%build

%install
mkdir -p %{buildroot}/usr/bin/
install -m 0755 $srcroot/cachefs %{buildroot}/usr/bin/cachefs
mkdir -p %{buildroot}/usr/share/licenses/cachefs
install -m 0644 $srcroot/LICENSE %{buildroot}/usr/share/licenses/cachefs/LICENSE
install -m 0644 $srcroot/NOTICE %{buildroot}/usr/share/licenses/cachefs/NOTICE

%files
/usr/bin/cachefs
/usr/share/licenses/cachefs/LICENSE
/usr/share/licenses/cachefs/NOTICE

%changelog
* Thu Dec 24 2026 Eryu Guan <eguan@linux.alibaba.com> - v1.2
- build: support build without RDMA support (#15)
- transfer: support updating bandwidth limits at runtime (#15)
- smoke: poll for IT11 preload stop log instead of fixed sleep (#15)
- chunk: flush pending Serf events in size-packed batches (#15)
- cachefs: prevent oversized Serf events from blocking broadcasts (#15)
- chunk: remove unused Prepare and Commit from daemon (#15)
- rpcsvc: optionally listen on loopback for local access (#15)
- utils: add NUMA memory policy support for block pool allocations (#15)
- chunk: move block pool config to StoreConfig for daemon and fuse-layer modes (#15)
- coro_rpc: disable Clang autolink for cgo compatibility (#15)
- metric: register block pool metrics in SetupBlockPool (#15)
- utils: support get token with context (#14)
- ylt: update to the cachefs branch (#13)

* Wed Nov 25 2026 Eryu Guan <eguan@linux.alibaba.com> - v1.1
- coro_rpc: use global client pools to reduce RDMA buffer usage (#11)
- cmd: preserve process environment by dropping gspt (#10)
- chunk: add server-side RDMA fallback upload metrics (#9)
- test: replace fatal assertions with error returns (#8)
- chunk: keep in-memory atime across disk cache rescans (#7)
- chunk: expire cache blocks by --cache-expire not check interval (#7)
- chunk: track disk cache atime in seconds (#7)
- chunk: format cache keys with fewer allocations (#6)
- cmd: disable debug agents by default for short-lived commands (#5)
- chunk: evaluate fallback inside transport client (#4)
- chunk: route P2P downloads by RDMA reachability group (#4)
- chunk: support TCP-only peers after RDMA initialization failure (#4)

* Tue Sep 29 2026 Eryu Guan <eguan@linux.alibaba.com> - v1.0
- initial open source release

EOF

make
do_rpmbuild
exit 0

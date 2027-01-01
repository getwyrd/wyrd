"""Download the pinned aws-cli v2 installer, check its SHA-256 and unpack it.

aws-cli v2 is not on PyPI; AWS ships it as a zip per architecture. The Dockerfile passes the
version and the two hashes, so the image holds exactly that build or does not build at all.
The archive is unpacked here, file modes included, so the image needs no `unzip` package.
"""

import hashlib
import os
import platform
import sys
import urllib.request
import zipfile


def main() -> int:
    version, dest = sys.argv[1], sys.argv[2]
    arch = platform.machine()
    expected = os.environ.get(f"AWSCLI_SHA256_{arch}")
    if not expected:
        print(f"no pinned aws-cli hash for architecture {arch}", file=sys.stderr)
        return 1
    url = f"https://awscli.amazonaws.com/awscli-exe-linux-{arch}-{version}.zip"
    archive = "/tmp/awscli.zip"
    urllib.request.urlretrieve(url, archive)
    digest = hashlib.sha256()
    with open(archive, "rb") as f:
        for block in iter(lambda: f.read(1 << 20), b""):
            digest.update(block)
    if digest.hexdigest() != expected:
        print(
            f"{url}: sha256 {digest.hexdigest()}, expected {expected}",
            file=sys.stderr,
        )
        return 1
    with zipfile.ZipFile(archive) as z:
        for info in z.infolist():
            path = z.extract(info, dest)
            mode = info.external_attr >> 16
            if mode and not info.is_dir():
                os.chmod(path, mode & 0o777)
    os.remove(archive)
    return 0


if __name__ == "__main__":
    sys.exit(main())

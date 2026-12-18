#!/usr/bin/env python3
"""Builds each skill under skills/ into a reproducible OCI image layout.

  GITHUB_REPOSITORY=OWNER/REPO python3 hack/build_skill_images.py OUT_DIR

For each directory skills/<name> that holds a SKILL.md, it writes the layout OUT_DIR/<name>
and prints "<name> <digest>". It reads the files from git's index, so untracked files never
reach an image, and it refuses any symlink under skills/. kagent mounts the image root as
the skill root, so the image is one uncompressed layer of the skill's files. Each skill must
hold a copy of the repository's LICENSE. That file must start with the Apache License 2.0
header, because every image's licenses label holds the LICENSE constant. Fixed modes, owners
and timestamps make the digest depend only on file paths and contents. The layer is not gzipped, because gzip output can
differ between zlib builds. Python 3.8's tarfile writes different headers, so the builder
needs Python 3.9 or newer.
"""

import hashlib
import io
import json
import os
import subprocess
import sys
import tarfile

LICENSE = "Apache-2.0"


def read_skills(repo):
    def git(*args):
        return subprocess.run(["git", "-C", repo, *args], check=True, capture_output=True).stdout

    entries = []
    for entry in git("ls-files", "-s", "-z", "--", "skills/").split(b"\0")[:-1]:
        meta, path = entry.decode().split("\t", 1)
        mode, blob, _ = meta.split()
        if mode == "120000":
            sys.exit(f"{path} is a symlink. Skill images hold only regular files.")
        if mode not in ("100644", "100755"):
            sys.exit(f"{path} has git mode {mode}. Skill images hold only regular files.")
        entries.append((path.split("/", 2), blob))
    skills = {parts[1]: {} for parts, _ in entries if parts[2:] == ["SKILL.md"]}
    for parts, blob in entries:
        if len(parts) == 3 and parts[1] in skills:
            skills[parts[1]][parts[2]] = git("cat-file", "blob", blob)
    if not skills:
        return skills
    try:
        license = git("show", ":LICENSE")
    except subprocess.CalledProcessError:
        sys.exit("LICENSE isn't in git's index. git add the repository's license before building skill images.")
    head = b" ".join(license.split()[:5])
    if head != b"Apache License Version 2.0, January":
        sys.exit(f"LICENSE doesn't start with the Apache License 2.0 header, but the builder labels every skill image {LICENSE}. Change the header check and the LICENSE constant in this builder to match.")
    for name, files in skills.items():
        if "LICENSE" not in files:
            sys.exit(f"skills/{name} has no LICENSE in git's index. Copy LICENSE to skills/{name}/LICENSE and git add it.")
        if files["LICENSE"] != license:
            sys.exit(f"skills/{name}/LICENSE in git's index differs from LICENSE. Copy LICENSE over it and git add it.")
    return skills


def layer(files):
    dirs = set()
    for path in files:
        d = os.path.dirname(path)
        while d:
            dirs.add(d)
            d = os.path.dirname(d)
    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode="w", format=tarfile.PAX_FORMAT) as tar:
        for name in sorted(dirs | files.keys()):
            info = tarfile.TarInfo(name)
            info.mtime = 0
            info.uid = info.gid = 0
            if name in files:
                info.size = len(files[name])
                info.mode = 0o644
                tar.addfile(info, io.BytesIO(files[name]))
            else:
                info.type = tarfile.DIRTYPE
                info.mode = 0o755
                tar.addfile(info)
    return buf.getvalue()


def canonical(obj):
    return json.dumps(obj, sort_keys=True, separators=(",", ":")).encode()


def write_blob(out, data):
    digest = hashlib.sha256(data).hexdigest()
    with open(os.path.join(out, "blobs", "sha256", digest), "wb") as f:
        f.write(data)
    return {"digest": f"sha256:{digest}", "size": len(data)}


def build(out, files, source):
    os.makedirs(os.path.join(out, "blobs", "sha256"), exist_ok=True)
    tar = layer(files)
    labels = {"org.opencontainers.image.source": source, "org.opencontainers.image.licenses": LICENSE}
    config = canonical({
        "architecture": "amd64",
        "os": "linux",
        "config": {"Labels": labels},
        "rootfs": {"type": "layers", "diff_ids": [f"sha256:{hashlib.sha256(tar).hexdigest()}"]},
    })
    manifest = canonical({
        "schemaVersion": 2,
        "mediaType": "application/vnd.oci.image.manifest.v1+json",
        "config": {"mediaType": "application/vnd.oci.image.config.v1+json", **write_blob(out, config)},
        "layers": [{"mediaType": "application/vnd.oci.image.layer.v1.tar", **write_blob(out, tar)}],
        "annotations": labels,
    })
    desc = {"mediaType": "application/vnd.oci.image.manifest.v1+json", **write_blob(out, manifest)}
    with open(os.path.join(out, "index.json"), "wb") as f:
        f.write(canonical({"schemaVersion": 2, "manifests": [desc]}))
    with open(os.path.join(out, "oci-layout"), "wb") as f:
        f.write(canonical({"imageLayoutVersion": "1.0.0"}))
    return desc["digest"]


def main():
    if sys.version_info < (3, 9):
        sys.exit("Python 3.9 or newer is required. Older tarfile headers change the digests.")
    repository = os.environ.get("GITHUB_REPOSITORY")
    if not repository:
        sys.exit("Set GITHUB_REPOSITORY to OWNER/REPO. The images' source label names it.")
    out = sys.argv[1]
    source = f"https://github.com/{repository}"
    repo = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..")
    for name, files in sorted(read_skills(repo).items()):
        print(name, build(os.path.join(out, name), files, source))


if __name__ == "__main__":
    main()

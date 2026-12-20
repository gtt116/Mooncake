import argparse
import ctypes
import hashlib
import json
import platform
import re
import subprocess
import sys
from importlib import import_module, metadata
from pathlib import Path

SYSTEM_LIBRARIES = ("libibverbs.so.1", "libnl-3.so.200", "libnl-route-3.so.200")
PROVIDER_CONFIG = Path("/etc/libibverbs.d/erdma.driver")
WHEEL_RDMA_LIBRARY = re.compile(
    r"^lib(?:ibverbs|nl-3|nl-route-3|erdma)(?:-[\da-f]+)?\.so(?:\.|$)"
)
KVCS_LIBRARY = re.compile(r"^libkvcs(?:-[\da-f]+)?\.so(?:\.|$)")


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def file_identity(path):
    resolved = path.resolve(strict=True)
    with resolved.open("rb") as library:
        digest = hashlib.file_digest(library, "sha256").hexdigest()
    return {"path": str(resolved), "sha256": digest}


def capture_rdma_stack():
    libraries = {}
    cache = subprocess.check_output(["ldconfig", "-p"], text=True)
    for name, path in re.findall(r"^\s*(\S+)\s+\([^\n]*\) => (\S+)$", cache, re.M):
        libraries.setdefault(name, Path(path))

    require(
        all(name in libraries for name in SYSTEM_LIBRARIES), "Incomplete RDMA stack"
    )
    stack = {name: file_identity(libraries[name]) for name in SYSTEM_LIBRARIES}
    providers = {
        path.resolve(strict=True)
        for directory in (
            libraries["libibverbs.so.1"].parent / "libibverbs",
            Path("/usr/lib/x86_64-linux-gnu/libibverbs"),
        )
        for path in directory.glob("liberdma-rdmav*.so")
    }
    require(len(providers) == 1, f"Expected one eRDMA provider, found {providers}")
    stack["provider"] = file_identity(providers.pop())
    stack["provider_config"] = file_identity(PROVIDER_CONFIG)
    return stack


def check_rdma_links(path, stack):
    output = subprocess.check_output(["ldd", "-v", str(path)], text=True)
    require("not found" not in output, f"Unresolved dependency for {path}:\n{output}")
    linked = dict(re.findall(r"^\s*(\S+)\s+=>\s+(/\S+)", output, re.M))
    for name, resolved in linked.items():
        if WHEEL_RDMA_LIBRARY.match(name):
            require(
                name in stack and Path(resolved).resolve() == Path(stack[name]["path"]),
                f"{path} resolves {name} outside the PPU RDMA stack: {resolved}",
            )
        require(
            "stubs" not in Path(resolved).resolve().parts, f"Stub library: {resolved}"
        )
    return linked


def verify_runtime(stack, sdk_version):
    dist = metadata.distribution("mooncake-transfer-engine")
    files = dist.files or ()
    require(
        not any(WHEEL_RDMA_LIBRARY.match(path.name) for path in files),
        "The installed wheel bundles part of the PPU RDMA stack",
    )

    native = [
        path
        for path in files
        if path.parent == Path("mooncake")
        and (
            path.name in {"engine.so", "mooncake_client", "mooncake_master"}
            or (path.name.startswith("_store.") and path.suffix == ".so")
        )
    ]
    require(len(native) == 4, f"Missing Mooncake native files: {native}")
    sdk_paths = set()
    for file in native:
        links = check_rdma_links(dist.locate_file(file), stack)
        if file.name == "engine.so":
            require("libibverbs.so.1" in links, "Transfer Engine does not link verbs")
        if file.name.startswith("_store."):
            sdk_paths = {
                path for name, path in links.items() if KVCS_LIBRARY.match(name)
            }
    require(len(sdk_paths) == 1, "The Python Store must link exactly one KVCS SDK")
    sdk = ctypes.CDLL(sdk_paths.pop())
    sdk.kvcs_version.restype = ctypes.c_char_p
    installed_version = sdk.kvcs_version().decode()
    reported = re.match(r"\d+\.\d+\.\d+", installed_version)
    expected = re.match(r"\d+\.\d+\.\d+", sdk_version)
    require(
        reported and expected and reported.group() == expected.group(),
        f"Expected KVCS SDK {sdk_version}; linked SDK reports {installed_version}",
    )

    provider = stack["provider"]["path"]
    links = check_rdma_links(provider, stack)
    require("libibverbs.so.1" in links, "eRDMA provider does not link verbs")
    ctypes.CDLL(provider)
    import_module("mooncake.engine")
    import_module("mooncake.store")
    print("PPU runtime libraries verified; no accelerator or RDMA device was used")


def main():
    parser = argparse.ArgumentParser()
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--capture", action="store_true")
    mode.add_argument("--check-base", action="store_true")
    parser.add_argument("snapshot", type=Path)
    parser.add_argument("--kvcs-version")
    args = parser.parse_args()
    if not (args.capture or args.check_base or args.kvcs_version):
        parser.error("--kvcs-version is required for runtime verification")

    require(
        sys.platform == "linux"
        and platform.machine() == "x86_64"
        and sys.version_info[:2] == (3, 12),
        "Expected Linux amd64 with Python 3.12",
    )
    stack = capture_rdma_stack()
    if args.capture:
        args.snapshot.write_text(json.dumps(stack, indent=2) + "\n")
        return
    expected = json.loads(args.snapshot.read_text())
    changed = [name for name, entry in stack.items() if entry != expected.get(name)]
    require(not changed, f"PPU base RDMA files changed during build: {changed}")
    if not args.check_base:
        verify_runtime(stack, args.kvcs_version)


if __name__ == "__main__":
    main()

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
PROVIDER_CONFIG_DIR = Path("/etc/libibverbs.d")
DEFAULT_PROVIDER_DIRS = (
    Path("/usr/lib/x86_64-linux-gnu/libibverbs"),
    Path("/usr/lib64/libibverbs"),
    Path("/usr/local/lib/libibverbs"),
)
WHEEL_RDMA_LIBRARY = re.compile(
    r"^(?:lib(?:ibverbs|nl-3|nl-route-3|erdma)(?:-[\da-f]+)?\.so(?:\.|$)"
    r"|lib[a-zA-Z0-9_+-]+-rdmav\d+(?:-[\da-f]+)?\.so(?:\.|$))"
)
KVCS_LIBRARY = re.compile(r"^libkvcs(?:-[\da-f]+)?\.so(?:\.|$)")


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def file_identity(path):
    resolved = path.resolve(strict=True)
    hasher = hashlib.sha256()
    with resolved.open("rb") as library:
        for chunk in iter(lambda: library.read(1 << 20), b""):
            hasher.update(chunk)
    return {"path": str(resolved), "sha256": hasher.hexdigest()}


def _discover_provider_configs(config_dir=PROVIDER_CONFIG_DIR):
    if not config_dir.is_dir():
        return []
    return sorted(
        (path for path in config_dir.glob("*.driver") if path.is_file()),
        key=str,
    )


def _parse_driver_targets(provider_configs):
    targets = []
    for config_path in provider_configs:
        for raw_line in config_path.read_text(errors="ignore").splitlines():
            line = raw_line.strip()
            if not line or line.startswith("#"):
                continue
            parts = line.split()
            if len(parts) >= 2 and parts[0] == "driver":
                targets.append(parts[1])
    return targets


def _discover_provider_libraries(provider_dirs, provider_configs):
    all_providers = {}
    configured_providers = {}

    unique_dirs = []
    seen_dirs = set()
    for directory in provider_dirs:
        if directory.is_dir():
            key = str(directory)
            if key not in seen_dirs:
                seen_dirs.add(key)
                unique_dirs.append(directory)

    for directory in unique_dirs:
        for path in sorted(directory.glob("lib*-rdmav*.so"), key=str):
            if path.is_file():
                all_providers[str(path)] = path

    for target in _parse_driver_targets(provider_configs):
        if target.startswith("/"):
            target_path = Path(target)
            candidates = []
            if target_path.is_file():
                candidates.append(target_path)
            elif target_path.parent.is_dir():
                candidates.extend(
                    sorted(
                        target_path.parent.glob(f"{target_path.name}-rdmav*.so"),
                        key=str,
                    )
                )
            for candidate in candidates:
                if candidate.is_file():
                    all_providers[str(candidate)] = candidate
                    configured_providers[str(candidate)] = candidate
        else:
            prefix = target if target.startswith("lib") else f"lib{target}"
            for directory in unique_dirs:
                for candidate in sorted(
                    directory.glob(f"{prefix}-rdmav*.so"), key=str
                ):
                    if candidate.is_file():
                        all_providers[str(candidate)] = candidate
                        configured_providers[str(candidate)] = candidate

    return (
        [all_providers[key] for key in sorted(all_providers)],
        [configured_providers[key] for key in sorted(configured_providers)],
    )


def capture_rdma_stack(
    ldconfig_output=None,
    config_dir=PROVIDER_CONFIG_DIR,
    extra_provider_dirs=DEFAULT_PROVIDER_DIRS,
):
    libraries = {}
    cache = (
        subprocess.check_output(["ldconfig", "-p"], text=True)
        if ldconfig_output is None
        else ldconfig_output
    )
    for name, path in re.findall(r"^\s*(\S+)\s+\([^\n]*\) => (\S+)$", cache, re.M):
        libraries.setdefault(name, Path(path))

    require(
        all(name in libraries for name in SYSTEM_LIBRARIES), "Incomplete RDMA stack"
    )
    stack = {name: file_identity(libraries[name]) for name in SYSTEM_LIBRARIES}

    # Also snapshot any additional RDMA shared libraries exposed via ldconfig
    # (for example liberdma.so.1) so they are tamper-checked and accepted when
    # resolved from the base system stack, while still forbidden inside wheels.
    rdma_libraries = {}
    for name in sorted(libraries):
        if WHEEL_RDMA_LIBRARY.match(name):
            lib_path = libraries[name]
            if lib_path.is_file():
                rdma_libraries[name] = file_identity(lib_path)
    stack["rdma_libraries"] = rdma_libraries

    provider_configs = _discover_provider_configs(config_dir)
    require(
        len(provider_configs) >= 1,
        f"No libibverbs provider configs found in {config_dir}",
    )

    provider_dirs = [libraries["libibverbs.so.1"].parent / "libibverbs"]
    provider_dirs.extend(extra_provider_dirs)
    all_providers, configured_providers = _discover_provider_libraries(
        provider_dirs, provider_configs
    )
    require(
        len(configured_providers) >= 1,
        f"Expected at least one configured libibverbs provider library in {provider_dirs}",
    )

    # Key snapshots by discovered path (preserving symlink entries) while
    # recording each target's resolved path and SHA-256 digest.
    stack["providers"] = {
        str(path): file_identity(path) for path in all_providers
    }
    stack["configured_providers"] = {
        str(path): file_identity(path) for path in configured_providers
    }
    stack["provider_configs"] = {
        str(path): file_identity(path) for path in provider_configs
    }
    return stack


def check_rdma_links(path, stack):
    output = subprocess.check_output(["ldd", "-v", str(path)], text=True)
    require("not found" not in output, f"Unresolved dependency for {path}:\n{output}")
    linked = dict(re.findall(r"^\s*(\S+)\s+=>\s+(/\S+)", output, re.M))
    expected_rdma_libs = {
        name: Path(entry["path"])
        for name, entry in stack.get("rdma_libraries", {}).items()
    }
    for name in SYSTEM_LIBRARIES:
        expected_rdma_libs.setdefault(name, Path(stack[name]["path"]))
    expected_provider_paths = {
        Path(entry["path"]) for entry in stack["providers"].values()
    }
    for name, resolved in linked.items():
        resolved_path = Path(resolved).resolve()
        if WHEEL_RDMA_LIBRARY.match(name):
            allowed = (
                name in expected_rdma_libs
                and resolved_path == expected_rdma_libs[name]
            ) or (resolved_path in expected_provider_paths)
            require(
                allowed,
                f"{path} resolves {name} outside the base RDMA stack: {resolved}",
            )
        require(
            "stubs" not in resolved_path.parts, f"Stub library: {resolved}"
        )
    return linked


def verify_runtime(stack, sdk_version):
    dist = metadata.distribution("mooncake-transfer-engine")
    files = dist.files or ()
    require(
        not any(WHEEL_RDMA_LIBRARY.match(path.name) for path in files),
        "The installed wheel bundles part of the base RDMA stack",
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

    # Preload system libibverbs globally before dlopen'ing configured provider
    # plugins, deduplicating by resolved real path.
    ctypes.CDLL(stack["libibverbs.so.1"]["path"], mode=ctypes.RTLD_GLOBAL)
    seen_real_paths = set()
    verified_count = 0
    for provider_entry in stack["configured_providers"].values():
        provider = provider_entry["path"]
        if provider in seen_real_paths:
            continue
        seen_real_paths.add(provider)
        links = check_rdma_links(provider, stack)
        require(
            "libibverbs.so.1" in links,
            f"RDMA provider does not link verbs: {provider}",
        )
        ctypes.CDLL(provider)
        verified_count += 1
    require(verified_count >= 1, "No configured RDMA provider was verified")
    import_module("mooncake.engine")
    import_module("mooncake.store")
    print(
        f"PPU runtime libraries verified ({verified_count} configured RDMA "
        "provider(s)); no accelerator or RDMA device was used"
    )


def diff_rdma_stack(expected, current):
    return sorted(
        name
        for name in set(expected) | set(current)
        if expected.get(name) != current.get(name)
    )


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
    changed = diff_rdma_stack(expected, stack)
    require(not changed, f"PPU base RDMA files changed during build: {changed}")
    if not args.check_base:
        verify_runtime(stack, args.kvcs_version)


if __name__ == "__main__":
    main()

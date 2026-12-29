import tempfile
import unittest
from pathlib import Path
from unittest import mock

import verify_ppu_runtime as vpr


def _make_fake_stack(
    root: Path,
    provider_names,
    extra_abs_provider=None,
    unconfigured_providers=(),
    extra_ldconfig_libs=(),
):
    lib_dir = root / "usr" / "lib" / "x86_64-linux-gnu"
    verbs_dir = lib_dir / "libibverbs"
    cfg_dir = root / "etc" / "libibverbs.d"
    verbs_dir.mkdir(parents=True)
    cfg_dir.mkdir(parents=True)

    ldconfig_lines = []
    for soname in (*vpr.SYSTEM_LIBRARIES, *extra_ldconfig_libs):
        target = lib_dir / soname
        target.write_bytes(f"fake-{soname}".encode())
        ldconfig_lines.append(f"\t{soname} (libc6,x86-64) => {target}")

    for name in provider_names:
        so = verbs_dir / f"lib{name}-rdmav34.so"
        so.write_bytes(f"fake-provider-{name}".encode())
        (cfg_dir / f"{name}.driver").write_text(f"driver {name}\n")

    for name in unconfigured_providers:
        so = verbs_dir / f"lib{name}-rdmav34.so"
        so.write_bytes(f"fake-unconfigured-{name}".encode())

    if extra_abs_provider is not None:
        custom_dir = root / "opt" / "rdma" / "lib"
        custom_dir.mkdir(parents=True)
        so = custom_dir / f"lib{extra_abs_provider}-rdmav34.so"
        so.write_bytes(f"fake-custom-{extra_abs_provider}".encode())
        (cfg_dir / f"{extra_abs_provider}.driver").write_text(
            f"driver {custom_dir / f'lib{extra_abs_provider}'}\n"
        )

    return "\n".join(ldconfig_lines), cfg_dir, (verbs_dir,)


class VerifyPpuRuntimeTest(unittest.TestCase):
    def test_multi_provider_capture_configured_vs_unconfigured_and_diff(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            ldconfig, cfg_dir, extra_dirs = _make_fake_stack(
                root,
                ["erdma", "mlx5", "provider_a"],
                extra_abs_provider="provider_b",
                unconfigured_providers=("unused_vendor",),
            )
            stack = vpr.capture_rdma_stack(
                ldconfig_output=ldconfig,
                config_dir=cfg_dir,
                extra_provider_dirs=extra_dirs,
            )
            # All 5 provider .so files are snapshotted, while only the 4
            # configured by *.driver are marked for runtime dlopen checks.
            self.assertEqual(len(stack["providers"]), 5)
            self.assertEqual(len(stack["configured_providers"]), 4)
            self.assertEqual(len(stack["provider_configs"]), 4)
            self.assertEqual(vpr.diff_rdma_stack(stack, stack), [])

            # Mutating even an unconfigured provider must be detected.
            unused = next(
                Path(k) for k in stack["providers"] if "unused_vendor" in k
            )
            unused.write_bytes(b"tampered")
            mutated = vpr.capture_rdma_stack(
                ldconfig_output=ldconfig,
                config_dir=cfg_dir,
                extra_provider_dirs=extra_dirs,
            )
            self.assertEqual(vpr.diff_rdma_stack(stack, mutated), ["providers"])

            # Removing a driver config must be detected.
            (cfg_dir / "provider_a.driver").unlink()
            removed = vpr.capture_rdma_stack(
                ldconfig_output=ldconfig,
                config_dir=cfg_dir,
                extra_provider_dirs=extra_dirs,
            )
            diff = vpr.diff_rdma_stack(stack, removed)
            self.assertIn("provider_configs", diff)
            self.assertIn("configured_providers", diff)

    def test_symlink_provider_entry_deletion_is_detected(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            ldconfig, cfg_dir, extra_dirs = _make_fake_stack(root, ["erdma"])
            verbs_dir = extra_dirs[0]
            real_so = verbs_dir / "liberdma-rdmav34.so"
            alias_so = verbs_dir / "liberdma_alias-rdmav34.so"
            alias_so.symlink_to(real_so)

            before = vpr.capture_rdma_stack(
                ldconfig_output=ldconfig,
                config_dir=cfg_dir,
                extra_provider_dirs=extra_dirs,
            )
            self.assertIn(str(alias_so), before["providers"])

            alias_so.unlink()
            after = vpr.capture_rdma_stack(
                ldconfig_output=ldconfig,
                config_dir=cfg_dir,
                extra_provider_dirs=extra_dirs,
            )
            self.assertEqual(vpr.diff_rdma_stack(before, after), ["providers"])

    def test_missing_provider_or_config_fails(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            ldconfig, cfg_dir, extra_dirs = _make_fake_stack(root, [])
            with self.assertRaises(RuntimeError):
                vpr.capture_rdma_stack(
                    ldconfig_output=ldconfig,
                    config_dir=cfg_dir,
                    extra_provider_dirs=extra_dirs,
                )

    def test_wheel_rdma_library_regex(self):
        for forbidden in (
            "libibverbs.so.1",
            "libibverbs-deadbeef.so.1",
            "libnl-3.so.200",
            "libnl-route-3.so.200",
            "liberdma.so.1",
            "liberdma-rdmav34.so",
            "libmlx5-rdmav34.so",
            "libprovider_a-rdmav34-1234abcd.so",
            "libprovider_b-rdmav34.so",
        ):
            self.assertIsNotNone(vpr.WHEEL_RDMA_LIBRARY.match(forbidden), forbidden)

        for allowed in ("libkvcs.so.1", "libkvcs-0ea7cb7f.so.0.6.0", "libc.so.6"):
            self.assertIsNone(vpr.WHEEL_RDMA_LIBRARY.match(allowed), allowed)

    def test_check_rdma_links_accepts_system_liberdma_and_rejects_outside_stack(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            ldconfig, cfg_dir, extra_dirs = _make_fake_stack(
                root, ["erdma", "provider_a"], extra_ldconfig_libs=("liberdma.so.1",)
            )
            stack = vpr.capture_rdma_stack(
                ldconfig_output=ldconfig,
                config_dir=cfg_dir,
                extra_provider_dirs=extra_dirs,
            )
            verbs = stack["libibverbs.so.1"]["path"]
            liberdma = stack["rdma_libraries"]["liberdma.so.1"]["path"]
            prov = next(
                entry["path"]
                for k, entry in stack["providers"].items()
                if "provider_a" in k
            )
            good_ldd = (
                f"\tlibibverbs.so.1 => {verbs} (0x1)\n"
                f"\tliberdma.so.1 => {liberdma} (0x2)\n"
                f"\tlibprovider_a-rdmav34.so => {prov} (0x3)\n"
            )
            with mock.patch.object(
                vpr.subprocess, "check_output", return_value=good_ldd
            ):
                links = vpr.check_rdma_links(Path("/fake/engine.so"), stack)
            self.assertEqual(links["liberdma.so.1"], liberdma)

            bad_erdma = "\tliberdma.so.1 => /tmp/bundled/liberdma.so.1 (0x1)\n"
            with mock.patch.object(
                vpr.subprocess, "check_output", return_value=bad_erdma
            ):
                with self.assertRaises(RuntimeError):
                    vpr.check_rdma_links(Path("/fake/engine.so"), stack)


if __name__ == "__main__":
    unittest.main()

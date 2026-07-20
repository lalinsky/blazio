"""Build the native extension with Zig, then let setuptools package the wheel.

`zig` must be on PATH (in CI it is installed by mlugg/setup-zig; locally use a
system Zig or set $ZIG). The extension links no libpython; it is compiled for
the building interpreter's headers, so the wheel is CPython-version specific.
"""

import os
import shutil
import subprocess
import sys
import sysconfig

from setuptools import Extension, setup
from setuptools.command.build_ext import build_ext

HERE = os.path.dirname(os.path.abspath(__file__))


class ZigBuildExt(build_ext):
    def build_extension(self, ext):
        zig = os.environ.get("ZIG", "zig")
        optimize = os.environ.get("BLAZIO_ZIG_OPTIMIZE", "ReleaseFast")
        include = sysconfig.get_path("include")  # headers of the building interpreter
        cmd = [zig, "build", f"-Doptimize={optimize}", f"-Dpython-include={include}"]
        if sys.platform == "win32":
            import platform

            # Target the MSVC ABI: CPython on Windows is MSVC-built (we link its
            # python3xx.lib), and the MSVC headers avoid the MinGW secure-string
            # inline wrappers that Zig's translate-c cannot handle.
            arch = {"AMD64": "x86_64", "ARM64": "aarch64"}.get(platform.machine(), "x86_64")
            lib_dir = os.path.join(sys.base_prefix, "libs")
            lib_name = f"python{sys.version_info.major}{sys.version_info.minor}"
            cmd += [
                f"-Dtarget={arch}-windows-msvc",
                f"-Dpython-lib-dir={lib_dir}",
                f"-Dpython-lib={lib_name}",
            ]
            artifact = "_blazio.pyd"
        else:
            artifact = "_blazio.so"
        subprocess.check_call(cmd, cwd=HERE)
        built = os.path.join(HERE, "python", "blazio", artifact)
        dest = self.get_ext_fullpath(ext.name)
        os.makedirs(os.path.dirname(dest), exist_ok=True)
        shutil.copyfile(built, dest)


setup(
    ext_modules=[Extension("blazio._blazio", sources=[])],
    cmdclass={"build_ext": ZigBuildExt},
)

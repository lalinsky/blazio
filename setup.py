"""Build the native extension with Zig, then let setuptools package the wheel.

Zig comes from $ZIG or PATH when available (in CI it is installed by
mlugg/setup-zig); otherwise we fall back to the `ziglang` wheel, which is what
makes builds work where a toolchain can't be installed, i.e. inside the
manylinux containers cibuildwheel uses and when a user pip-installs the sdist.
The extension links no libpython; it is compiled for the building interpreter's
headers, so the wheel is CPython-version specific.
"""

import os
import platform
import shutil
import subprocess
import sys
import sysconfig

from setuptools import Extension, setup
from setuptools.command.build_ext import build_ext

HERE = os.path.dirname(os.path.abspath(__file__))


def _zig_cmd():
    """The Zig invocation: a system Zig if we have one, else the ziglang wheel."""
    zig = os.environ.get("ZIG")
    if zig:
        return [zig]
    if shutil.which("zig"):
        return ["zig"]
    return [sys.executable, "-m", "ziglang"]


class ZigBuildExt(build_ext):
    def build_extension(self, ext):
        optimize = os.environ.get("BLAZIO_ZIG_OPTIMIZE", "ReleaseFast")
        include = sysconfig.get_path("include")  # headers of the building interpreter
        # Build into our own temp prefix, so a build for one interpreter never
        # leaves an artifact where a build (or run) for another would find it.
        prefix = os.path.abspath(os.path.join(self.build_temp, "zig"))
        cmd = _zig_cmd() + ["build", f"-Doptimize={optimize}",
                            f"-Dpython-include={include}", "--prefix", prefix]
        if sys.platform == "win32":
            # Windows links the Python import library; point Zig at it.
            lib_dir = os.path.join(sys.base_prefix, "libs")
            lib_name = f"python{sys.version_info.major}{sys.version_info.minor}"
            cmd += [f"-Dpython-lib-dir={lib_dir}", f"-Dpython-lib={lib_name}"]
            artifact = "_blazio.pyd"
        else:
            artifact = "_blazio.so"
            if sys.platform == "darwin":
                # Zig targets the host's macOS version by default, which would
                # stamp the wheel with whatever macOS the build machine ran (and
                # trips delocate). Honor MACOSX_DEPLOYMENT_TARGET, as clang does.
                dep_target = os.environ.get("MACOSX_DEPLOYMENT_TARGET")
                if dep_target:
                    archflags = os.environ.get("ARCHFLAGS", "")
                    if "arm64" in archflags:
                        mach = "arm64"
                    elif "x86_64" in archflags:
                        mach = "x86_64"
                    else:
                        mach = platform.machine()
                    zig_arch = "aarch64" if mach == "arm64" else "x86_64"
                    cmd.append(f"-Dtarget={zig_arch}-macos.{dep_target}")
        subprocess.check_call(cmd, cwd=HERE)
        built = os.path.join(prefix, "lib", artifact)
        dest = self.get_ext_fullpath(ext.name)
        os.makedirs(os.path.dirname(dest), exist_ok=True)
        shutil.copyfile(built, dest)


setup(
    ext_modules=[Extension("blazio._blazio", sources=[])],
    cmdclass={"build_ext": ZigBuildExt},
)

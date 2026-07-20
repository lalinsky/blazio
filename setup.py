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
        subprocess.check_call(
            [zig, "build", f"-Doptimize={optimize}", f"-Dpython-include={include}"],
            cwd=HERE,
        )
        built = os.path.join(HERE, "python", "blazio", "_blazio.so")
        dest = self.get_ext_fullpath(ext.name)
        os.makedirs(os.path.dirname(dest), exist_ok=True)
        shutil.copyfile(built, dest)


setup(
    ext_modules=[Extension("blazio._blazio", sources=[])],
    cmdclass={"build_ext": ZigBuildExt},
)

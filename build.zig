const std = @import("std");

pub fn build(b: *std.Build) void {
    const target = b.standardTargetOptions(.{});
    const optimize = b.standardOptimizeOption(.{});
    const is_windows = target.result.os.tag == .windows;

    // Which interpreter to build against. The header path is asked of that
    // interpreter rather than hardcoded, so `zig build` cannot silently target a
    // different version than the one you run. -Dpython-include overrides it
    // outright; setup.py passes that for the interpreter pip is installing into.
    const python_exe = b.option(
        []const u8,
        "python",
        "Python interpreter to build against (default: python3)",
    ) orelse "python3";
    const python_include = b.option(
        []const u8,
        "python-include",
        "Path to the CPython development headers (dir containing Python.h)",
    ) orelse std.mem.trim(u8, b.run(&.{
        python_exe, "-c", "import sysconfig; print(sysconfig.get_path('include'))",
    }), " \t\r\n");

    // Windows must link the Python import library: unlike an ELF/Mach-O shared
    // object, a Windows DLL cannot leave the CPython symbols undefined for the
    // interpreter to resolve at load time. setup.py passes these on Windows.
    const python_lib_dir = b.option(
        []const u8,
        "python-lib-dir",
        "Directory holding the Python import library, e.g. <prefix>/libs (Windows)",
    );
    const python_lib = b.option(
        []const u8,
        "python-lib",
        "Python import library base name, e.g. python312 (Windows)",
    ) orelse "python3";

    const zio_dep = b.dependency("zio", .{
        .target = target,
        .optimize = optimize,
    });
    const zio_mod = zio_dep.module("zio");

    // Strip in release builds. ELF keeps DWARF inline in the .so, and without
    // this a ReleaseFast wheel ships several MB of debug info that no pip user
    // needs (Mach-O/PE keep debug in a sidecar, so only Linux was bloated).
    // Debug builds (the default for an editable dev install) keep their symbols.
    const strip = optimize != .Debug;

    const mod = b.createModule(.{
        .root_source_file = b.path("src/module.zig"),
        .target = target,
        .optimize = optimize,
        .link_libc = true,
        .strip = strip,
    });
    mod.addImport("zio", zio_mod);
    mod.addIncludePath(.{ .cwd_relative = python_include });
    if (is_windows) {
        if (python_lib_dir) |dir| mod.addLibraryPath(.{ .cwd_relative = dir });
        mod.linkSystemLibrary(python_lib, .{});
    }

    // CPython extension module: a shared library named `_blazio`. On Linux/macOS
    // the CPython symbols are resolved from the interpreter at import time, so we
    // leave them undefined; on Windows they come from the import library above.
    const lib = b.addLibrary(.{
        .name = "_blazio",
        .root_module = mod,
        .linkage = .dynamic,
    });
    if (!is_windows) lib.linker_allow_shlib_undefined = true;

    // Install under the prefix (zig-out/lib by default) with the suffix CPython
    // expects and no `lib` prefix. Deliberately NOT into python/blazio: that is
    // one shared, untagged file, and since setup.py drives this same build for
    // whichever interpreter pip is installing into, writing there lets one
    // install leave a wrong-ABI extension behind for another to pick up. setup.py
    // passes --prefix and copies to its own build dir; for a working tree, an
    // editable install puts a properly ABI-tagged copy in the package dir.
    const ext_name = if (is_windows) "_blazio.pyd" else "_blazio.so";
    const install = b.addInstallFileWithDir(lib.getEmittedBin(), .lib, ext_name);
    b.getInstallStep().dependOn(&install.step);
}

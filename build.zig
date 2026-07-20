const std = @import("std");

pub fn build(b: *std.Build) void {
    const target = b.standardTargetOptions(.{});
    const optimize = b.standardOptimizeOption(.{});
    const is_windows = target.result.os.tag == .windows;

    // Where to find Python.h. Defaults to the system CPython 3.12 headers;
    // override with -Dpython-include=/path (e.g. from `python3-config --includes`).
    const python_include = b.option(
        []const u8,
        "python-include",
        "Path to the CPython development headers (dir containing Python.h)",
    ) orelse "/usr/include/python3.12";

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

    const mod = b.createModule(.{
        .root_source_file = b.path("src/module.zig"),
        .target = target,
        .optimize = optimize,
        .link_libc = true,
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

    // Install with the suffix CPython expects (`.pyd` on Windows, `.so`
    // elsewhere), no `lib` prefix, dropped into the package dir so the built
    // extension imports as `blazio._blazio`.
    const ext_name = if (is_windows) "_blazio.pyd" else "_blazio.so";
    const install = b.addInstallFileWithDir(
        lib.getEmittedBin(),
        .{ .custom = "../python/blazio" },
        ext_name,
    );
    b.getInstallStep().dependOn(&install.step);
}

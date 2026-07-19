const std = @import("std");

pub fn build(b: *std.Build) void {
    const target = b.standardTargetOptions(.{});
    const optimize = b.standardOptimizeOption(.{});

    // Where to find Python.h. Defaults to the system CPython 3.12 headers;
    // override with -Dpython-include=/path (e.g. from `python3-config --includes`).
    const python_include = b.option(
        []const u8,
        "python-include",
        "Path to the CPython development headers (dir containing Python.h)",
    ) orelse "/usr/include/python3.12";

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

    // CPython extension module: a shared library named `_zioloop.so`.
    // We do NOT link libpython; its symbols are resolved from the interpreter
    // at import time, so we allow undefined symbols in the shared object.
    const lib = b.addLibrary(.{
        .name = "_zioloop",
        .root_module = mod,
        .linkage = .dynamic,
    });
    lib.linker_allow_shlib_undefined = true;

    // Install as `_zioloop.so` (no `lib` prefix) so CPython can import it,
    // dropped straight into the python package dir for `import zioloop`.
    const install = b.addInstallFileWithDir(
        lib.getEmittedBin(),
        .{ .custom = "../python/zioloop" },
        "_zioloop.so",
    );
    b.getInstallStep().dependOn(&install.step);
}

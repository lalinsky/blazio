//! blazio: a CPython asyncio event loop backed by zio.ev (io_uring/epoll).
//!
//! The native object owns a standalone `ev.Loop` (no zio fiber runtime) and
//! runs single-threaded on the Python/GIL thread: we drive `ev.Loop.tick()`
//! ourselves, so completion callbacks touch CPython directly with no
//! cross-thread marshaling.
//!
//! This file implements the hot path (call_soon, the ready-queue drain,
//! run_forever). The non-hot asyncio-compat glue (run_until_complete,
//! create_task, create_future, exception handling) lives in the Python
//! `EventLoop` subclass in python/blazio/_loop.py.

const std = @import("std");
const builtin = @import("builtin");
const zio = @import("zio");
const ev = zio.ev;
const Timeout = zio.Timeout;
const Duration = zio.Duration;
const Timestamp = zio.Timestamp;
const osnet = zio.os.net;
const zfs = zio.os.fs;
const iovec = zio.os.iovec;
const iovec_const = zio.os.iovec_const;

const c = @cImport({
    @cDefine("PY_SSIZE_T_CLEAN", "1");
    if (builtin.os.tag == .windows) {
        // Optimized Zig builds define _FORTIFY_SOURCE, which activates MinGW's
        // fortify inline wrappers (__mingw_call_wcscat/wcscpy); Zig's translate-c
        // then rejects them with "unused local constant". Turn fortify off for
        // the header translation (CPython doesn't depend on it).
        @cDefine("_FORTIFY_SOURCE", "0");
    }
    @cInclude("Python.h");
});

/// libc allocator: we already link libc for CPython, and it's thread-safe.
const gpa = std.heap.c_allocator;

const is_windows = builtin.os.tag == .windows;

// Python passes OS fds/handles as plain ints. On POSIX zio's fd_t/handle types
// are ints; on Windows they are SOCKET/HANDLE pointers. These convert between
// the two. NOTE: reinterpreting an int as a Windows FILE or PROCESS handle is
// only valid for sockets; sendfile (file) and subprocess (process) on Windows
// still need _get_osfhandle / OpenProcess, which are not wired up yet.
inline fn handleFromInt(comptime T: type, v: anytype) T {
    return if (is_windows) @ptrFromInt(@as(usize, @intCast(v))) else @intCast(v);
}
inline fn intFromHandle(fd: anytype) u64 {
    return if (is_windows) @intFromPtr(fd) else @intCast(fd);
}
// Advance an iovec/iovec_const into a partially-consumed buffer, using the
// right field names (`base` on POSIX, `buf` on Windows' WSABUF).
inline fn iovAdvance(iov: anytype, n: usize) void {
    if (is_windows) {
        iov.buf += n;
        iov.len -= @intCast(n);
    } else {
        iov.base += n;
        iov.len -= n;
    }
}

// On IOCP (Windows) an overlapped op posts completions only if the socket is
// associated with the loop's completion port. zio associates sockets it creates
// (net_open) or accepts, but not the external Python sockets blazio runs sock_*
// on, so associate them here. Idempotent: an already-associated socket errors,
// which we ignore. No-op on the poll/uring backends. A transport associates
// once at construction, so its hot-path NetRecv/NetSend pay nothing per op.
inline fn iocpAssociate(rt: *Runtime, fd: osnet.fd_t) void {
    if (comptime zio.ev.backend == .iocp) {
        rt.loop.backend.postProcessFileHandle(@ptrCast(fd)) catch {};
    }
}

// Maps a CRT file descriptor to its underlying Windows HANDLE.
extern "c" fn _get_osfhandle(fd: c_int) callconv(.c) isize;

// Convert a Python file descriptor to a native file handle. On POSIX the fd is
// the handle; on Windows Python hands us a CRT fd, but the OS file APIs (e.g.
// TransmitFile behind NetSendFile) need the real HANDLE.
inline fn fileHandleFromInt(v: anytype) zfs.fd_t {
    if (is_windows) {
        return @ptrFromInt(@as(usize, @bitCast(_get_osfhandle(@intCast(v)))));
    }
    return @intCast(v);
}

// Module-level globals, initialized in PyInit__blazio.
var handle_type: ?*c.PyObject = null; // our native Handle type
var str_create_future: ?*c.PyObject = null; // interned "create_future"
var str_set_result: ?*c.PyObject = null; // interned "set_result"
var str_set_exception: ?*c.PyObject = null; // interned "set_exception"
var str_cancelled: ?*c.PyObject = null; // interned "cancelled" (Future method)
var str_call_exception_handler: ?*c.PyObject = null; // interned "call_exception_handler"
var str_loop: ?*c.PyObject = null; // interned "loop"

// Native asyncio.Future subclass for socket ops: carries the pending op's
// ev.Completion so cancel() can abort the in-flight io_uring operation.
var sockfuture_type: ?*c.PyObject = null;
var sockfuture_offset: usize = 0; // byte offset of our completion field
var future_cancel_super: ?*c.PyObject = null; // asyncio.Future.cancel (base)
var sockfuture_kwnames: ?*c.PyObject = null; // ("loop",) for vectorcall

// ---------------------------------------------------------------------------
// Runtime: everything with Zig-native layout lives here, off the PyObject.
// ---------------------------------------------------------------------------

const Runtime = struct {
    loop: ev.Loop,
    /// Worker pool for file ops the backend can't do natively (truncate on
    /// io_uring; every file op on kqueue/IOCP). Lazy: no threads spawn until an
    /// op is delegated, so the Linux fast paths never touch it.
    thread_pool: ev.ThreadPool = undefined,
    /// FIFO of scheduled Handle objects (owned strong refs).
    ready: std.ArrayListUnmanaged(?*c.PyObject) = .empty,
    /// Index of the next handle to run; consumed prefix is compacted away
    /// once per run_forever iteration.
    ready_head: usize = 0,
    running: bool = false,
    stopping: bool = false,
    /// Transports with buffered writes, flushed once at the end of each
    /// run_forever iteration so a response's writes coalesce into one send.
    flush_head: ?*TransportState = null,
    /// Persistent add_reader/add_writer watchers, keyed by (fd, direction).
    pollers: std.AutoHashMapUnmanaged(u64, *PollOp) = .empty,
    /// Doubly-linked list of live native transports, so close() can drain any
    /// still holding in-flight ops (linked per connection, not per op).
    live_transports: ?*TransportState = null,
    /// Set while the loop is tearing down (closeRuntime): a transport then closes
    /// its fd with a plain close instead of NetClose, since the whole socket
    /// registration table dies with the loop and no reused fd can collide.
    closing: bool = false,
};

const LoopObject = extern struct {
    ob_base: c.PyObject,
    rt: ?*Runtime, // null once closed
};

fn rtOf(self_obj: ?*c.PyObject) ?*Runtime {
    const self: *LoopObject = @ptrCast(@alignCast(self_obj));
    return self.rt;
}

// ---------------------------------------------------------------------------
// Native Handle
//
// A C replacement for asyncio.Handle / TimerHandle. Every entry in the ready
// queue is one of these, so the drain checks a C `cancelled` field and calls
// runHandle() directly instead of doing an attribute lookup plus a bound-method
// call per callback. call_soon and the timers all create these.
// ---------------------------------------------------------------------------

const HandleObject = extern struct {
    ob_base: c.PyObject,
    callback: ?*c.PyObject, // strong; null after cancel
    args: ?*c.PyObject, // strong tuple; null after cancel
    context: ?*c.PyObject, // strong contextvars.Context; null after cancel
    loop: ?*c.PyObject, // strong; needed for call_exception_handler
    when_val: f64, // for TimerHandle.when(); 0 for call_soon handles
    cancelled: bool,
    timer_op: ?*anyopaque, // *TimerOp for a timer handle, else null; enables eager cancel
};

// Handle freelist: reuse freed Handle objects instead of malloc/free per
// call_soon (like uvloop's @cython.freelist). GIL-protected. A "freelisted"
// object keeps its type reference and GC head; it is just untracked and its
// refcount reset on reuse.
const handle_freelist_max = 512;
var handle_freelist: [handle_freelist_max]*HandleObject = undefined;
var handle_freelist_len: usize = 0;

/// Create a Handle. Increfs callback/args/loop; STEALS the `context` ref
/// (pass an owned reference — copy_current for call_soon, or an increfed
/// caller-provided context).
fn newHandle(
    callback: ?*c.PyObject,
    args: ?*c.PyObject,
    loop: ?*c.PyObject,
    context: ?*c.PyObject,
    when_val: f64,
) ?*HandleObject {
    var self: *HandleObject = undefined;
    if (handle_freelist_len > 0) {
        handle_freelist_len -= 1;
        self = handle_freelist[handle_freelist_len];
        c.Py_SET_REFCNT(@ptrCast(self), 1);
        c.PyObject_GC_Track(@ptrCast(self)); // it was untracked when freed
    } else {
        const obj = c.PyType_GenericAlloc(@ptrCast(handle_type), 0) orelse {
            if (context) |x| c.Py_DecRef(x);
            return null;
        };
        self = @ptrCast(@alignCast(obj));
    }
    if (callback) |x| c.Py_IncRef(x);
    if (args) |x| c.Py_IncRef(x);
    if (loop) |x| c.Py_IncRef(x);
    self.callback = callback;
    self.args = args;
    self.loop = loop;
    self.context = context;
    self.when_val = when_val;
    self.cancelled = false;
    self.timer_op = null;
    return self;
}

/// The `context` for a new handle: the caller-provided one (increfed) or a
/// copy of the current context, matching asyncio.Handle semantics. Returns an
/// owned ref, or null with a Python error set.
fn handleContext(kwargs: ?*c.PyObject) ?*c.PyObject {
    if (kwargs) |kw| {
        if (c.PyDict_GetItemString(kw, "context")) |ctx| {
            if (ctx != borrowNone()) {
                c.Py_IncRef(ctx);
                return ctx;
            }
        }
    }
    return c.PyContext_CopyCurrent(); // owned ref (may be null on error)
}

/// Run the callback in its context. Returns 0 normally (ordinary exceptions
/// are routed to loop.call_exception_handler), -1 if a BaseException
/// (SystemExit/KeyboardInterrupt) must propagate out of run_forever.
fn runHandle(self: *HandleObject) c_int {
    const callback = self.callback orelse return 0;
    const args = self.args orelse return 0;

    if (self.context) |ctx| {
        if (c.PyContext_Enter(ctx) < 0) return -1;
        const res = c.PyObject_Call(callback, args, null);
        _ = c.PyContext_Exit(ctx);
        if (res) |r| {
            c.Py_DecRef(r);
            return 0;
        }
    } else {
        const res = c.PyObject_Call(callback, args, null);
        if (res) |r| {
            c.Py_DecRef(r);
            return 0;
        }
    }
    return onCallbackError(self);
}

fn onCallbackError(self: *HandleObject) c_int {
    const exc = c.PyErr_GetRaisedException() orelse return 0;
    if (c.PyErr_GivenExceptionMatches(exc, c.PyExc_SystemExit) != 0 or
        c.PyErr_GivenExceptionMatches(exc, c.PyExc_KeyboardInterrupt) != 0)
    {
        c.PyErr_SetRaisedException(exc); // propagate (consumes ref)
        return -1;
    }
    reportCallbackException(self, exc);
    c.Py_DecRef(exc);
    return 0;
}

fn reportCallbackException(self: *HandleObject, exc: *c.PyObject) void {
    const loop = self.loop orelse return;
    const dict = c.PyDict_New() orelse {
        c.PyErr_Clear();
        return;
    };
    defer c.Py_DecRef(dict);
    if (c.PyUnicode_FromFormat("Exception in callback %R", self.callback)) |msg| {
        _ = c.PyDict_SetItemString(dict, "message", msg);
        c.Py_DecRef(msg);
    }
    _ = c.PyDict_SetItemString(dict, "exception", exc);
    _ = c.PyDict_SetItemString(dict, "handle", @ptrCast(self));
    const r = c.PyObject_CallMethodOneArg(loop, str_call_exception_handler, dict);
    if (r == null) c.PyErr_WriteUnraisable(loop) else c.Py_DecRef(r);
}

fn handleTraverse(self_obj: ?*c.PyObject, visit: c.visitproc, arg: ?*anyopaque) callconv(.c) c_int {
    const self: *HandleObject = @ptrCast(@alignCast(self_obj));
    if (self.callback) |x| {
        const r = visit.?(x, arg);
        if (r != 0) return r;
    }
    if (self.args) |x| {
        const r = visit.?(x, arg);
        if (r != 0) return r;
    }
    if (self.context) |x| {
        const r = visit.?(x, arg);
        if (r != 0) return r;
    }
    if (self.loop) |x| {
        const r = visit.?(x, arg);
        if (r != 0) return r;
    }
    return 0;
}

/// Py_CLEAR: null the field first, then drop the old ref (reentrancy-safe).
fn clearRef(field: *?*c.PyObject) void {
    const old = field.*;
    field.* = null;
    if (old) |x| c.Py_DecRef(x);
}

fn handleClear(self_obj: ?*c.PyObject) callconv(.c) c_int {
    const self: *HandleObject = @ptrCast(@alignCast(self_obj));
    clearRef(&self.callback);
    clearRef(&self.args);
    clearRef(&self.context);
    clearRef(&self.loop);
    return 0;
}

fn handleDealloc(self_obj: ?*c.PyObject) callconv(.c) void {
    c.PyObject_GC_UnTrack(self_obj);
    const self: *HandleObject = @ptrCast(@alignCast(self_obj));
    clearRef(&self.callback);
    clearRef(&self.args);
    clearRef(&self.context);
    clearRef(&self.loop);
    if (handle_freelist_len < handle_freelist_max) {
        // Retain the object (memory, GC head, and its type ref) for reuse.
        handle_freelist[handle_freelist_len] = self;
        handle_freelist_len += 1;
        return;
    }
    const tp = c.Py_TYPE(self_obj);
    const free_fn: c.freefunc = @ptrCast(@alignCast(c.PyType_GetSlot(tp, c.Py_tp_free)));
    free_fn.?(self_obj);
    c.Py_DecRef(@ptrCast(tp));
}

fn handleCancel(self_obj: ?*c.PyObject, ignored: ?*c.PyObject) callconv(.c) ?*c.PyObject {
    _ = ignored;
    const self: *HandleObject = @ptrCast(@alignCast(self_obj));
    if (!self.cancelled) {
        self.cancelled = true;
        // Eagerly tear down a timer: remove it from zio's timer heap (so
        // cancelled far-future timers don't accumulate) and free its op. Only
        // while still armed -- once it has fired, its completion is queued for
        // dispatch, clearTimer is a no-op, and timerFired owns the cleanup.
        if (self.timer_op) |op_ptr| {
            const op: *TimerOp = @ptrCast(@alignCast(op_ptr));
            if (op.timer.c.state == .running) {
                op.rt.loop.clearTimer(&op.timer);
                if (op.handle) |h| c.Py_DecRef(h); // the op's ref to this handle
                gpa.destroy(op);
            }
            self.timer_op = null;
        }
        clearRef(&self.callback);
        clearRef(&self.args);
        clearRef(&self.context);
    }
    return newNone();
}

fn handleCancelled(self_obj: ?*c.PyObject, ignored: ?*c.PyObject) callconv(.c) ?*c.PyObject {
    _ = ignored;
    const self: *HandleObject = @ptrCast(@alignCast(self_obj));
    return c.PyBool_FromLong(@intFromBool(self.cancelled));
}

fn handleRun(self_obj: ?*c.PyObject, ignored: ?*c.PyObject) callconv(.c) ?*c.PyObject {
    _ = ignored;
    const self: *HandleObject = @ptrCast(@alignCast(self_obj));
    if (runHandle(self) < 0) return null;
    return newNone();
}

fn handleWhen(self_obj: ?*c.PyObject, ignored: ?*c.PyObject) callconv(.c) ?*c.PyObject {
    _ = ignored;
    const self: *HandleObject = @ptrCast(@alignCast(self_obj));
    return c.PyFloat_FromDouble(self.when_val);
}

var handle_methods = [_]c.PyMethodDef{
    .{ .ml_name = "cancel", .ml_meth = handleCancel, .ml_flags = c.METH_NOARGS, .ml_doc = "Cancel the callback." },
    .{ .ml_name = "cancelled", .ml_meth = handleCancelled, .ml_flags = c.METH_NOARGS, .ml_doc = "Return whether the callback was cancelled." },
    .{ .ml_name = "_run", .ml_meth = handleRun, .ml_flags = c.METH_NOARGS, .ml_doc = "Run the callback." },
    .{ .ml_name = "when", .ml_meth = handleWhen, .ml_flags = c.METH_NOARGS, .ml_doc = "Return the scheduled time (TimerHandle compat)." },
    .{ .ml_name = null, .ml_meth = null, .ml_flags = 0, .ml_doc = null },
};

var handle_slots = [_]c.PyType_Slot{
    .{ .slot = c.Py_tp_dealloc, .pfunc = @constCast(@ptrCast(&handleDealloc)) },
    .{ .slot = c.Py_tp_traverse, .pfunc = @constCast(@ptrCast(&handleTraverse)) },
    .{ .slot = c.Py_tp_clear, .pfunc = @constCast(@ptrCast(&handleClear)) },
    .{ .slot = c.Py_tp_methods, .pfunc = @ptrCast(&handle_methods) },
    .{ .slot = 0, .pfunc = null },
};

var handle_spec = c.PyType_Spec{
    .name = "_blazio.Handle",
    .basicsize = @sizeOf(HandleObject),
    .itemsize = 0,
    .flags = c.Py_TPFLAGS_DEFAULT | c.Py_TPFLAGS_HAVE_GC,
    .slots = &handle_slots,
};

// ---------------------------------------------------------------------------
// Lifecycle
// ---------------------------------------------------------------------------

fn loopInit(self_obj: ?*c.PyObject, args: ?*c.PyObject, kwds: ?*c.PyObject) callconv(.c) c_int {
    _ = args;
    _ = kwds;
    const self: *LoopObject = @ptrCast(@alignCast(self_obj));
    const rt = gpa.create(Runtime) catch {
        _ = c.PyErr_NoMemory();
        return -1;
    };
    rt.* = .{ .loop = undefined };
    rt.thread_pool.init(gpa, .{}) catch {
        gpa.destroy(rt);
        _ = c.PyErr_SetString(c.PyExc_RuntimeError, "failed to initialize thread pool");
        return -1;
    };
    rt.loop.init(.{
        .allocator = gpa,
        .do_not_call_callbacks = true,
        .thread_pool = &rt.thread_pool,
    }) catch {
        rt.thread_pool.deinit();
        gpa.destroy(rt);
        _ = c.PyErr_SetString(c.PyExc_RuntimeError, "failed to initialize zio.ev loop");
        return -1;
    };
    self.rt = rt;
    return 0;
}

fn closeRuntime(self: *LoopObject) void {
    const rt = self.rt orelse return;
    rt.closing = true; // transports now plain-close fds (see transportBeginFinish)
    // Drain live transports: abort each (cancelling its in-flight recv/send)
    // and tick until the cancellations are reaped, so connection_lost runs
    // (releasing pins, closing fds, dropping Python refs) instead of leaking.
    if (rt.live_transports != null) {
        var node = rt.live_transports;
        while (node) |st| {
            node = st.live_next;
            // fd_closing transports are already waiting on their NetClose; the
            // drain loop below finalizes them when it completes. The rest get
            // their in-flight recv/send cancelled.
            if (!st.conn_lost_called and !st.fd_closing) transportForceAbort(st);
        }
        // Tick until every transport has finalized (cancellations reaped and any
        // in-flight NetClose completed), so nothing leaks.
        var guard: usize = 0;
        while (rt.live_transports != null and guard < 4096) : (guard += 1) {
            _ = rt.loop.tick(false) catch break;
            while (rt.loop.nextDispatched()) |comp| comp.call(&rt.loop);
        }
    }
    // Balance the ref each queued flush holds and drop the back-pointers before
    // the Runtime is freed.
    while (rt.flush_head) |st| {
        rt.flush_head = st.flush_next;
        st.flush_next = null;
        st.flush_queued = false;
        c.Py_DecRef(st.selfobj);
    }
    // Drop any handles still queued.
    for (rt.ready.items[rt.ready_head..]) |h| c.Py_DecRef(h);
    rt.ready.deinit(gpa);
    // Free readiness watchers and their callback refs.
    var poll_it = rt.pollers.valueIterator();
    while (poll_it.next()) |op| pollOpFree(op.*);
    rt.pollers.deinit(gpa);
    // Raw sock ops on suspended tasks are not reaped: their op struct and one
    // Future ref leak (the task itself leaks too). Like stdlib asyncio, close()
    // expects tasks cancelled first; a clean run_until_complete leaves nothing.
    // Join the pool's workers while the loop is still alive: a worker's
    // completion callback wakes the owning loop, so the loop must outlive the
    // threads (matches zio's runtime shutdown). stop() joins; deinit() frees.
    rt.thread_pool.stop();
    rt.loop.deinit();
    rt.thread_pool.deinit();
    gpa.destroy(rt);
    self.rt = null;
}

fn loopDealloc(self_obj: ?*c.PyObject) callconv(.c) void {
    const self: *LoopObject = @ptrCast(@alignCast(self_obj));
    closeRuntime(self);
    const tp = c.Py_TYPE(self_obj);
    const free_fn: c.freefunc = @ptrCast(@alignCast(c.PyType_GetSlot(tp, c.Py_tp_free)));
    free_fn.?(self_obj);
    c.Py_DecRef(@ptrCast(tp));
}

fn loopClose(self_obj: ?*c.PyObject, ignored: ?*c.PyObject) callconv(.c) ?*c.PyObject {
    _ = ignored;
    const self: *LoopObject = @ptrCast(@alignCast(self_obj));
    if (self.rt) |rt| {
        if (rt.running) {
            _ = c.PyErr_SetString(c.PyExc_RuntimeError, "Cannot close a running event loop");
            return null;
        }
    }
    closeRuntime(self);
    return newNone();
}

// ---------------------------------------------------------------------------
// Scheduling
// ---------------------------------------------------------------------------

/// Reject the common `call_soon(some_coroutine())` mistake, matching stdlib
/// asyncio's _check_callback (which raises TypeError). Returns true (with a
/// Python error set) if the callback is a coroutine object.
fn rejectCoroutine(callback: ?*c.PyObject, where: [*c]const u8) bool {
    if (c.PyCoro_CheckExact(callback) != 0) {
        _ = c.PyErr_Format(c.PyExc_TypeError, "coroutines cannot be used with %s()", where);
        return true;
    }
    return false;
}

/// call_soon(callback, *args, context=None) -> Handle
fn loopCallSoon(self_obj: ?*c.PyObject, args: ?*c.PyObject, kwargs: ?*c.PyObject) callconv(.c) ?*c.PyObject {
    const rt = rtOf(self_obj) orelse return closedError();

    const nargs = c.PyTuple_Size(args);
    if (nargs < 1) {
        _ = c.PyErr_SetString(c.PyExc_TypeError, "call_soon() requires a callback");
        return null;
    }
    const callback = c.PyTuple_GetItem(args, 0); // borrowed
    if (rejectCoroutine(callback, "call_soon")) return null;
    const cbargs = c.PyTuple_GetSlice(args, 1, nargs) orelse return null; // new tuple
    defer c.Py_DecRef(cbargs);

    const ctx = handleContext(kwargs) orelse return null; // owned
    const handle: ?*c.PyObject = @ptrCast(newHandle(callback, cbargs, self_obj, ctx, 0) orelse return null);

    rt.ready.append(gpa, handle) catch {
        c.Py_DecRef(handle);
        _ = c.PyErr_NoMemory();
        return null;
    };
    c.Py_IncRef(handle); // one ref for the queue, one returned to the caller
    return handle;
}

/// call_soon_threadsafe(callback, *args, context=None) -> Handle
/// Same as call_soon (the caller holds the GIL, so the ready queue append is
/// safe), plus wake the loop so a blocking poll returns and runs the handle.
fn loopCallSoonThreadsafe(self_obj: ?*c.PyObject, args: ?*c.PyObject, kwargs: ?*c.PyObject) callconv(.c) ?*c.PyObject {
    const handle = loopCallSoon(self_obj, args, kwargs);
    if (handle != null) {
        if (rtOf(self_obj)) |rt| rt.loop.wake(); // thread-safe; breaks a blocking tick
    }
    return handle;
}

// ---------------------------------------------------------------------------
// Timers (call_later / call_at) backed by ev.Timer
// ---------------------------------------------------------------------------

const TimerOp = struct {
    timer: ev.Timer,
    handle: ?*c.PyObject, // strong ref to the native Handle
    rt: *Runtime,
};

/// Fired inside ev.Loop.tick() on the Python/GIL thread, so touching CPython
/// here needs no extra synchronization.
fn timerFired(loop_ptr: *ev.Loop, comp: *ev.Completion) void {
    _ = loop_ptr;
    const op: *TimerOp = @ptrCast(@alignCast(comp.userdata.?));
    const handle = op.handle.?;
    @as(*HandleObject, @ptrCast(@alignCast(handle))).timer_op = null; // op is about to be freed
    const timer = comp.cast(ev.Timer);
    if (timer.getResult()) |_| {
        // Hand the timer's handle to the ready queue; it runs (and the
        // cancelled check applies) on the next drain iteration.
        op.rt.ready.append(gpa, handle) catch {
            c.Py_DecRef(handle);
        };
    } else |_| {
        // Canceled at the ev level: drop the handle.
        c.Py_DecRef(handle);
    }
    gpa.destroy(op);
}

fn secondsToNanos(seconds: f64) u64 {
    const ns = seconds * 1_000_000_000.0;
    if (ns <= 0) return 0;
    if (ns >= @as(f64, @floatFromInt(std.math.maxInt(u64)))) return std.math.maxInt(u64);
    return @intFromFloat(ns);
}

/// `ctx` is an owned context ref (stolen by the created handle).
fn armTimer(
    self_obj: ?*c.PyObject,
    rt: *Runtime,
    when: f64,
    timeout: Timeout,
    callback: ?*c.PyObject,
    cbargs: ?*c.PyObject,
    ctx: ?*c.PyObject,
) ?*c.PyObject {
    const handle: ?*c.PyObject = @ptrCast(newHandle(callback, cbargs, self_obj, ctx, when) orelse return null);

    const op = gpa.create(TimerOp) catch {
        c.Py_DecRef(handle);
        _ = c.PyErr_NoMemory();
        return null;
    };
    op.* = .{ .timer = ev.Timer.init(timeout), .handle = handle, .rt = rt };
    op.timer.c.callback = timerFired;
    op.timer.c.userdata = op;
    @as(*HandleObject, @ptrCast(@alignCast(handle))).timer_op = op; // enable eager cancel
    rt.loop.setTimer(&op.timer, timeout);

    c.Py_IncRef(handle); // one ref for the TimerOp, one returned to the caller
    return handle;
}

/// call_later(delay, callback, *args, context=None) -> TimerHandle
fn loopCallLater(self_obj: ?*c.PyObject, args: ?*c.PyObject, kwargs: ?*c.PyObject) callconv(.c) ?*c.PyObject {
    const rt = rtOf(self_obj) orelse return closedError();
    const nargs = c.PyTuple_Size(args);
    if (nargs < 2) {
        _ = c.PyErr_SetString(c.PyExc_TypeError, "call_later() requires (delay, callback, ...)");
        return null;
    }
    var delay = c.PyFloat_AsDouble(c.PyTuple_GetItem(args, 0));
    if (c.PyErr_Occurred() != null) return null;
    if (delay < 0) delay = 0;

    const callback = c.PyTuple_GetItem(args, 1);
    if (rejectCoroutine(callback, "call_later")) return null;
    const cbargs = c.PyTuple_GetSlice(args, 2, nargs) orelse return null;
    defer c.Py_DecRef(cbargs);

    rt.loop.state.updateNow();
    const now_s = @as(f64, @floatFromInt(rt.loop.now().toNanoseconds())) / 1_000_000_000.0;
    const timeout = Timeout{ .duration = Duration.fromNanoseconds(secondsToNanos(delay)) };
    const ctx = handleContext(kwargs) orelse return null;
    return armTimer(self_obj, rt, now_s + delay, timeout, callback, cbargs, ctx);
}

/// call_at(when, callback, *args, context=None) -> TimerHandle
fn loopCallAt(self_obj: ?*c.PyObject, args: ?*c.PyObject, kwargs: ?*c.PyObject) callconv(.c) ?*c.PyObject {
    const rt = rtOf(self_obj) orelse return closedError();
    const nargs = c.PyTuple_Size(args);
    if (nargs < 2) {
        _ = c.PyErr_SetString(c.PyExc_TypeError, "call_at() requires (when, callback, ...)");
        return null;
    }
    const when = c.PyFloat_AsDouble(c.PyTuple_GetItem(args, 0));
    if (c.PyErr_Occurred() != null) return null;

    const callback = c.PyTuple_GetItem(args, 1);
    if (rejectCoroutine(callback, "call_at")) return null;
    const cbargs = c.PyTuple_GetSlice(args, 2, nargs) orelse return null;
    defer c.Py_DecRef(cbargs);

    const timeout = Timeout{ .deadline = Timestamp.fromNanoseconds(secondsToNanos(when)) };
    const ctx = handleContext(kwargs) orelse return null;
    return armTimer(self_obj, rt, when, timeout, callback, cbargs, ctx);
}

/// asyncio's TimerHandle base calls this to notify the loop of a cancel. Our
/// native Handle cancels itself directly (see handleCancel), so this is a no-op.
fn loopTimerHandleCancelled(self_obj: ?*c.PyObject, handle: ?*c.PyObject) callconv(.c) ?*c.PyObject {
    _ = self_obj;
    _ = handle;
    return newNone();
}

// ---------------------------------------------------------------------------
// Socket operations backed by ev Net completions
//
// Each native op allocates a small struct that owns its ev completion, a
// strong ref to the result Future, and any buffers/addresses the completion
// points at. The completion callback runs inside tick() on the GIL thread, so
// it resolves the Future directly and then frees the op.
// ---------------------------------------------------------------------------

/// Resolve `fut` with `value` unless it was cancelled (borrows `value`).
fn futureSetResult(fut: ?*c.PyObject, value: ?*c.PyObject) void {
    if (futureCancelled(fut)) return;
    const r = c.PyObject_CallMethodOneArg(fut, str_set_result, value);
    if (r == null) c.PyErr_WriteUnraisable(fut) else c.Py_DecRef(r);
}

/// The most specific Python exception class for a zig error, so callers can
/// `except FileNotFoundError` / `except ConnectionResetError` as they would with
/// stdlib asyncio. Shared by the socket, file, and transport paths.
fn pyExcTypeForZigError(err: anyerror) *c.PyObject {
    return switch (err) {
        error.ConnectionResetByPeer => c.PyExc_ConnectionResetError,
        error.BrokenPipe => c.PyExc_BrokenPipeError,
        error.ConnectionRefused => c.PyExc_ConnectionRefusedError,
        error.ConnectionAborted => c.PyExc_ConnectionAbortedError,
        error.ConnectionTimedOut => c.PyExc_TimeoutError,
        error.FileNotFound => c.PyExc_FileNotFoundError,
        error.PathAlreadyExists => c.PyExc_FileExistsError,
        error.AccessDenied, error.PermissionDenied => c.PyExc_PermissionError,
        error.IsDir => c.PyExc_IsADirectoryError,
        error.NotDir => c.PyExc_NotADirectoryError,
        else => c.PyExc_OSError,
    };
}

/// Fail `fut` with the mapped exception carrying the zig error name, unless
/// cancelled.
fn futureSetZigError(fut: ?*c.PyObject, err: anyerror) void {
    if (futureCancelled(fut)) return;
    const msg = c.PyUnicode_FromString(@errorName(err)) orelse {
        c.PyErr_WriteUnraisable(fut);
        return;
    };
    defer c.Py_DecRef(msg);
    const exc = c.PyObject_CallFunctionObjArgs(pyExcTypeForZigError(err), msg, @as(?*c.PyObject, null)) orelse {
        c.PyErr_WriteUnraisable(fut);
        return;
    };
    defer c.Py_DecRef(exc);
    const r = c.PyObject_CallMethodOneArg(fut, str_set_exception, exc);
    if (r == null) c.PyErr_WriteUnraisable(fut) else c.Py_DecRef(r);
}

fn futureCancelled(fut: ?*c.PyObject) bool {
    const r = c.PyObject_CallMethodNoArgs(fut, str_cancelled) orelse {
        c.PyErr_Clear();
        return false;
    };
    defer c.Py_DecRef(r);
    return c.PyObject_IsTrue(r) == 1;
}

fn newFuture(self_obj: ?*c.PyObject) ?*c.PyObject {
    return c.PyObject_CallMethodNoArgs(self_obj, str_create_future);
}

// -- SockFuture: cancellation-aware future for socket ops --------------------
//
// A subclass of asyncio.Future with an extra C region (SockExtra) appended past
// the base layout. It models zio.ev's cancellation contract in asyncio terms:
// cancellation is a *request*, the ev completion still fires exactly once, and
// the await must not exit until that completion fires.
//
// So cancel() does NOT resolve the future. It calls loop.cancel() on the op and
// returns True, which makes asyncio's Task stay suspended (Task.cancel leaves
// the task waiting when _fut_waiter.cancel() returns True). Only when the op's
// completion callback fires do we resolve the future -- as cancelled if cancel
// was requested. By then the op is fully reaped, so the coroutine regaining
// control (and any close() it does) is unconditionally safe.
//
// Single-threaded: cancel() (task step) and the completion (tick) never
// interleave, so the raw pointers here are race-free.

const SockExtra = extern struct {
    comp: ?*ev.Completion, // in-flight op, or null once reaped
    cancel_msg: ?*c.PyObject, // owned CancelledError message, or null
    cancel_requested: bool,
};

fn sockExtra(fut: ?*c.PyObject) *SockExtra {
    const base: [*]u8 = @ptrCast(fut);
    return @ptrCast(@alignCast(base + sockfuture_offset));
}

fn newSockFuture(loop_obj: ?*c.PyObject) ?*c.PyObject {
    // SockFuture(loop=loop_obj) via vectorcall: no per-op dict allocation.
    var argv = [_]?*c.PyObject{loop_obj};
    const fut = c.PyObject_Vectorcall(sockfuture_type, &argv, 0, sockfuture_kwnames) orelse return null;
    sockExtra(fut).* = .{ .comp = null, .cancel_msg = null, .cancel_requested = false };
    return fut;
}

/// Called by the op's completion callback when the op is reaped. If cancel was
/// requested, resolve the future as cancelled now (delivering CancelledError to
/// the awaiting task) and return true so the caller skips setting a result.
fn sockFutureReap(fut: ?*c.PyObject) bool {
    const ex = sockExtra(fut);
    ex.comp = null;
    if (!ex.cancel_requested) return false;
    const msg = ex.cancel_msg orelse borrowNone();
    const r = c.PyObject_CallFunctionObjArgs(future_cancel_super, fut, msg, @as(?*c.PyObject, null));
    if (r == null) c.PyErr_WriteUnraisable(fut) else c.Py_DecRef(r);
    if (ex.cancel_msg) |m| {
        c.Py_DecRef(m);
        ex.cancel_msg = null;
    }
    return true;
}

/// The msg of Future.cancel(msg=None): positional args[0], overridden by a
/// keyword msg=, else `default`. Borrowed reference.
fn cancelMsgArg(args: ?*c.PyObject, kwargs: ?*c.PyObject, default: ?*c.PyObject) ?*c.PyObject {
    var msg = default;
    if (args) |a| {
        if (c.PyTuple_Size(a) >= 1) msg = c.PyTuple_GetItem(a, 0);
    }
    if (kwargs) |kw| {
        if (c.PyDict_GetItemString(kw, "msg")) |m| msg = m;
    }
    return msg;
}

/// cancel(self, msg=None): request cancellation of the ev op but keep the
/// future pending so the awaiting task stays suspended until the op is reaped.
fn sockFutureCancel(self_obj: ?*c.PyObject, args: ?*c.PyObject, kwargs: ?*c.PyObject) callconv(.c) ?*c.PyObject {
    const ex = sockExtra(self_obj);
    if (ex.comp) |comp| {
        if (!ex.cancel_requested) {
            ex.cancel_requested = true;
            if (cancelMsgArg(args, kwargs, null)) |m| {
                c.Py_IncRef(m);
                ex.cancel_msg = m;
            }
            if (comp.loop) |lp| lp.cancel(comp); // request; completion still fires
        }
        return c.PyBool_FromLong(1); // "cancellation in progress" -> Task keeps waiting
    }
    // Op already reaped (future resolved/resolving): defer to the base cancel.
    const msg = cancelMsgArg(args, kwargs, borrowNone());
    return c.PyObject_CallFunctionObjArgs(future_cancel_super, self_obj, msg, @as(?*c.PyObject, null));
}

var sockfuture_methods = [_]c.PyMethodDef{
    .{ .ml_name = "cancel", .ml_meth = @ptrCast(&sockFutureCancel), .ml_flags = c.METH_VARARGS | c.METH_KEYWORDS, .ml_doc = "Cancel the future and abort the underlying I/O op." },
    .{ .ml_name = null, .ml_meth = null, .ml_flags = 0, .ml_doc = null },
};

var sockfuture_slots = [_]c.PyType_Slot{
    .{ .slot = c.Py_tp_base, .pfunc = null }, // set to asyncio.Future at init
    .{ .slot = c.Py_tp_methods, .pfunc = @ptrCast(&sockfuture_methods) },
    .{ .slot = 0, .pfunc = null },
};

var sockfuture_spec = c.PyType_Spec{
    .name = "_blazio.SockFuture",
    .basicsize = 0, // computed at init from asyncio.Future's tp_basicsize
    .itemsize = 0,
    .flags = c.Py_TPFLAGS_DEFAULT, // GC-ness inherited from the Future base
    .slots = &sockfuture_slots,
};

// Socket handles round-trip through Python as ints. Use the long long forms:
// c_long is 32-bit on win64, where a SOCKET is a 64-bit handle.
fn sockFdFromPy(obj: ?*c.PyObject) ?osnet.fd_t {
    const v = c.PyLong_AsLongLong(obj);
    if (v == -1 and c.PyErr_Occurred() != null) return null;
    return handleFromInt(osnet.fd_t, v);
}

fn sockFdToPy(fd: osnet.fd_t) ?*c.PyObject {
    return c.PyLong_FromUnsignedLongLong(intFromHandle(fd));
}

/// Parse a Python int fd argument at tuple position `idx` into an ev NetHandle.
fn fdArg(args: ?*c.PyObject, idx: c.Py_ssize_t) ?osnet.fd_t {
    return sockFdFromPy(c.PyTuple_GetItem(args, idx) orelse return null);
}

/// Parse a Python int argument at tuple position `idx` as a raw integer (for
/// values that aren't socket fds, e.g. a file descriptor for sendfile).
fn intArg(args: ?*c.PyObject, idx: c.Py_ssize_t) ?c_longlong {
    const obj = c.PyTuple_GetItem(args, idx) orelse return null;
    const v = c.PyLong_AsLongLong(obj);
    if (v == -1 and c.PyErr_Occurred() != null) return null;
    return v;
}

/// What a completed op's typed result maps to. `.ok` carries an owned Python
/// value (null means None). `.pending` means the op re-armed itself (sendall's
/// partial write) and must not be resolved or freed yet.
const OpOutcome = union(enum) {
    ok: ?*c.PyObject,
    err: anyerror,
    pending,
};

/// The generic completion core, identical for every op: deliver cancellation if
/// requested (consuming any owned value), otherwise resolve the future from the
/// outcome. Returns true if the op is finished and the caller should free it,
/// false if it re-armed. Consumes the owned value in `.ok`.
fn finishSockOp(fut: *c.PyObject, outcome: OpOutcome) bool {
    // Re-armed (partial send): leave the future pending and the op armed.
    if (outcome == .pending) return false;
    if (sockFutureReap(fut)) {
        if (outcome == .ok) {
            if (outcome.ok) |v| c.Py_DecRef(v);
        }
        return true;
    }
    switch (outcome) {
        .pending => unreachable,
        .ok => |v| {
            futureSetResult(fut, v orelse borrowNone());
            if (v) |x| c.Py_DecRef(x);
        },
        .err => |e| futureSetZigError(fut, e),
    }
    return true;
}

/// Wrap a freshly-built Python value as an outcome: null means the constructor
/// failed (e.g. MemoryError), so clear the pending error and deliver it as one,
/// rather than resolving the future to None with a dangling exception set.
fn okOrOom(value: ?*c.PyObject) OpOutcome {
    if (value) |v| return .{ .ok = v };
    c.PyErr_Clear();
    return .{ .err = error.OutOfMemory };
}

// -- recv --------------------------------------------------------------------

const RecvOp = struct {
    recv: ev.NetRecv,
    fut: *c.PyObject,
    rt: *Runtime,
    iov: [1]iovec,
    buf: []u8,
};

fn recvDone(loop_ptr: *ev.Loop, comp: *ev.Completion) void {
    _ = loop_ptr;
    const op: *RecvOp = @ptrCast(@alignCast(comp.userdata.?));
    const outcome: OpOutcome = if (comp.cast(ev.NetRecv).getResult()) |n|
        okOrOom(c.PyBytes_FromStringAndSize(op.buf.ptr, @intCast(n)))
    else |err|
        .{ .err = err };
    _ = finishSockOp(op.fut, outcome);
    c.Py_DecRef(op.fut);
    gpa.free(op.buf);
    gpa.destroy(op);
}

/// _sock_recv(fd, nbytes) -> Future[bytes]
fn loopSockRecv(self_obj: ?*c.PyObject, args: ?*c.PyObject) callconv(.c) ?*c.PyObject {
    const rt = rtOf(self_obj) orelse return closedError();
    const fd = fdArg(args, 0) orelse return null;
    iocpAssociate(rt, fd);
    const nbytes = c.PyLong_AsSsize_t(c.PyTuple_GetItem(args, 1) orelse return null);
    if (nbytes == -1 and c.PyErr_Occurred() != null) return null;

    const fut = newSockFuture(self_obj) orelse return null;
    const n: usize = if (nbytes < 0) 0 else @intCast(nbytes);
    if (n == 0) {
        const empty = c.PyBytes_FromStringAndSize("", 0) orelse {
            c.Py_DecRef(fut);
            return null; // propagate the MemoryError synchronously
        };
        futureSetResult(fut, empty);
        c.Py_DecRef(empty);
        return fut;
    }

    const op = gpa.create(RecvOp) catch {
        c.Py_DecRef(fut);
        return c.PyErr_NoMemory();
    };
    op.buf = gpa.alloc(u8, n) catch {
        gpa.destroy(op);
        c.Py_DecRef(fut);
        return c.PyErr_NoMemory();
    };
    op.fut = fut;
    c.Py_IncRef(fut); // op's ref
    op.rt = rt;
    op.recv = ev.NetRecv.init(fd, ev.ReadBuf.fromSlice(op.buf, op.iov[0..]), .{});
    op.recv.c.callback = recvDone;
    op.recv.c.userdata = op;
    sockExtra(fut).comp = &op.recv.c; // arm cancellation before submitting
    rt.loop.add(&op.recv.c);
    return fut;
}

// -- poll (add_reader / add_writer) ------------------------------------------

// A persistent readiness watcher for add_reader/add_writer. It uses PipePoll
// (the one-shot poll_queue path), not NetPoll: add_reader is a readiness API
// where the app does its own read and does not drain to EAGAIN, so it cannot
// ride the edge-triggered socket registration NetPoll uses on kqueue/epoll
// (which only re-fires on a fresh edge and so drops the wakeup). PipePoll
// re-evaluates the level each time it is armed. The callback (dispatched
// GIL-held) invokes the Python callback and re-arms, for level-triggered
// semantics. Kept in rt.pollers keyed by (fd, direction) so remove_reader/writer
// can cancel it.
const PollOp = struct {
    poll: ev.PipePoll = undefined,
    callback: *c.PyObject, // strong; the (already arg-bound) Python callable
    rt: *Runtime,
    fd: zfs.fd_t,
    event: ev.PipePoll.Event,
    key: u64,
    removed: bool = false,
};

fn pollKey(fd: zfs.fd_t, is_write: bool) u64 {
    return (intFromHandle(fd) << 1) | @intFromBool(is_write);
}

fn pollOpFree(op: *PollOp) void {
    c.Py_DecRef(op.callback);
    gpa.destroy(op);
}

fn pollArm(op: *PollOp) void {
    op.poll = ev.PipePoll.init(op.fd, op.event);
    op.poll.c.callback = pollDone;
    op.poll.c.userdata = op;
    op.rt.loop.add(&op.poll.c);
}

fn pollDone(loop_ptr: *ev.Loop, comp: *ev.Completion) void {
    _ = loop_ptr;
    const op: *PollOp = @ptrCast(@alignCast(comp.userdata.?));
    if (op.removed) { // remove_reader/writer already unlinked it
        pollOpFree(op);
        return;
    }
    if (op.poll.getResult()) |_| {
        const r = c.PyObject_CallNoArgs(op.callback);
        if (r == null) c.PyErr_WriteUnraisable(op.callback) else c.Py_DecRef(r);
        // The callback may have removed (or replaced) this watcher.
        if (op.removed) pollOpFree(op) else pollArm(op);
    } else |_| {
        // fd closed or poll error: drop the watcher.
        _ = op.rt.pollers.remove(op.key);
        pollOpFree(op);
    }
}

/// _add_poller(fd, event, callback): event 0 = readable, 1 = writable. Replaces
/// any existing watcher for (fd, event). callback is called with no args (the
/// Python layer binds *args).
fn loopAddPoller(self_obj: ?*c.PyObject, args: ?*c.PyObject) callconv(.c) ?*c.PyObject {
    const rt = rtOf(self_obj) orelse return closedError();
    const fd = handleFromInt(zfs.fd_t, intArg(args, 0) orelse return null);
    const event_i = c.PyLong_AsLong(c.PyTuple_GetItem(args, 1) orelse return null);
    if (event_i == -1 and c.PyErr_Occurred() != null) return null;
    const callback = c.PyTuple_GetItem(args, 2) orelse return null;
    const is_write = event_i != 0;
    const key = pollKey(fd, is_write);

    if (rt.pollers.fetchRemove(key)) |kv| {
        kv.value.removed = true;
        rt.loop.cancel(&kv.value.poll.c); // pollDone frees it
    }
    const op = gpa.create(PollOp) catch return c.PyErr_NoMemory();
    rt.pollers.put(gpa, key, op) catch {
        gpa.destroy(op);
        return c.PyErr_NoMemory();
    };
    c.Py_IncRef(callback);
    op.* = .{
        .callback = callback,
        .rt = rt,
        .fd = fd,
        .event = if (is_write) .write else .read,
        .key = key,
    };
    pollArm(op);
    return newNone();
}

/// _remove_poller(fd, event) -> bool.
fn loopRemovePoller(self_obj: ?*c.PyObject, args: ?*c.PyObject) callconv(.c) ?*c.PyObject {
    const rt = rtOf(self_obj) orelse return c.PyBool_FromLong(0);
    const fd = handleFromInt(zfs.fd_t, intArg(args, 0) orelse return null);
    const event_i = c.PyLong_AsLong(c.PyTuple_GetItem(args, 1) orelse return null);
    if (event_i == -1 and c.PyErr_Occurred() != null) return null;
    const kv = rt.pollers.fetchRemove(pollKey(fd, event_i != 0)) orelse
        return c.PyBool_FromLong(0);
    kv.value.removed = true;
    rt.loop.cancel(&kv.value.poll.c); // pollDone frees it
    return c.PyBool_FromLong(1);
}

// -- sendfile ----------------------------------------------------------------

// Two scratch buffers per op let zio double-buffer the read/send fallback that
// the io_uring backend uses for NetSendFile (read into one while sending the
// other).
const sendfile_buf_size: usize = 128 * 1024;

const SendFileOp = struct {
    sendfile: ev.NetSendFile,
    fut: *c.PyObject,
    rt: *Runtime,
    bufs: [2][]u8,
};

fn sendfileDone(loop_ptr: *ev.Loop, comp: *ev.Completion) void {
    _ = loop_ptr;
    const op: *SendFileOp = @ptrCast(@alignCast(comp.userdata.?));
    const outcome: OpOutcome = if (comp.cast(ev.NetSendFile).getResult()) |n|
        okOrOom(c.PyLong_FromUnsignedLongLong(@intCast(n)))
    else |err|
        .{ .err = err };
    _ = finishSockOp(op.fut, outcome);
    c.Py_DecRef(op.fut);
    gpa.free(op.bufs[0]);
    gpa.free(op.bufs[1]);
    gpa.destroy(op);
}

/// _sock_sendfile(sock_fd, file_fd, offset, count) -> Future[int bytes sent].
/// count < 0 means send to EOF.
fn loopSockSendfile(self_obj: ?*c.PyObject, args: ?*c.PyObject) callconv(.c) ?*c.PyObject {
    const rt = rtOf(self_obj) orelse return closedError();
    const sock_fd = fdArg(args, 0) orelse return null;
    iocpAssociate(rt, sock_fd);
    const file_fd = intArg(args, 1) orelse return null;
    const offset = c.PyLong_AsUnsignedLongLong(c.PyTuple_GetItem(args, 2) orelse return null);
    if (c.PyErr_Occurred() != null) return null;
    const count = c.PyLong_AsLongLong(c.PyTuple_GetItem(args, 3) orelse return null);
    if (c.PyErr_Occurred() != null) return null;
    const limit: usize = if (count < 0) std.math.maxInt(usize) else @intCast(count);

    const fut = newSockFuture(self_obj) orelse return null;
    const op = gpa.create(SendFileOp) catch {
        c.Py_DecRef(fut);
        return c.PyErr_NoMemory();
    };
    const buf0 = gpa.alloc(u8, sendfile_buf_size) catch {
        gpa.destroy(op);
        c.Py_DecRef(fut);
        return c.PyErr_NoMemory();
    };
    const buf1 = gpa.alloc(u8, sendfile_buf_size) catch {
        gpa.free(buf0);
        gpa.destroy(op);
        c.Py_DecRef(fut);
        return c.PyErr_NoMemory();
    };
    op.fut = fut;
    c.Py_IncRef(fut); // op's ref
    op.rt = rt;
    op.bufs = .{ buf0, buf1 };
    op.sendfile = ev.NetSendFile.init(sock_fd, fileHandleFromInt(file_fd), offset, limit, op.bufs);
    op.sendfile.c.callback = sendfileDone;
    op.sendfile.c.userdata = op;
    sockExtra(fut).comp = &op.sendfile.c; // arm cancellation before submitting
    rt.loop.add(&op.sendfile.c);
    return fut;
}

// -- wait_pid (subprocess reaping) -------------------------------------------

const WaitOp = struct {
    wait: ev.ProcessWait,
    fut: *c.PyObject,
    rt: *Runtime,
};

fn waitDone(loop_ptr: *ev.Loop, comp: *ev.Completion) void {
    _ = loop_ptr;
    const op: *WaitOp = @ptrCast(@alignCast(comp.userdata.?));
    const outcome: OpOutcome = if (comp.cast(ev.ProcessWait).getResult()) |status| blk: {
        // asyncio's returncode: negative signal number, else the exit code.
        const rc: c_long = if (status.signal) |s| -@as(c_long, s) else status.code;
        break :blk okOrOom(c.PyLong_FromLong(rc));
    } else |err| .{ .err = err };
    _ = finishSockOp(op.fut, outcome);
    c.Py_DecRef(op.fut);
    gpa.destroy(op);
}

/// _wait_pid(pid) -> Future[int returncode]. waitid(WEXITED) reaps the child,
/// so this replaces a SIGCHLD child watcher.
fn loopWaitPid(self_obj: ?*c.PyObject, args: ?*c.PyObject) callconv(.c) ?*c.PyObject {
    const rt = rtOf(self_obj) orelse return closedError();
    const pid_l = intArg(args, 0) orelse return null; // a HANDLE on Windows

    const fut = newSockFuture(self_obj) orelse return null;
    const op = gpa.create(WaitOp) catch {
        c.Py_DecRef(fut);
        return c.PyErr_NoMemory();
    };
    op.fut = fut;
    c.Py_IncRef(fut); // op's ref
    op.rt = rt;
    op.wait = ev.ProcessWait.init(handleFromInt(ev.ProcessWait.ProcessHandle, pid_l));
    op.wait.c.callback = waitDone;
    op.wait.c.userdata = op;
    sockExtra(fut).comp = &op.wait.c; // arm cancellation before submitting
    rt.loop.add(&op.wait.c);
    return fut;
}

// -- sendall -----------------------------------------------------------------

const SendOp = struct {
    send: ev.NetSend,
    fut: *c.PyObject,
    rt: *Runtime,
    fd: osnet.fd_t,
    view: c.Py_buffer,
    offset: usize,
    iov: [1]iovec_const,
};

fn sendArm(op: *SendOp) void {
    const base: [*]const u8 = @ptrCast(op.view.buf.?);
    const remaining = base[op.offset..@intCast(op.view.len)];
    op.send = ev.NetSend.init(op.fd, ev.WriteBuf.fromSlice(remaining, op.iov[0..]), .{});
    op.send.c.callback = sendDone;
    op.send.c.userdata = op;
    op.rt.loop.add(&op.send.c);
}

fn sendFinish(op: *SendOp) void {
    c.Py_DecRef(op.fut);
    c.PyBuffer_Release(&op.view);
    gpa.destroy(op);
}

fn sendDone(loop_ptr: *ev.Loop, comp: *ev.Completion) void {
    _ = loop_ptr;
    const op: *SendOp = @ptrCast(@alignCast(comp.userdata.?));
    // Only make progress / re-arm when not cancelled; otherwise fall through to
    // finishSockOp, which delivers the cancellation.
    const outcome: OpOutcome = if (sockExtra(op.fut).cancel_requested)
        .{ .ok = null }
    else if (comp.cast(ev.NetSend).getResult()) |n| blk: {
        op.offset += n;
        if (op.offset < @as(usize, @intCast(op.view.len))) {
            sendArm(op); // more to send; stay armed (comp unchanged)
            break :blk .{ .pending = {} };
        }
        break :blk .{ .ok = null }; // fully sent
    } else |err| .{ .err = err };
    if (finishSockOp(op.fut, outcome)) sendFinish(op);
}

/// _sock_sendall(fd, data) -> Future[None]
fn loopSockSendall(self_obj: ?*c.PyObject, args: ?*c.PyObject) callconv(.c) ?*c.PyObject {
    const rt = rtOf(self_obj) orelse return closedError();
    const fd = fdArg(args, 0) orelse return null;
    iocpAssociate(rt, fd);
    const data = c.PyTuple_GetItem(args, 1) orelse return null;

    const op = gpa.create(SendOp) catch return c.PyErr_NoMemory();
    if (c.PyObject_GetBuffer(data, &op.view, c.PyBUF_SIMPLE) < 0) {
        gpa.destroy(op);
        return null;
    }
    const fut = newSockFuture(self_obj) orelse {
        c.PyBuffer_Release(&op.view);
        gpa.destroy(op);
        return null;
    };
    op.fut = fut;
    c.Py_IncRef(fut); // op's ref
    op.rt = rt;
    op.fd = fd;
    op.offset = 0;

    if (op.view.len == 0) {
        futureSetResult(fut, borrowNone());
        sendFinish(op);
        return fut;
    }
    sockExtra(fut).comp = &op.send.c; // stable across re-arms
    sendArm(op);
    return fut;
}

// -- connect -----------------------------------------------------------------

const ConnectOp = struct {
    connect: ev.NetConnect,
    fut: *c.PyObject,
    rt: *Runtime,
    addr: zio.net.Address,
};

fn sockAddrLen(addr: *const zio.net.Address) osnet.socklen_t {
    return switch (addr.any.family) {
        osnet.AF.INET => @sizeOf(osnet.sockaddr.in),
        osnet.AF.INET6 => @sizeOf(osnet.sockaddr.in6),
        else => @sizeOf(osnet.sockaddr),
    };
}

fn connectDone(loop_ptr: *ev.Loop, comp: *ev.Completion) void {
    _ = loop_ptr;
    const op: *ConnectOp = @ptrCast(@alignCast(comp.userdata.?));
    const outcome: OpOutcome = if (comp.cast(ev.NetConnect).getResult()) |_|
        .{ .ok = null }
    else |err|
        .{ .err = err };
    _ = finishSockOp(op.fut, outcome);
    c.Py_DecRef(op.fut);
    gpa.destroy(op);
}

/// _sock_connect(fd, host, port) -> Future[None]. `host` must be a numeric
/// address (the Python layer resolves hostnames first).
fn loopSockConnect(self_obj: ?*c.PyObject, args: ?*c.PyObject) callconv(.c) ?*c.PyObject {
    const rt = rtOf(self_obj) orelse return closedError();
    const fd = fdArg(args, 0) orelse return null;
    iocpAssociate(rt, fd);
    const host_c = c.PyUnicode_AsUTF8(c.PyTuple_GetItem(args, 1) orelse return null) orelse return null;
    const port_l = c.PyLong_AsLong(c.PyTuple_GetItem(args, 2) orelse return null);
    if (port_l == -1 and c.PyErr_Occurred() != null) return null;

    if (port_l < 0 or port_l > 65535) {
        _ = c.PyErr_SetString(c.PyExc_ValueError, "port out of range");
        return null;
    }
    const host = std.mem.span(host_c);
    const addr = zio.net.Address.parseIp(host, @intCast(port_l)) catch {
        _ = c.PyErr_SetString(c.PyExc_ValueError, "sock_connect requires a numeric address");
        return null;
    };

    const fut = newSockFuture(self_obj) orelse return null;
    const op = gpa.create(ConnectOp) catch {
        c.Py_DecRef(fut);
        return c.PyErr_NoMemory();
    };
    op.fut = fut;
    c.Py_IncRef(fut); // op's ref
    op.rt = rt;
    op.addr = addr;
    op.connect = ev.NetConnect.init(fd, &op.addr.any, sockAddrLen(&op.addr));
    op.connect.c.callback = connectDone;
    op.connect.c.userdata = op;
    sockExtra(fut).comp = &op.connect.c;
    rt.loop.add(&op.connect.c);
    return fut;
}

// -- accept ------------------------------------------------------------------

const AcceptOp = struct {
    accept: ev.NetAccept,
    fut: *c.PyObject,
    rt: *Runtime,
};

fn acceptDone(loop_ptr: *ev.Loop, comp: *ev.Completion) void {
    _ = loop_ptr;
    const op: *AcceptOp = @ptrCast(@alignCast(comp.userdata.?));
    const outcome: OpOutcome = if (comp.cast(ev.NetAccept).getResult()) |handle| blk: {
        // If we're cancelling, close the accepted connection instead of
        // handing it to a future that will never see it.
        if (sockExtra(op.fut).cancel_requested) {
            osnet.close(handle);
            break :blk .{ .ok = null };
        }
        // Same if we can't even build the result: don't leak the connection.
        const res = okOrOom(sockFdToPy(handle));
        if (res == .err) osnet.close(handle);
        break :blk res;
    } else |err| .{ .err = err };
    _ = finishSockOp(op.fut, outcome);
    c.Py_DecRef(op.fut);
    gpa.destroy(op);
}

/// _sock_accept(fd) -> Future[int] (the accepted connection fd)
fn loopSockAccept(self_obj: ?*c.PyObject, args: ?*c.PyObject) callconv(.c) ?*c.PyObject {
    const rt = rtOf(self_obj) orelse return closedError();
    const fd = fdArg(args, 0) orelse return null;
    iocpAssociate(rt, fd);

    const fut = newSockFuture(self_obj) orelse return null;
    const op = gpa.create(AcceptOp) catch {
        c.Py_DecRef(fut);
        return c.PyErr_NoMemory();
    };
    op.fut = fut;
    c.Py_IncRef(fut); // op's ref
    op.rt = rt;
    op.accept = ev.NetAccept.init(fd, null, null);
    op.accept.c.callback = acceptDone;
    op.accept.c.userdata = op;
    sockExtra(fut).comp = &op.accept.c;
    rt.loop.add(&op.accept.c);
    return fut;
}

// ---------------------------------------------------------------------------
// Native file I/O
//
// Positional (pread/pwrite) and streaming (read/write) file ops over the
// ev.File* completions, plus open/close/fsync/truncate/size. The Python file
// object (blazio.open) drives them: seekable files use positional ops with a
// tracked offset, pipes/ttys use the streaming ops. Ops a backend can't do
// natively run on the loop's thread pool, so the same API works on io_uring,
// kqueue, and IOCP. Every op reuses the SockFuture cancellation machinery.
// ---------------------------------------------------------------------------

// _file_open flag bits (mirrored in python/blazio/_file.py).
const file_flag_create = 1;
const file_flag_read = 2;
const file_flag_write = 4;
const file_flag_trunc = 8;
const file_flag_excl = 16;

// A file descriptor round-trips through Python as an int; on Windows fd_t is a
// pointer (HANDLE), elsewhere an integer, so bridge both here.
fn fileFdToPy(fd: zfs.fd_t) ?*c.PyObject {
    const v: c_longlong = if (@typeInfo(zfs.fd_t) == .pointer)
        @bitCast(@as(u64, @intFromPtr(fd)))
    else
        @intCast(fd);
    return c.PyLong_FromLongLong(v);
}

fn fileFdFromPy(obj: ?*c.PyObject) ?zfs.fd_t {
    const v = c.PyLong_AsLongLong(obj);
    if (v == -1 and c.PyErr_Occurred() != null) return null;
    return if (@typeInfo(zfs.fd_t) == .pointer)
        @ptrFromInt(@as(usize, @bitCast(v)))
    else
        @intCast(v);
}

fn fileFdArg(args: ?*c.PyObject, idx: c.Py_ssize_t) ?zfs.fd_t {
    return fileFdFromPy(c.PyTuple_GetItem(args, idx) orelse return null);
}

fn offsetArg(args: ?*c.PyObject, idx: c.Py_ssize_t) ?u64 {
    const obj = c.PyTuple_GetItem(args, idx) orelse return null;
    const v = c.PyLong_AsUnsignedLongLong(obj);
    if (v == std.math.maxInt(c_ulonglong) and c.PyErr_Occurred() != null) return null;
    return @intCast(v);
}

// -- open / close ------------------------------------------------------------

const OpenOp = struct {
    fut: *c.PyObject,
    path: []u8, // owned; the completion borrows it until reaped
    create: bool,
    u: union { open: ev.FileOpen, create: ev.FileCreate },
};

fn buildOpenTuple(r: anytype) ?*c.PyObject {
    const fd_obj = fileFdToPy(r.fd) orelse return null;
    const poll_obj = c.PyBool_FromLong(@intFromBool(r.pollable)) orelse {
        c.Py_DecRef(fd_obj);
        return null;
    };
    const tup = c.PyTuple_New(2) orelse {
        c.Py_DecRef(fd_obj);
        c.Py_DecRef(poll_obj);
        return null;
    };
    _ = c.PyTuple_SetItem(tup, 0, fd_obj); // steals
    _ = c.PyTuple_SetItem(tup, 1, poll_obj); // steals
    return tup;
}

fn fileOpenDone(loop_ptr: *ev.Loop, comp: *ev.Completion) void {
    _ = loop_ptr;
    const op: *OpenOp = @ptrCast(@alignCast(comp.userdata.?));
    const res = if (op.create) op.u.create.getResult() else op.u.open.getResult();
    const outcome: OpOutcome = if (res) |r| okOrOom(buildOpenTuple(r)) else |err| .{ .err = err };
    _ = finishSockOp(op.fut, outcome);
    c.Py_DecRef(op.fut);
    gpa.free(op.path);
    gpa.destroy(op);
}

/// _file_open(path, flags, mode) -> Future[(fd, pollable)]. `flags` is the
/// file_flag_* bitmask; `mode` is the create permission bits.
fn loopFileOpen(self_obj: ?*c.PyObject, args: ?*c.PyObject) callconv(.c) ?*c.PyObject {
    const rt = rtOf(self_obj) orelse return closedError();
    const path_obj = c.PyTuple_GetItem(args, 0) orelse return null;
    var path_len: c.Py_ssize_t = 0;
    const path_ptr = c.PyUnicode_AsUTF8AndSize(path_obj, &path_len) orelse return null;
    const flags_l = c.PyLong_AsLong(c.PyTuple_GetItem(args, 1) orelse return null);
    if (flags_l == -1 and c.PyErr_Occurred() != null) return null;
    const mode_l = c.PyLong_AsLong(c.PyTuple_GetItem(args, 2) orelse return null);
    if (mode_l == -1 and c.PyErr_Occurred() != null) return null;
    const flags: c_ulong = @bitCast(flags_l);

    const op = gpa.create(OpenOp) catch return c.PyErr_NoMemory();
    op.path = gpa.alloc(u8, @intCast(path_len)) catch {
        gpa.destroy(op);
        return c.PyErr_NoMemory();
    };
    @memcpy(op.path, path_ptr[0..@intCast(path_len)]);
    const fut = newSockFuture(self_obj) orelse {
        gpa.free(op.path);
        gpa.destroy(op);
        return null;
    };
    op.fut = fut;
    c.Py_IncRef(fut);
    op.create = (flags & file_flag_create) != 0;

    const cwd = zfs.cwd();
    const cptr: *ev.Completion = if (op.create) blk: {
        op.u = .{ .create = ev.FileCreate.init(cwd, op.path, .{
            .read = (flags & file_flag_read) != 0,
            .truncate = (flags & file_flag_trunc) != 0,
            .exclusive = (flags & file_flag_excl) != 0,
            .mode = @intCast(mode_l),
        }) };
        break :blk &op.u.create.c;
    } else blk: {
        const m: zfs.FileOpenMode = if ((flags & file_flag_write) != 0)
            (if ((flags & file_flag_read) != 0) .read_write else .write_only)
        else
            .read_only;
        op.u = .{ .open = ev.FileOpen.init(cwd, op.path, .{ .mode = m }) };
        break :blk &op.u.open.c;
    };
    cptr.callback = fileOpenDone;
    cptr.userdata = op;
    sockExtra(fut).comp = cptr;
    rt.loop.add(cptr);
    return fut;
}

const CloseOp = struct { close: ev.FileClose, fut: *c.PyObject };

fn fileCloseDone(loop_ptr: *ev.Loop, comp: *ev.Completion) void {
    _ = loop_ptr;
    const op: *CloseOp = @ptrCast(@alignCast(comp.userdata.?));
    const outcome: OpOutcome = if (op.close.getResult()) |_| .{ .ok = null } else |err| .{ .err = err };
    _ = finishSockOp(op.fut, outcome);
    c.Py_DecRef(op.fut);
    gpa.destroy(op);
}

/// _file_close(fd) -> Future[None]
fn loopFileClose(self_obj: ?*c.PyObject, args: ?*c.PyObject) callconv(.c) ?*c.PyObject {
    const rt = rtOf(self_obj) orelse return closedError();
    const fd = fileFdArg(args, 0) orelse return null;
    const fut = newSockFuture(self_obj) orelse return null;
    const op = gpa.create(CloseOp) catch {
        c.Py_DecRef(fut);
        return c.PyErr_NoMemory();
    };
    op.fut = fut;
    c.Py_IncRef(fut);
    op.close = ev.FileClose.init(fd);
    op.close.c.callback = fileCloseDone;
    op.close.c.userdata = op;
    sockExtra(fut).comp = &op.close.c;
    rt.loop.add(&op.close.c);
    return fut;
}

// -- read (positional + streaming) -------------------------------------------

const ReadOp = struct {
    fut: *c.PyObject,
    iov: [1]iovec,
    buf: []u8,
    streaming: bool,
    u: union { pos: ev.FileRead, stream: ev.FileReadStreaming },
};

fn fileReadDone(loop_ptr: *ev.Loop, comp: *ev.Completion) void {
    _ = loop_ptr;
    const op: *ReadOp = @ptrCast(@alignCast(comp.userdata.?));
    const res = if (op.streaming) op.u.stream.getResult() else op.u.pos.getResult();
    const outcome: OpOutcome = if (res) |n|
        okOrOom(c.PyBytes_FromStringAndSize(op.buf.ptr, @intCast(n)))
    else |err|
        .{ .err = err };
    _ = finishSockOp(op.fut, outcome);
    c.Py_DecRef(op.fut);
    gpa.free(op.buf);
    gpa.destroy(op);
}

fn startRead(rt: *Runtime, self_obj: ?*c.PyObject, fd: zfs.fd_t, n: usize, streaming: bool, offset: u64) ?*c.PyObject {
    const fut = newSockFuture(self_obj) orelse return null;
    if (n == 0) {
        const empty = c.PyBytes_FromStringAndSize("", 0) orelse {
            c.Py_DecRef(fut);
            return null;
        };
        futureSetResult(fut, empty);
        c.Py_DecRef(empty);
        return fut;
    }
    const op = gpa.create(ReadOp) catch {
        c.Py_DecRef(fut);
        return c.PyErr_NoMemory();
    };
    op.buf = gpa.alloc(u8, n) catch {
        gpa.destroy(op);
        c.Py_DecRef(fut);
        return c.PyErr_NoMemory();
    };
    op.fut = fut;
    c.Py_IncRef(fut);
    op.streaming = streaming;
    const cptr: *ev.Completion = if (streaming) blk: {
        op.u = .{ .stream = ev.FileReadStreaming.init(fd, ev.ReadBuf.fromSlice(op.buf, op.iov[0..])) };
        break :blk &op.u.stream.c;
    } else blk: {
        op.u = .{ .pos = ev.FileRead.init(fd, ev.ReadBuf.fromSlice(op.buf, op.iov[0..]), offset) };
        break :blk &op.u.pos.c;
    };
    cptr.callback = fileReadDone;
    cptr.userdata = op;
    sockExtra(fut).comp = cptr;
    rt.loop.add(cptr);
    return fut;
}

fn readArgs(args: ?*c.PyObject) ?usize {
    const size_l = c.PyLong_AsSsize_t(c.PyTuple_GetItem(args, 1) orelse return null);
    if (size_l == -1 and c.PyErr_Occurred() != null) return null;
    return if (size_l < 0) 0 else @intCast(size_l);
}

/// _file_pread(fd, size, offset) -> Future[bytes]
fn loopFilePread(self_obj: ?*c.PyObject, args: ?*c.PyObject) callconv(.c) ?*c.PyObject {
    const rt = rtOf(self_obj) orelse return closedError();
    const fd = fileFdArg(args, 0) orelse return null;
    const n = readArgs(args) orelse return null;
    const offset = offsetArg(args, 2) orelse return null;
    return startRead(rt, self_obj, fd, n, false, offset);
}

/// _file_read(fd, size) -> Future[bytes] (streaming, at the OS position)
fn loopFileRead(self_obj: ?*c.PyObject, args: ?*c.PyObject) callconv(.c) ?*c.PyObject {
    const rt = rtOf(self_obj) orelse return closedError();
    const fd = fileFdArg(args, 0) orelse return null;
    const n = readArgs(args) orelse return null;
    return startRead(rt, self_obj, fd, n, true, 0);
}

// -- write (positional + streaming) ------------------------------------------

const WriteOp = struct {
    fut: *c.PyObject,
    rt: *Runtime,
    fd: zfs.fd_t,
    view: c.Py_buffer,
    written: usize,
    base_offset: u64, // positional start; unused when streaming
    streaming: bool,
    iov: [1]iovec_const,
    u: union { pos: ev.FileWrite, stream: ev.FileWriteStreaming },
};

fn writeArm(op: *WriteOp) void {
    const base: [*]const u8 = @ptrCast(op.view.buf.?);
    const remaining = base[op.written..@intCast(op.view.len)];
    const cptr: *ev.Completion = if (op.streaming) blk: {
        op.u = .{ .stream = ev.FileWriteStreaming.init(op.fd, ev.WriteBuf.fromSlice(remaining, op.iov[0..])) };
        break :blk &op.u.stream.c;
    } else blk: {
        op.u = .{ .pos = ev.FileWrite.init(op.fd, ev.WriteBuf.fromSlice(remaining, op.iov[0..]), op.base_offset + op.written) };
        break :blk &op.u.pos.c;
    };
    cptr.callback = fileWriteDone;
    cptr.userdata = op;
    sockExtra(op.fut).comp = cptr; // stable address (offset 0 of the union) across re-arms
    op.rt.loop.add(cptr);
}

fn fileWriteFinish(op: *WriteOp) void {
    c.Py_DecRef(op.fut);
    c.PyBuffer_Release(&op.view);
    gpa.destroy(op);
}

fn fileWriteDone(loop_ptr: *ev.Loop, comp: *ev.Completion) void {
    _ = loop_ptr;
    const op: *WriteOp = @ptrCast(@alignCast(comp.userdata.?));
    const outcome: OpOutcome = if (sockExtra(op.fut).cancel_requested)
        .{ .ok = null }
    else blk: {
        const res = if (op.streaming) op.u.stream.getResult() else op.u.pos.getResult();
        if (res) |n| {
            op.written += n;
            if (n != 0 and op.written < @as(usize, @intCast(op.view.len))) {
                writeArm(op); // short write: send the rest
                break :blk .{ .pending = {} };
            }
            break :blk okOrOom(c.PyLong_FromSize_t(op.written));
        } else |err| break :blk .{ .err = err };
    };
    if (finishSockOp(op.fut, outcome)) fileWriteFinish(op);
}

fn startWrite(rt: *Runtime, self_obj: ?*c.PyObject, fd: zfs.fd_t, data: ?*c.PyObject, streaming: bool, offset: u64) ?*c.PyObject {
    const op = gpa.create(WriteOp) catch return c.PyErr_NoMemory();
    if (c.PyObject_GetBuffer(data, &op.view, c.PyBUF_SIMPLE) < 0) {
        gpa.destroy(op);
        return null;
    }
    const fut = newSockFuture(self_obj) orelse {
        c.PyBuffer_Release(&op.view);
        gpa.destroy(op);
        return null;
    };
    op.fut = fut;
    c.Py_IncRef(fut);
    op.rt = rt;
    op.fd = fd;
    op.written = 0;
    op.base_offset = offset;
    op.streaming = streaming;
    if (op.view.len == 0) {
        const zero = c.PyLong_FromLong(0) orelse {
            c.Py_DecRef(fut); // op's ref
            fileWriteFinish(op);
            return null;
        };
        futureSetResult(fut, zero);
        c.Py_DecRef(zero);
        fileWriteFinish(op);
        return fut;
    }
    writeArm(op);
    return fut;
}

/// _file_pwrite(fd, data, offset) -> Future[int]
fn loopFilePwrite(self_obj: ?*c.PyObject, args: ?*c.PyObject) callconv(.c) ?*c.PyObject {
    const rt = rtOf(self_obj) orelse return closedError();
    const fd = fileFdArg(args, 0) orelse return null;
    const data = c.PyTuple_GetItem(args, 1) orelse return null;
    const offset = offsetArg(args, 2) orelse return null;
    return startWrite(rt, self_obj, fd, data, false, offset);
}

/// _file_write(fd, data) -> Future[int] (streaming, at the OS position)
fn loopFileWrite(self_obj: ?*c.PyObject, args: ?*c.PyObject) callconv(.c) ?*c.PyObject {
    const rt = rtOf(self_obj) orelse return closedError();
    const fd = fileFdArg(args, 0) orelse return null;
    const data = c.PyTuple_GetItem(args, 1) orelse return null;
    return startWrite(rt, self_obj, fd, data, true, 0);
}

// -- fsync / truncate / size -------------------------------------------------

const SyncOp = struct { sync: ev.FileSync, fut: *c.PyObject };

fn fileSyncDone(loop_ptr: *ev.Loop, comp: *ev.Completion) void {
    _ = loop_ptr;
    const op: *SyncOp = @ptrCast(@alignCast(comp.userdata.?));
    const outcome: OpOutcome = if (op.sync.getResult()) |_| .{ .ok = null } else |err| .{ .err = err };
    _ = finishSockOp(op.fut, outcome);
    c.Py_DecRef(op.fut);
    gpa.destroy(op);
}

/// _file_fsync(fd, datasync) -> Future[None]
fn loopFileFsync(self_obj: ?*c.PyObject, args: ?*c.PyObject) callconv(.c) ?*c.PyObject {
    const rt = rtOf(self_obj) orelse return closedError();
    const fd = fileFdArg(args, 0) orelse return null;
    const datasync = c.PyObject_IsTrue(c.PyTuple_GetItem(args, 1) orelse return null) == 1;
    const fut = newSockFuture(self_obj) orelse return null;
    const op = gpa.create(SyncOp) catch {
        c.Py_DecRef(fut);
        return c.PyErr_NoMemory();
    };
    op.fut = fut;
    c.Py_IncRef(fut);
    op.sync = ev.FileSync.init(fd, .{ .only_data = datasync });
    op.sync.c.callback = fileSyncDone;
    op.sync.c.userdata = op;
    sockExtra(fut).comp = &op.sync.c;
    rt.loop.add(&op.sync.c);
    return fut;
}

const SetSizeOp = struct { set: ev.FileSetSize, fut: *c.PyObject };

fn fileTruncateDone(loop_ptr: *ev.Loop, comp: *ev.Completion) void {
    _ = loop_ptr;
    const op: *SetSizeOp = @ptrCast(@alignCast(comp.userdata.?));
    const outcome: OpOutcome = if (op.set.getResult()) |_| .{ .ok = null } else |err| .{ .err = err };
    _ = finishSockOp(op.fut, outcome);
    c.Py_DecRef(op.fut);
    gpa.destroy(op);
}

/// _file_truncate(fd, size) -> Future[None]
fn loopFileTruncate(self_obj: ?*c.PyObject, args: ?*c.PyObject) callconv(.c) ?*c.PyObject {
    const rt = rtOf(self_obj) orelse return closedError();
    const fd = fileFdArg(args, 0) orelse return null;
    const size = offsetArg(args, 1) orelse return null;
    const fut = newSockFuture(self_obj) orelse return null;
    const op = gpa.create(SetSizeOp) catch {
        c.Py_DecRef(fut);
        return c.PyErr_NoMemory();
    };
    op.fut = fut;
    c.Py_IncRef(fut);
    op.set = ev.FileSetSize.init(fd, size);
    op.set.c.callback = fileTruncateDone;
    op.set.c.userdata = op;
    sockExtra(fut).comp = &op.set.c;
    rt.loop.add(&op.set.c);
    return fut;
}

const SizeOp = struct { size: ev.FileSize, fut: *c.PyObject };

fn fileSizeDone(loop_ptr: *ev.Loop, comp: *ev.Completion) void {
    _ = loop_ptr;
    const op: *SizeOp = @ptrCast(@alignCast(comp.userdata.?));
    const outcome: OpOutcome = if (op.size.getResult()) |sz|
        okOrOom(c.PyLong_FromUnsignedLongLong(@intCast(sz)))
    else |err|
        .{ .err = err };
    _ = finishSockOp(op.fut, outcome);
    c.Py_DecRef(op.fut);
    gpa.destroy(op);
}

/// _file_size(fd) -> Future[int]
fn loopFileSize(self_obj: ?*c.PyObject, args: ?*c.PyObject) callconv(.c) ?*c.PyObject {
    const rt = rtOf(self_obj) orelse return closedError();
    const fd = fileFdArg(args, 0) orelse return null;
    const fut = newSockFuture(self_obj) orelse return null;
    const op = gpa.create(SizeOp) catch {
        c.Py_DecRef(fut);
        return c.PyErr_NoMemory();
    };
    op.fut = fut;
    c.Py_IncRef(fut);
    op.size = ev.FileSize.init(fd);
    op.size.c.callback = fileSizeDone;
    op.size.c.userdata = op;
    sockExtra(fut).comp = &op.size.c;
    rt.loop.add(&op.size.c);
    return fut;
}

// ---------------------------------------------------------------------------
// Native Transport
//
// Implements the asyncio Transport interface directly on ev Net completions:
// the read side issues a NetRecv and delivers protocol.data_received() straight
// from the completion callback (no per-read coroutine), re-arming until paused
// or closed. The write side pins each buffer into an iovec accumulator and
// sends it with a single vectored NetSend at the end of the loop iteration;
// while that send is in flight further writes accumulate in order and drain
// when it completes, so nothing is ever sent ahead of buffered data. High/low
// water marks drive protocol flow control.
// ---------------------------------------------------------------------------

var transport_type: ?*c.PyObject = null;
var str_connection_made: ?*c.PyObject = null;
var str_data_received: ?*c.PyObject = null;
var str_eof_received: ?*c.PyObject = null;
var str_connection_lost: ?*c.PyObject = null;
var str_pause_writing: ?*c.PyObject = null;
var str_resume_writing: ?*c.PyObject = null;
var str_close: ?*c.PyObject = null;
var str_detach: ?*c.PyObject = null; // asyncio Server._detach
var str_sock_detach: ?*c.PyObject = null; // socket.detach
var str_fileno: ?*c.PyObject = null;
var str_get_buffer: ?*c.PyObject = null;
var str_buffer_updated: ?*c.PyObject = null;
var buffered_protocol_type: ?*c.PyObject = null; // asyncio.BufferedProtocol
var py_neg_one: ?*c.PyObject = null; // get_buffer(-1) sizehint

const read_size: usize = 64 * 1024;
const default_high_water: usize = 64 * 1024;
const default_low_water: usize = 16 * 1024;

const TransportState = struct {
    selfobj: *c.PyObject, // the owning TransportObject (borrowed; ref'd per op)
    loop: *ev.Loop,
    rt: *Runtime, // owning runtime, for the end-of-iteration flush list
    protocol: ?*c.PyObject, // strong
    sockobj: ?*c.PyObject, // strong (Python socket)
    extra: ?*c.PyObject, // strong (dict for get_extra_info)
    server: ?*c.PyObject, // strong or null
    loop_obj: ?*c.PyObject = null, // strong; the Python loop, for call_exception_handler
    fd: osnet.fd_t,

    recv: ev.NetRecv = undefined,
    recv_iov: [1]iovec = undefined,
    recv_buf: []u8,
    reading: bool = false,
    buffered_proto: bool = false, // protocol implements get_buffer/buffer_updated
    recv_pinned: bool = false, // the in-flight recv reads into a protocol buffer
    recv_pin: c.Py_buffer = undefined, // that pinned buffer

    send: ev.NetSend = undefined,
    out_iov: std.ArrayListUnmanaged(iovec_const) = .empty, // accumulator, pinned not copied
    out_pin: std.ArrayListUnmanaged(c.Py_buffer) = .empty,
    send_iov: std.ArrayListUnmanaged(iovec_const) = .empty, // in-flight NetSend snapshot
    send_pin: std.ArrayListUnmanaged(c.Py_buffer) = .empty,
    buffered: usize = 0, // total unsent bytes, for flow control
    high_water: usize = default_high_water, // pause_writing above this
    low_water: usize = default_low_water, // resume_writing at/below this
    sending: bool = false,
    flush_next: ?*TransportState = null, // next in rt.flush_head
    flush_queued: bool = false,

    close_exc: ?*c.PyObject = null, // strong; exception to hand connection_lost (SSL _force_close)
    live_next: ?*TransportState = null, // rt.live_transports list
    live_prev: ?*TransportState = null,
    paused: bool = false, // read paused
    closing: bool = false,
    aborting: bool = false,
    eof_written: bool = false,
    protocol_paused: bool = false, // write flow control
    conn_lost_called: bool = false,
    fd_closing: bool = false, // NetClose in flight; finalize deferred to its completion
};

const TransportObject = extern struct {
    ob_base: c.PyObject,
    st: ?*TransportState,
};

fn tsOf(self_obj: ?*c.PyObject) ?*TransportState {
    const self: *TransportObject = @ptrCast(@alignCast(self_obj));
    return self.st;
}

// -- reading -----------------------------------------------------------------

fn transportArmRecv(st: *TransportState) void {
    if (st.reading or st.paused or st.closing) return;
    // BufferedProtocol path: recv straight into the protocol's own buffer (no
    // per-read PyBytes). Otherwise recv into our buffer and deliver a bytes.
    const buf: []u8 = if (st.buffered_proto) blk: {
        const bufobj = c.PyObject_CallMethodOneArg(st.protocol, str_get_buffer, py_neg_one) orelse {
            transportFatalPyErr(st);
            return;
        };
        const rc = c.PyObject_GetBuffer(bufobj, &st.recv_pin, c.PyBUF_WRITABLE);
        c.Py_DecRef(bufobj); // the Py_buffer holds its own ref now
        if (rc < 0) {
            transportFatalPyErr(st);
            return;
        }
        const len: usize = @intCast(st.recv_pin.len);
        if (len == 0) {
            c.PyBuffer_Release(&st.recv_pin);
            _ = c.PyErr_SetString(c.PyExc_RuntimeError, "get_buffer() returned an empty buffer");
            transportFatalPyErr(st);
            return;
        }
        st.recv_pinned = true;
        break :blk @as([*]u8, @ptrCast(st.recv_pin.buf.?))[0..len];
    } else st.recv_buf;

    st.recv = ev.NetRecv.init(st.fd, ev.ReadBuf.fromSlice(buf, st.recv_iov[0..]), .{});
    st.recv.c.callback = transportReadDone;
    st.recv.c.userdata = st;
    st.reading = true;
    c.Py_IncRef(st.selfobj); // keep the transport alive while the op is in flight
    st.loop.add(&st.recv.c);
}

fn transportReadDone(loop_ptr: *ev.Loop, comp: *ev.Completion) void {
    _ = loop_ptr;
    const st: *TransportState = @ptrCast(@alignCast(comp.userdata.?));
    defer c.Py_DecRef(st.selfobj);
    st.reading = false;
    // Release the get_buffer pin (if this recv used one) once, up front.
    const pinned = st.recv_pinned;
    if (pinned) {
        c.PyBuffer_Release(&st.recv_pin);
        st.recv_pinned = false;
    }

    if (st.closing) {
        transportFinishIfIdle(st);
        return;
    }
    if (comp.cast(ev.NetRecv).getResult()) |n| {
        if (n == 0) {
            transportEof(st);
            return;
        }
        const r = if (pinned) blk: {
            // Buffered protocol: the data is already in its buffer; just notify.
            const nobj = c.PyLong_FromSize_t(n) orelse {
                transportFatalPyErr(st);
                return;
            };
            const res = c.PyObject_CallMethodOneArg(st.protocol, str_buffer_updated, nobj);
            c.Py_DecRef(nobj);
            break :blk res;
        } else blk: {
            const bytes = c.PyBytes_FromStringAndSize(st.recv_buf.ptr, @intCast(n)) orelse {
                transportFatalPyErr(st);
                return;
            };
            const res = c.PyObject_CallMethodOneArg(st.protocol, str_data_received, bytes);
            c.Py_DecRef(bytes);
            break :blk res;
        };
        if (r == null) {
            transportFatalPyErr(st);
            return;
        }
        c.Py_DecRef(r);
        // the callback may have paused or closed us; re-check before re-arming.
        if (!st.closing and !st.paused) transportArmRecv(st);
    } else |err| {
        transportFatalOsError(st, err);
    }
}

fn transportEof(st: *TransportState) void {
    const keep = if (st.protocol) |p| blk: {
        const r = c.PyObject_CallMethodNoArgs(p, str_eof_received) orelse {
            transportFatalPyErr(st);
            break :blk true; // already handled
        };
        const truthy = c.PyObject_IsTrue(r) == 1;
        c.Py_DecRef(r);
        break :blk truthy;
    } else false;
    if (!keep) transportDoClose(st);
}

// -- writing -----------------------------------------------------------------

fn rawShutdownWrite(fd: osnet.fd_t) void {
    osnet.shutdown(fd, .send) catch {};
}

// Cap iovecs per NetSend at the kernel's IOV_MAX; any overflow rides the next
// send once this batch's consumed prefix is trimmed.
const max_send_iov = 1024;

fn transportStartSend(st: *TransportState) void {
    if (st.sending or st.out_iov.items.len == 0) return;
    std.mem.swap(std.ArrayListUnmanaged(iovec_const), &st.out_iov, &st.send_iov);
    std.mem.swap(std.ArrayListUnmanaged(c.Py_buffer), &st.out_pin, &st.send_pin);
    transportArmSend(st);
}

fn transportArmSend(st: *TransportState) void {
    const n = @min(st.send_iov.items.len, max_send_iov);
    st.send = ev.NetSend.init(st.fd, .{ .iovecs = st.send_iov.items[0..n] }, .{});
    st.send.c.callback = transportWriteDone;
    st.send.c.userdata = st;
    st.sending = true;
    c.Py_IncRef(st.selfobj); // keep the transport alive while the op is in flight
    st.loop.add(&st.send.c);
}

// Release pins covered by an n-byte send and trim a straddling iovec; leftover
// entries (partial send, or past IOV_MAX) ride the next arm.
fn transportConsumeSent(st: *TransportState, n_sent: usize) void {
    var remaining = n_sent;
    var i: usize = 0;
    const iovs = st.send_iov.items;
    const pins = st.send_pin.items;
    while (i < iovs.len and remaining >= iovs[i].len) {
        remaining -= iovs[i].len;
        st.buffered -= iovs[i].len;
        c.PyBuffer_Release(&pins[i]);
        i += 1;
    }
    if (i < iovs.len and remaining > 0) {
        iovAdvance(&iovs[i], remaining); // advance into the partially-sent buffer
        st.buffered -= remaining;
    }
    if (i > 0) {
        const nrem = iovs.len - i;
        std.mem.copyForwards(iovec_const, st.send_iov.items[0..nrem], st.send_iov.items[i..]);
        std.mem.copyForwards(c.Py_buffer, st.send_pin.items[0..nrem], st.send_pin.items[i..]);
        st.send_iov.items.len = nrem;
        st.send_pin.items.len = nrem;
    }
}

fn transportWriteDone(loop_ptr: *ev.Loop, comp: *ev.Completion) void {
    _ = loop_ptr;
    const st: *TransportState = @ptrCast(@alignCast(comp.userdata.?));
    defer c.Py_DecRef(st.selfobj);
    st.sending = false;

    if (st.aborting) {
        transportFinishIfIdle(st); // in-flight pins are released in connection_lost
        return;
    }
    if (comp.cast(ev.NetSend).getResult()) |n| {
        transportConsumeSent(st, n);
        if (st.send_iov.items.len > 0) {
            transportArmSend(st); // partial send, or iovecs past IOV_MAX
            return;
        }
        transportMaybeResume(st);
        if (st.out_iov.items.len > 0) {
            transportStartSend(st); // drain writes accumulated during the send
            return;
        }
        if (st.eof_written and !st.closing) rawShutdownWrite(st.fd);
        if (st.closing) transportFinishIfIdle(st);
    } else |err| {
        if (st.closing) {
            transportFinishIfIdle(st);
        } else {
            transportFatalOsError(st, err);
        }
    }
}

// -- write flush -------------------------------------------------------------

fn transportQueueFlush(st: *TransportState) void {
    if (st.flush_queued) return;
    st.flush_queued = true;
    c.Py_IncRef(st.selfobj); // keep the transport alive while queued
    st.flush_next = st.rt.flush_head;
    st.rt.flush_head = st;
}

// Arm each queued transport's coalesced send at the end of a run_forever
// iteration.
fn transportFlushAll(rt: *Runtime) void {
    var node = rt.flush_head;
    rt.flush_head = null;
    while (node) |st| {
        node = st.flush_next;
        st.flush_next = null;
        st.flush_queued = false;
        transportStartSend(st);
        c.Py_DecRef(st.selfobj); // matched to transportQueueFlush
    }
}

fn transportMaybePause(st: *TransportState) void {
    if (!st.protocol_paused and st.buffered > st.high_water) {
        st.protocol_paused = true;
        callProtoNoArgs(st, str_pause_writing);
    }
}

fn transportMaybeResume(st: *TransportState) void {
    if (st.protocol_paused and st.buffered <= st.low_water) {
        st.protocol_paused = false;
        callProtoNoArgs(st, str_resume_writing);
    }
}

fn callProtoNoArgs(st: *TransportState, name: ?*c.PyObject) void {
    if (st.protocol) |p| {
        const r = c.PyObject_CallMethodNoArgs(p, name);
        if (r == null) c.PyErr_WriteUnraisable(p) else c.Py_DecRef(r);
    }
}

// -- lifecycle ---------------------------------------------------------------

// Tear down a broken connection like abort(). The fd must stay open until any
// in-flight recv/send is reaped (their completions still fire once), so we
// cancel and let the completions drive connection_lost; closing the fd here
// would resurface as EBADF on the pending op.
fn transportAbortInflight(st: *TransportState) void {
    if (st.conn_lost_called) return;
    st.closing = true;
    st.aborting = true; // writeDone/readDone take the finish path, no flush
    if (st.reading) st.loop.cancel(&st.recv.c);
    if (st.sending) st.loop.cancel(&st.send.c);
    transportFinishIfIdle(st); // only fires connection_lost once nothing is in flight
}

/// Map a zio net error to the matching Python exception CLASS (the OS-portable
/// semantic category -- no errno needed), instantiated with the error name.
fn transportMakeError(err: anyerror) ?*c.PyObject {
    const exc_type = pyExcTypeForZigError(err);
    const name = @errorName(err);
    const msg = c.PyUnicode_FromStringAndSize(name.ptr, @intCast(name.len)) orelse return null;
    defer c.Py_DecRef(msg);
    return c.PyObject_CallFunctionObjArgs(exc_type, msg, @as(?*c.PyObject, null));
}

/// Tear the connection down on a fatal error, handing exc to connection_lost
/// (instead of losing it). `report` routes exc to the loop's exception handler
/// too -- asyncio does this only for non-OSError fatals (a protocol bug), not
/// for a plain connection reset, which is delivered quietly.
fn transportReportFatal(st: *TransportState, exc: ?*c.PyObject, msg: [*c]const u8, report: bool) void {
    if (exc) |e| {
        if (report) {
            if (st.loop_obj) |loop| {
                if (c.PyDict_New()) |dict| {
                    defer c.Py_DecRef(dict);
                    if (c.PyUnicode_FromString(msg)) |m| {
                        _ = c.PyDict_SetItemString(dict, "message", m);
                        c.Py_DecRef(m);
                    }
                    _ = c.PyDict_SetItemString(dict, "exception", e);
                    _ = c.PyDict_SetItemString(dict, "transport", st.selfobj);
                    if (st.protocol) |p| _ = c.PyDict_SetItemString(dict, "protocol", p);
                    const r = c.PyObject_CallMethodOneArg(loop, str_call_exception_handler, dict);
                    if (r == null) c.PyErr_WriteUnraisable(loop) else c.Py_DecRef(r);
                } else c.PyErr_Clear();
            }
        }
        if (st.close_exc == null) { // hand it to connection_lost
            c.Py_IncRef(e);
            st.close_exc = e;
        }
    }
    transportAbortInflight(st);
}

fn transportFatalOsError(st: *TransportState, err: anyerror) void {
    const exc = transportMakeError(err);
    defer if (exc) |e| c.Py_DecRef(e);
    transportReportFatal(st, exc, "Fatal error on transport", false); // reset: quiet
}

fn transportFatalPyErr(st: *TransportState) void {
    // A protocol callback raised: deliver that exception and report the bug.
    const exc: ?*c.PyObject = if (c.PyErr_Occurred() != null) c.PyErr_GetRaisedException() else null;
    defer if (exc) |e| c.Py_DecRef(e);
    transportReportFatal(st, exc, "Fatal error on transport (protocol callback failed)", true);
}

fn transportDoClose(st: *TransportState) void {
    if (st.closing) return;
    st.closing = true;
    if (st.reading) st.loop.cancel(&st.recv.c); // stop reading
    transportStartSend(st); // flush buffered writes before finishing
    transportFinishIfIdle(st);
}

fn transportFinishIfIdle(st: *TransportState) void {
    // No buffered writes either: a close() with data still queued has to drain
    // it (!sending covers the in-flight NetSend, out_iov the accumulator) before
    // connection_lost releases the pins.
    if (st.closing and !st.reading and !st.sending and st.out_iov.items.len == 0) {
        transportBeginFinish(st);
    }
}

// A socket zio has done I/O on must be closed through NetClose so zio drops its
// persistent registration; a plain close leaves a stale sock_table entry that a
// reused fd number would collide with on kqueue/epoll (park finds the stale
// owner and skips re-registering, so the new socket never wakes). NetClose is
// async, and we finalize (connection_lost + cleanup) only when it lands, so a
// resolved wait_closed() means the fd is really gone.
const NetCloseOp = struct {
    close: ev.NetClose,
    st: *TransportState,
};

fn netCloseDone(loop_ptr: *ev.Loop, comp: *ev.Completion) void {
    _ = loop_ptr;
    const op: *NetCloseOp = @ptrCast(@alignCast(comp.userdata.?));
    const st = op.st;
    gpa.destroy(op);
    st.fd_closing = false;
    transportFinalize(st);
    c.Py_DecRef(st.selfobj); // release the keep-alive taken when the close was armed
}

// Begin closing once no recv/send is in flight. Normally: detach the Python
// socket and close the fd via NetClose, deferring connection_lost to its
// completion. During loop teardown the registration dies with the loop, so a
// plain close + immediate finalize is enough.
fn transportBeginFinish(st: *TransportState) void {
    if (st.conn_lost_called or st.fd_closing) return;
    if (st.sockobj) |s| {
        if (!st.rt.closing) {
            if (c.PyObject_CallMethodNoArgs(s, str_sock_detach)) |d| {
                c.Py_DecRef(d); // detach hands us the fd; NetClose closes it
                const op = gpa.create(NetCloseOp) catch {
                    osnet.close(st.fd); // OOM: skip the async round-trip
                    transportFinalize(st);
                    return;
                };
                op.st = st;
                op.close = ev.NetClose.init(st.fd);
                op.close.c.callback = netCloseDone;
                op.close.c.userdata = op;
                st.fd_closing = true;
                c.Py_IncRef(st.selfobj); // keep the transport alive until the close lands
                st.loop.add(&op.close.c);
                return;
            }
            c.PyErr_Clear(); // detach failed (unlikely): fall through to a plain close
        }
        const r = c.PyObject_CallMethodNoArgs(s, str_close);
        if (r) |x| c.Py_DecRef(x) else c.PyErr_Clear();
    }
    transportFinalize(st);
}

fn transportFinalize(st: *TransportState) void {
    if (st.conn_lost_called) return;
    st.conn_lost_called = true;
    transportUnlink(st);
    if (st.protocol) |p| {
        const reason = st.close_exc orelse borrowNone();
        const r = c.PyObject_CallMethodOneArg(p, str_connection_lost, reason);
        if (r == null) c.PyErr_WriteUnraisable(p) else c.Py_DecRef(r);
    }
    clearRef(&st.close_exc);
    if (st.server) |srv| {
        const r = c.PyObject_CallMethodNoArgs(srv, str_detach);
        if (r) |x| c.Py_DecRef(x) else c.PyErr_Clear();
    }
    // Release Python refs and native buffers; the object shell lives until its
    // refcount hits zero (dealloc), but it holds nothing more after this.
    clearRef(&st.protocol);
    clearRef(&st.sockobj);
    clearRef(&st.server);
    clearRef(&st.extra);
    clearRef(&st.loop_obj);
    if (st.recv_buf.len != 0) {
        gpa.free(st.recv_buf);
        st.recv_buf = &.{};
    }
    // Release held write pins; the NetSend is already reaped (we gate on !sending).
    for (st.out_pin.items) |*pb| c.PyBuffer_Release(pb);
    for (st.send_pin.items) |*pb| c.PyBuffer_Release(pb);
    st.out_iov.deinit(gpa);
    st.out_iov = .empty;
    st.out_pin.deinit(gpa);
    st.out_pin = .empty;
    st.send_iov.deinit(gpa);
    st.send_iov = .empty;
    st.send_pin.deinit(gpa);
    st.send_pin = .empty;
    st.buffered = 0;
}

// -- Python-visible methods --------------------------------------------------

fn transportWrite(self_obj: ?*c.PyObject, data: ?*c.PyObject) callconv(.c) ?*c.PyObject {
    const st = tsOf(self_obj) orelse return newNone();
    if (st.eof_written) {
        _ = c.PyErr_SetString(c.PyExc_RuntimeError, "Cannot call write() after write_eof()");
        return null;
    }
    if (st.closing or st.conn_lost_called) return newNone();

    var view: c.Py_buffer = undefined;
    if (c.PyObject_GetBuffer(data, &view, c.PyBUF_SIMPLE) < 0) return null;
    const len: usize = @intCast(view.len);
    if (len == 0) {
        c.PyBuffer_Release(&view);
        return newNone();
    }

    // Keep the buffer pinned (no copy); released once the bytes are sent.
    const iov_base: [*]const u8 = @ptrCast(view.buf.?);
    const iov = osnet.iovecConstFromSlice(iov_base[0..len]);
    st.out_iov.append(gpa, iov) catch {
        c.PyBuffer_Release(&view);
        return c.PyErr_NoMemory();
    };
    st.out_pin.append(gpa, view) catch {
        _ = st.out_iov.pop();
        c.PyBuffer_Release(&view);
        return c.PyErr_NoMemory();
    };
    st.buffered += len;
    transportMaybePause(st);
    if (!st.sending) transportQueueFlush(st);
    return newNone();
}

fn transportWritelines(self_obj: ?*c.PyObject, seq: ?*c.PyObject) callconv(.c) ?*c.PyObject {
    // Pin each buffer as its own iovec (zero-copy scatter), not a joined copy.
    const fast = c.PySequence_Fast(seq, "writelines() argument must be an iterable of bytes-like objects") orelse return null;
    defer c.Py_DecRef(fast);
    const n = c.PySequence_Size(fast);
    if (n < 0) return null;
    var i: c.Py_ssize_t = 0;
    while (i < n) : (i += 1) {
        const item = c.PySequence_GetItem(fast, i) orelse return null; // new ref
        const r = transportWrite(self_obj, item);
        c.Py_DecRef(item);
        if (r == null) return null;
        c.Py_DecRef(r);
    }
    return newNone();
}

fn transportWriteEof(self_obj: ?*c.PyObject, ignored: ?*c.PyObject) callconv(.c) ?*c.PyObject {
    _ = ignored;
    const st = tsOf(self_obj) orelse return newNone();
    if (st.eof_written or st.closing) return newNone();
    st.eof_written = true;
    // If nothing is pending, shut down the write half now; otherwise the
    // NetSend completion does it once the buffered data has gone out.
    if (!st.sending and st.out_iov.items.len == 0) rawShutdownWrite(st.fd);
    return newNone();
}

fn transportCanWriteEof(self_obj: ?*c.PyObject, ignored: ?*c.PyObject) callconv(.c) ?*c.PyObject {
    _ = self_obj;
    _ = ignored;
    return c.PyBool_FromLong(1);
}

fn transportClose(self_obj: ?*c.PyObject, ignored: ?*c.PyObject) callconv(.c) ?*c.PyObject {
    _ = ignored;
    const st = tsOf(self_obj) orelse return newNone();
    transportDoClose(st);
    return newNone();
}

fn transportForceAbort(st: *TransportState) void {
    if (st.conn_lost_called) return;
    // Discard queued writes; clear out_pin so connection_lost, which also
    // releases it, can't double-release. In-flight pins drain there.
    for (st.out_pin.items) |*pb| c.PyBuffer_Release(pb);
    for (st.out_iov.items) |iov| st.buffered -= iov.len;
    st.out_iov.clearRetainingCapacity();
    st.out_pin.clearRetainingCapacity();
    transportAbortInflight(st);
}

fn transportAbort(self_obj: ?*c.PyObject, ignored: ?*c.PyObject) callconv(.c) ?*c.PyObject {
    _ = ignored;
    if (tsOf(self_obj)) |st| transportForceAbort(st);
    return newNone();
}

/// _force_close(exc): SSLProtocol tears the raw connection down through this and
/// relies on connection_lost(exc) to carry the reason (e.g. a cert error), so we
/// stash exc in close_exc for transportFinalize.
fn transportForceClose(self_obj: ?*c.PyObject, exc: ?*c.PyObject) callconv(.c) ?*c.PyObject {
    if (tsOf(self_obj)) |st| {
        if (exc) |e| {
            if (e != borrowNone() and st.close_exc == null) {
                c.Py_IncRef(e);
                st.close_exc = e;
            }
        }
        transportForceAbort(st);
    }
    return newNone();
}

fn transportIsClosing(self_obj: ?*c.PyObject, ignored: ?*c.PyObject) callconv(.c) ?*c.PyObject {
    _ = ignored;
    const closing = if (tsOf(self_obj)) |st| st.closing else true;
    return c.PyBool_FromLong(@intFromBool(closing));
}

fn transportIsReading(self_obj: ?*c.PyObject, ignored: ?*c.PyObject) callconv(.c) ?*c.PyObject {
    _ = ignored;
    const reading = if (tsOf(self_obj)) |st| (!st.paused and !st.closing) else false;
    return c.PyBool_FromLong(@intFromBool(reading));
}

fn transportPauseReading(self_obj: ?*c.PyObject, ignored: ?*c.PyObject) callconv(.c) ?*c.PyObject {
    _ = ignored;
    if (tsOf(self_obj)) |st| st.paused = true;
    return newNone();
}

fn transportResumeReading(self_obj: ?*c.PyObject, ignored: ?*c.PyObject) callconv(.c) ?*c.PyObject {
    _ = ignored;
    if (tsOf(self_obj)) |st| {
        if (st.paused) {
            st.paused = false;
            transportArmRecv(st);
        }
    }
    return newNone();
}

fn transportStartReading(self_obj: ?*c.PyObject, ignored: ?*c.PyObject) callconv(.c) ?*c.PyObject {
    _ = ignored;
    if (tsOf(self_obj)) |st| transportArmRecv(st);
    return newNone();
}

fn transportGetExtraInfo(self_obj: ?*c.PyObject, args: ?*c.PyObject) callconv(.c) ?*c.PyObject {
    const st = tsOf(self_obj) orelse return newNone();
    const name = c.PyTuple_GetItem(args, 0) orelse return null;
    if (st.extra) |extra| {
        if (c.PyDict_GetItemWithError(extra, name)) |v| {
            c.Py_IncRef(v);
            return v;
        }
    }
    if (c.PyErr_Occurred() != null) return null;
    if (c.PyTuple_Size(args) >= 2) {
        const dflt = c.PyTuple_GetItem(args, 1).?;
        c.Py_IncRef(dflt);
        return dflt;
    }
    return newNone();
}

fn transportGetWriteBufferSize(self_obj: ?*c.PyObject, ignored: ?*c.PyObject) callconv(.c) ?*c.PyObject {
    _ = ignored;
    const size = if (tsOf(self_obj)) |st| st.buffered else 0;
    return c.PyLong_FromSize_t(size);
}

fn transportGetWriteBufferLimits(self_obj: ?*c.PyObject, ignored: ?*c.PyObject) callconv(.c) ?*c.PyObject {
    _ = ignored;
    const st = tsOf(self_obj) orelse return c.Py_BuildValue("(nn)", @as(c_long, 0), @as(c_long, 0));
    return c.Py_BuildValue("(nn)", @as(c_long, @intCast(st.low_water)), @as(c_long, @intCast(st.high_water)));
}

/// set_write_buffer_limits(high=None, low=None): tune the pause/resume_writing
/// water marks. Derives defaults exactly like asyncio's FlowControlMixin.
fn transportSetWriteBufferLimits(self_obj: ?*c.PyObject, args: ?*c.PyObject, kwargs: ?*c.PyObject) callconv(.c) ?*c.PyObject {
    const st = tsOf(self_obj) orelse return newNone();
    var high_obj: ?*c.PyObject = borrowNone();
    var low_obj: ?*c.PyObject = borrowNone();
    if (args) |a| {
        const n = c.PyTuple_Size(a);
        if (n >= 1) high_obj = c.PyTuple_GetItem(a, 0);
        if (n >= 2) low_obj = c.PyTuple_GetItem(a, 1);
    }
    if (kwargs) |kw| {
        if (c.PyDict_GetItemString(kw, "high")) |v| high_obj = v;
        if (c.PyDict_GetItemString(kw, "low")) |v| low_obj = v;
    }

    const none = borrowNone();
    var high: c_longlong = 0;
    var low: c_longlong = 0;
    const has_high = high_obj != none;
    const has_low = low_obj != none;
    if (has_high) {
        high = c.PyLong_AsLongLong(high_obj);
        if (high == -1 and c.PyErr_Occurred() != null) return null;
    }
    if (has_low) {
        low = c.PyLong_AsLongLong(low_obj);
        if (low == -1 and c.PyErr_Occurred() != null) return null;
    }
    if (!has_high) high = if (has_low) 4 * low else @intCast(default_high_water);
    if (!has_low) low = @divTrunc(high, 4);
    if (!(high >= low and low >= 0)) {
        _ = c.PyErr_Format(c.PyExc_ValueError, "high (%lld) must be >= low (%lld) must be >= 0", high, low);
        return null;
    }
    st.high_water = @intCast(high);
    st.low_water = @intCast(low);
    transportMaybePause(st); // lowering high may already warrant a pause
    return newNone();
}

fn transportGetProtocol(self_obj: ?*c.PyObject, ignored: ?*c.PyObject) callconv(.c) ?*c.PyObject {
    _ = ignored;
    if (tsOf(self_obj)) |st| {
        if (st.protocol) |p| {
            c.Py_IncRef(p);
            return p;
        }
    }
    return newNone();
}

fn transportDetectBuffered(st: *TransportState) void {
    st.buffered_proto = if (st.protocol) |p|
        c.PyObject_IsInstance(p, buffered_protocol_type.?) == 1
    else
        false;
}

fn transportSetProtocol(self_obj: ?*c.PyObject, proto: ?*c.PyObject) callconv(.c) ?*c.PyObject {
    if (tsOf(self_obj)) |st| {
        if (proto) |p| c.Py_IncRef(p);
        clearRef(&st.protocol);
        st.protocol = proto;
        transportDetectBuffered(st);
    }
    return newNone();
}

// The protocol<->transport reference cycle (protocol.transport = transport)
// is only collectable if the transport is GC-tracked. An in-flight recv/send
// holds a Py_IncRef on the transport, so GC can't collect one mid-I/O; clear
// only runs once nothing is armed.
fn transportTraverse(self_obj: ?*c.PyObject, visit: c.visitproc, arg: ?*anyopaque) callconv(.c) c_int {
    const self: *TransportObject = @ptrCast(@alignCast(self_obj));
    const st = self.st orelse return 0;
    inline for (.{ st.protocol, st.sockobj, st.extra, st.server, st.loop_obj }) |ref| {
        if (ref) |x| {
            const r = visit.?(x, arg);
            if (r != 0) return r;
        }
    }
    return 0;
}

fn transportClear(self_obj: ?*c.PyObject) callconv(.c) c_int {
    const self: *TransportObject = @ptrCast(@alignCast(self_obj));
    if (self.st) |st| {
        clearRef(&st.protocol);
        clearRef(&st.sockobj);
        clearRef(&st.extra);
        clearRef(&st.server);
        clearRef(&st.loop_obj);
    }
    return 0;
}

fn transportDealloc(self_obj: ?*c.PyObject) callconv(.c) void {
    c.PyObject_GC_UnTrack(self_obj);
    const self: *TransportObject = @ptrCast(@alignCast(self_obj));
    if (self.st) |st| {
        // If connection_lost never ran (e.g. object dropped early), transportFinalize
        // never unlinked us, so drop out of the live list before freeing `st` --
        // otherwise close()'s drain walks a freed node. Guarded: after finalize
        // both links are null and unlinking again would clear the whole list.
        if (!st.conn_lost_called) transportUnlink(st);
        // Likewise release refs finalize would have dropped.
        if (st.protocol) |p| c.Py_DecRef(p);
        if (st.sockobj) |s| c.Py_DecRef(s);
        if (st.extra) |e| c.Py_DecRef(e);
        if (st.server) |s| c.Py_DecRef(s);
        if (st.loop_obj) |l| c.Py_DecRef(l);
        if (st.close_exc) |e| c.Py_DecRef(e);
        if (st.recv_buf.len != 0) gpa.free(st.recv_buf);
        // If connection_lost never ran, write pins may still be held.
        for (st.out_pin.items) |*pb| c.PyBuffer_Release(pb);
        for (st.send_pin.items) |*pb| c.PyBuffer_Release(pb);
        st.out_iov.deinit(gpa);
        st.out_pin.deinit(gpa);
        st.send_iov.deinit(gpa);
        st.send_pin.deinit(gpa);
        gpa.destroy(st);
        self.st = null;
    }
    const tp = c.Py_TYPE(self_obj);
    const free_fn: c.freefunc = @ptrCast(@alignCast(c.PyType_GetSlot(tp, c.Py_tp_free)));
    free_fn.?(self_obj);
    c.Py_DecRef(@ptrCast(tp));
}

var transport_methods = [_]c.PyMethodDef{
    .{ .ml_name = "write", .ml_meth = transportWrite, .ml_flags = c.METH_O, .ml_doc = null },
    .{ .ml_name = "writelines", .ml_meth = transportWritelines, .ml_flags = c.METH_O, .ml_doc = null },
    .{ .ml_name = "write_eof", .ml_meth = transportWriteEof, .ml_flags = c.METH_NOARGS, .ml_doc = null },
    .{ .ml_name = "can_write_eof", .ml_meth = transportCanWriteEof, .ml_flags = c.METH_NOARGS, .ml_doc = null },
    .{ .ml_name = "close", .ml_meth = transportClose, .ml_flags = c.METH_NOARGS, .ml_doc = null },
    .{ .ml_name = "abort", .ml_meth = transportAbort, .ml_flags = c.METH_NOARGS, .ml_doc = null },
    .{ .ml_name = "_force_close", .ml_meth = transportForceClose, .ml_flags = c.METH_O, .ml_doc = null },
    .{ .ml_name = "is_closing", .ml_meth = transportIsClosing, .ml_flags = c.METH_NOARGS, .ml_doc = null },
    .{ .ml_name = "is_reading", .ml_meth = transportIsReading, .ml_flags = c.METH_NOARGS, .ml_doc = null },
    .{ .ml_name = "pause_reading", .ml_meth = transportPauseReading, .ml_flags = c.METH_NOARGS, .ml_doc = null },
    .{ .ml_name = "resume_reading", .ml_meth = transportResumeReading, .ml_flags = c.METH_NOARGS, .ml_doc = null },
    .{ .ml_name = "_start_reading", .ml_meth = transportStartReading, .ml_flags = c.METH_NOARGS, .ml_doc = null },
    .{ .ml_name = "get_extra_info", .ml_meth = transportGetExtraInfo, .ml_flags = c.METH_VARARGS, .ml_doc = null },
    .{ .ml_name = "get_write_buffer_size", .ml_meth = transportGetWriteBufferSize, .ml_flags = c.METH_NOARGS, .ml_doc = null },
    .{ .ml_name = "get_write_buffer_limits", .ml_meth = transportGetWriteBufferLimits, .ml_flags = c.METH_NOARGS, .ml_doc = null },
    .{ .ml_name = "set_write_buffer_limits", .ml_meth = @ptrCast(&transportSetWriteBufferLimits), .ml_flags = c.METH_VARARGS | c.METH_KEYWORDS, .ml_doc = null },
    .{ .ml_name = "get_protocol", .ml_meth = transportGetProtocol, .ml_flags = c.METH_NOARGS, .ml_doc = null },
    .{ .ml_name = "set_protocol", .ml_meth = transportSetProtocol, .ml_flags = c.METH_O, .ml_doc = null },
    .{ .ml_name = null, .ml_meth = null, .ml_flags = 0, .ml_doc = null },
};

var transport_slots = [_]c.PyType_Slot{
    .{ .slot = c.Py_tp_dealloc, .pfunc = @constCast(@ptrCast(&transportDealloc)) },
    .{ .slot = c.Py_tp_traverse, .pfunc = @constCast(@ptrCast(&transportTraverse)) },
    .{ .slot = c.Py_tp_clear, .pfunc = @constCast(@ptrCast(&transportClear)) },
    .{ .slot = c.Py_tp_methods, .pfunc = @ptrCast(&transport_methods) },
    .{ .slot = 0, .pfunc = null },
};

var transport_spec = c.PyType_Spec{
    .name = "_blazio.Transport",
    .basicsize = @sizeOf(TransportObject),
    .itemsize = 0,
    .flags = c.Py_TPFLAGS_DEFAULT | c.Py_TPFLAGS_HAVE_GC,
    .slots = &transport_slots,
};

/// _make_transport(sock, protocol, extra, server) -> Transport
/// Does not start reading or call connection_made; the Python layer schedules
/// those via call_soon after this returns.
fn loopMakeTransport(self_obj: ?*c.PyObject, args: ?*c.PyObject) callconv(.c) ?*c.PyObject {
    const rt = rtOf(self_obj) orelse return closedError();
    const sock = c.PyTuple_GetItem(args, 0) orelse return null;
    const protocol = c.PyTuple_GetItem(args, 1) orelse return null;
    const extra = c.PyTuple_GetItem(args, 2) orelse return null;
    const server = c.PyTuple_GetItem(args, 3) orelse return null; // None or a server

    const fd_obj = c.PyObject_CallMethodNoArgs(sock, str_fileno) orelse return null;
    defer c.Py_DecRef(fd_obj);
    const fd = sockFdFromPy(fd_obj) orelse return null;
    // Not every socket reaching here came through sock_connect/sock_accept:
    // create_connection(sock=...) passes one in, and the server's backlog drain
    // takes them straight from a synchronous socket.accept().
    iocpAssociate(rt, fd);

    const obj = c.PyType_GenericAlloc(@ptrCast(transport_type), 0) orelse return null;
    const self: *TransportObject = @ptrCast(@alignCast(obj));
    const st = gpa.create(TransportState) catch {
        c.Py_DecRef(obj);
        return c.PyErr_NoMemory();
    };
    const buf = gpa.alloc(u8, read_size) catch {
        gpa.destroy(st);
        c.Py_DecRef(obj);
        return c.PyErr_NoMemory();
    };
    c.Py_IncRef(protocol);
    c.Py_IncRef(sock);
    c.Py_IncRef(extra);
    const server_ref: ?*c.PyObject = if (server == borrowNone()) null else blk: {
        c.Py_IncRef(server);
        break :blk server;
    };
    st.* = .{
        .selfobj = obj,
        .loop = &rt.loop,
        .rt = rt,
        .protocol = protocol,
        .sockobj = sock,
        .extra = extra,
        .server = server_ref,
        .fd = fd,
        .recv_buf = buf,
    };
    self.st = st;
    c.Py_IncRef(self_obj.?); // loop stays alive while the transport does
    st.loop_obj = self_obj;
    transportLink(st); // track for close() drain
    transportDetectBuffered(st);
    return obj;
}

fn transportLink(st: *TransportState) void {
    st.live_next = st.rt.live_transports;
    st.live_prev = null;
    if (st.rt.live_transports) |head| head.live_prev = st;
    st.rt.live_transports = st;
}

fn transportUnlink(st: *TransportState) void {
    if (st.live_prev) |p| p.live_next = st.live_next else st.rt.live_transports = st.live_next;
    if (st.live_next) |n| n.live_prev = st.live_prev;
    st.live_next = null;
    st.live_prev = null;
}

// ---------------------------------------------------------------------------
// Running
// ---------------------------------------------------------------------------

/// Run every handle queued at entry (a snapshot, so callbacks scheduled during
/// the drain run on the next iteration). Returns false if a callback raised a
/// BaseException that must propagate out of run_forever.
fn drainReady(rt: *Runtime) bool {
    // Run the whole snapshotted batch even if a callback calls stop() midway;
    // only the outer run_forever loop observes rt.stopping (matches asyncio).
    const count = rt.ready.items.len - rt.ready_head;
    var i: usize = 0;
    while (i < count) : (i += 1) {
        const h = rt.ready.items[rt.ready_head];
        rt.ready_head += 1;
        // Every entry is one of our native Handles: a C field check and a
        // direct call, no attribute lookup or bound-method dispatch. runHandle
        // routes ordinary exceptions to loop.call_exception_handler and returns
        // <0 only for BaseException (SystemExit/KeyboardInterrupt).
        const handle: *HandleObject = @ptrCast(@alignCast(h));
        const err = if (handle.cancelled) false else runHandle(handle) < 0;
        c.Py_DecRef(h);
        if (err) return false;
    }
    // Compact the consumed prefix.
    if (rt.ready_head > 0) {
        const remaining = rt.ready.items.len - rt.ready_head;
        if (remaining > 0) {
            std.mem.copyForwards(?*c.PyObject, rt.ready.items[0..remaining], rt.ready.items[rt.ready_head..]);
        }
        rt.ready.items.len = remaining;
        rt.ready_head = 0;
    }
    return true;
}

fn loopRunForever(self_obj: ?*c.PyObject, ignored: ?*c.PyObject) callconv(.c) ?*c.PyObject {
    _ = ignored;
    const rt = rtOf(self_obj) orelse return closedError();
    if (rt.running) {
        _ = c.PyErr_SetString(c.PyExc_RuntimeError, "This event loop is already running");
        return null;
    }
    rt.running = true;
    // Do NOT reset rt.stopping here: a stop() issued before run_forever must be
    // honored (asyncio contract), not erased. It's reset on exit below.

    // One iteration mirrors asyncio's _run_once: poll, run the I/O completions,
    // then run the ready queue -- INCLUDING callbacks the completions just
    // scheduled. Draining ready last (rather than first) means an I/O
    // completion and the task step it wakes happen in the same iteration, not
    // two, which roughly halves iterations per request for transport workloads.
    while (!rt.stopping) {
        const has_ready = rt.ready.items.len > rt.ready_head;
        // tick() touches no Python (do_not_call_callbacks). Release the GIL
        // around it only when about to block, so executor threads /
        // call_soon_threadsafe can run; a cross-thread wake breaks the poll.
        const failed = if (has_ready) blk: {
            break :blk if (rt.loop.tick(false)) |_| false else |_| true;
        } else blk: {
            const tstate = c.PyEval_SaveThread();
            const res = rt.loop.tick(true);
            c.PyEval_RestoreThread(tstate);
            break :blk if (res) |_| false else |_| true;
        };
        if (failed) {
            rt.running = false;
            _ = c.PyErr_SetString(c.PyExc_RuntimeError, "zio.ev loop tick failed");
            return null;
        }

        // Run pending Python signal handlers. tick() returns on EINTR, so a
        // signal that interrupted the poll lands here -- this gives our native
        // loop PEP 475 semantics (e.g. asyncio.run's SIGINT -> KeyboardInterrupt)
        // even without an add_signal_handler wakeup fd.
        if (c.PyErr_CheckSignals() < 0) {
            transportFlushAll(rt);
            rt.running = false;
            return null; // propagate KeyboardInterrupt / SystemExit
        }

        // Run the completions tick() collected (GIL held): each callback
        // resolves its future / delivers data_received and may call_soon.
        while (rt.loop.nextDispatched()) |comp| {
            comp.call(&rt.loop);
        }

        // Run the ready queue, including anything the completions just
        // scheduled. drainReady snapshots the count, so callbacks scheduled
        // during the drain still defer to the next iteration (no I/O starvation).
        const drained = drainReady(rt);
        transportFlushAll(rt); // coalesced writes out (and flush refs balanced) even on BaseException
        if (!drained) {
            rt.running = false;
            return null; // propagate BaseException
        }
    }

    rt.running = false;
    rt.stopping = false; // clear for a subsequent run_forever
    return newNone();
}

fn loopStop(self_obj: ?*c.PyObject, ignored: ?*c.PyObject) callconv(.c) ?*c.PyObject {
    _ = ignored;
    const rt = rtOf(self_obj) orelse return closedError();
    rt.stopping = true;
    rt.loop.wake(); // break a blocking poll if stop() came from another thread
    return newNone();
}

// ---------------------------------------------------------------------------
// Introspection
// ---------------------------------------------------------------------------

fn loopTime(self_obj: ?*c.PyObject, ignored: ?*c.PyObject) callconv(.c) ?*c.PyObject {
    _ = ignored;
    const rt = rtOf(self_obj) orelse return closedError();
    rt.loop.state.updateNow();
    const ns = rt.loop.now().toNanoseconds();
    return c.PyFloat_FromDouble(@as(f64, @floatFromInt(ns)) / 1_000_000_000.0);
}

fn loopIsRunning(self_obj: ?*c.PyObject, ignored: ?*c.PyObject) callconv(.c) ?*c.PyObject {
    _ = ignored;
    const running = if (rtOf(self_obj)) |rt| rt.running else false;
    return c.PyBool_FromLong(@intFromBool(running));
}

fn loopIsClosed(self_obj: ?*c.PyObject, ignored: ?*c.PyObject) callconv(.c) ?*c.PyObject {
    _ = ignored;
    const closed = rtOf(self_obj) == null;
    return c.PyBool_FromLong(@intFromBool(closed));
}

fn loopGetDebug(self_obj: ?*c.PyObject, ignored: ?*c.PyObject) callconv(.c) ?*c.PyObject {
    _ = self_obj;
    _ = ignored;
    return c.PyBool_FromLong(0);
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

fn borrowNone() *c.PyObject {
    return &c._Py_NoneStruct;
}

fn newNone() *c.PyObject {
    const n = borrowNone();
    c.Py_IncRef(n);
    return n;
}

fn closedError() ?*c.PyObject {
    _ = c.PyErr_SetString(c.PyExc_RuntimeError, "Event loop is closed");
    return null;
}

// ---------------------------------------------------------------------------
// Type + module definition
// ---------------------------------------------------------------------------

var loop_methods = [_]c.PyMethodDef{
    .{ .ml_name = "call_soon", .ml_meth = @ptrCast(&loopCallSoon), .ml_flags = c.METH_VARARGS | c.METH_KEYWORDS, .ml_doc = "Schedule a callback to run on the next loop iteration." },
    .{ .ml_name = "call_soon_threadsafe", .ml_meth = @ptrCast(&loopCallSoonThreadsafe), .ml_flags = c.METH_VARARGS | c.METH_KEYWORDS, .ml_doc = "Like call_soon, but safe to call from another thread." },
    .{ .ml_name = "call_later", .ml_meth = @ptrCast(&loopCallLater), .ml_flags = c.METH_VARARGS | c.METH_KEYWORDS, .ml_doc = "Schedule a callback after a delay (seconds)." },
    .{ .ml_name = "call_at", .ml_meth = @ptrCast(&loopCallAt), .ml_flags = c.METH_VARARGS | c.METH_KEYWORDS, .ml_doc = "Schedule a callback at an absolute loop time." },
    .{ .ml_name = "_timer_handle_cancelled", .ml_meth = loopTimerHandleCancelled, .ml_flags = c.METH_O, .ml_doc = "Notify the loop that a TimerHandle was cancelled." },
    .{ .ml_name = "_sock_recv", .ml_meth = loopSockRecv, .ml_flags = c.METH_VARARGS, .ml_doc = "_sock_recv(fd, nbytes) -> Future[bytes]" },
    .{ .ml_name = "_sock_sendall", .ml_meth = loopSockSendall, .ml_flags = c.METH_VARARGS, .ml_doc = "_sock_sendall(fd, data) -> Future[None]" },
    .{ .ml_name = "_sock_connect", .ml_meth = loopSockConnect, .ml_flags = c.METH_VARARGS, .ml_doc = "_sock_connect(fd, host, port) -> Future[None]" },
    .{ .ml_name = "_sock_accept", .ml_meth = loopSockAccept, .ml_flags = c.METH_VARARGS, .ml_doc = "_sock_accept(fd) -> Future[int]" },
    .{ .ml_name = "_sock_sendfile", .ml_meth = loopSockSendfile, .ml_flags = c.METH_VARARGS, .ml_doc = "_sock_sendfile(sock_fd, file_fd, offset, count) -> Future[int]" },
    .{ .ml_name = "_add_poller", .ml_meth = loopAddPoller, .ml_flags = c.METH_VARARGS, .ml_doc = "_add_poller(fd, event, callback); event 0=read 1=write" },
    .{ .ml_name = "_remove_poller", .ml_meth = loopRemovePoller, .ml_flags = c.METH_VARARGS, .ml_doc = "_remove_poller(fd, event) -> bool" },
    .{ .ml_name = "_wait_pid", .ml_meth = loopWaitPid, .ml_flags = c.METH_VARARGS, .ml_doc = "_wait_pid(pid) -> Future[int returncode]" },
    .{ .ml_name = "_file_open", .ml_meth = loopFileOpen, .ml_flags = c.METH_VARARGS, .ml_doc = "_file_open(path, flags, mode) -> Future[(fd, pollable)]" },
    .{ .ml_name = "_file_close", .ml_meth = loopFileClose, .ml_flags = c.METH_VARARGS, .ml_doc = "_file_close(fd) -> Future[None]" },
    .{ .ml_name = "_file_pread", .ml_meth = loopFilePread, .ml_flags = c.METH_VARARGS, .ml_doc = "_file_pread(fd, size, offset) -> Future[bytes]" },
    .{ .ml_name = "_file_read", .ml_meth = loopFileRead, .ml_flags = c.METH_VARARGS, .ml_doc = "_file_read(fd, size) -> Future[bytes]" },
    .{ .ml_name = "_file_pwrite", .ml_meth = loopFilePwrite, .ml_flags = c.METH_VARARGS, .ml_doc = "_file_pwrite(fd, data, offset) -> Future[int]" },
    .{ .ml_name = "_file_write", .ml_meth = loopFileWrite, .ml_flags = c.METH_VARARGS, .ml_doc = "_file_write(fd, data) -> Future[int]" },
    .{ .ml_name = "_file_fsync", .ml_meth = loopFileFsync, .ml_flags = c.METH_VARARGS, .ml_doc = "_file_fsync(fd, datasync) -> Future[None]" },
    .{ .ml_name = "_file_truncate", .ml_meth = loopFileTruncate, .ml_flags = c.METH_VARARGS, .ml_doc = "_file_truncate(fd, size) -> Future[None]" },
    .{ .ml_name = "_file_size", .ml_meth = loopFileSize, .ml_flags = c.METH_VARARGS, .ml_doc = "_file_size(fd) -> Future[int]" },
    .{ .ml_name = "_make_transport", .ml_meth = loopMakeTransport, .ml_flags = c.METH_VARARGS, .ml_doc = "_make_transport(sock, protocol, extra, server) -> Transport" },
    .{ .ml_name = "run_forever", .ml_meth = loopRunForever, .ml_flags = c.METH_NOARGS, .ml_doc = "Run the event loop until stop() is called." },
    .{ .ml_name = "stop", .ml_meth = loopStop, .ml_flags = c.METH_NOARGS, .ml_doc = "Stop the event loop as soon as the current iteration finishes." },
    .{ .ml_name = "time", .ml_meth = loopTime, .ml_flags = c.METH_NOARGS, .ml_doc = "Return the current monotonic loop time as a float." },
    .{ .ml_name = "is_running", .ml_meth = loopIsRunning, .ml_flags = c.METH_NOARGS, .ml_doc = "Return whether the loop is currently running." },
    .{ .ml_name = "is_closed", .ml_meth = loopIsClosed, .ml_flags = c.METH_NOARGS, .ml_doc = "Return whether the loop has been closed." },
    .{ .ml_name = "get_debug", .ml_meth = loopGetDebug, .ml_flags = c.METH_NOARGS, .ml_doc = "Return the debug mode flag (always False)." },
    .{ .ml_name = "close", .ml_meth = loopClose, .ml_flags = c.METH_NOARGS, .ml_doc = "Close the loop and release the ev.Loop." },
    .{ .ml_name = null, .ml_meth = null, .ml_flags = 0, .ml_doc = null },
};

var loop_slots = [_]c.PyType_Slot{
    .{ .slot = c.Py_tp_new, .pfunc = @constCast(@ptrCast(&c.PyType_GenericNew)) },
    .{ .slot = c.Py_tp_init, .pfunc = @constCast(@ptrCast(&loopInit)) },
    .{ .slot = c.Py_tp_dealloc, .pfunc = @constCast(@ptrCast(&loopDealloc)) },
    .{ .slot = c.Py_tp_methods, .pfunc = @ptrCast(&loop_methods) },
    .{ .slot = 0, .pfunc = null },
};

var loop_spec = c.PyType_Spec{
    .name = "_blazio.Loop",
    .basicsize = @sizeOf(LoopObject),
    .itemsize = 0,
    .flags = c.Py_TPFLAGS_DEFAULT | c.Py_TPFLAGS_BASETYPE,
    .slots = &loop_slots,
};

var module_methods = [_]c.PyMethodDef{
    .{ .ml_name = null, .ml_meth = null, .ml_flags = 0, .ml_doc = null },
};

var moduledef = c.PyModuleDef{
    .m_base = .{},
    .m_name = "_blazio",
    .m_doc = "zio.ev-backed asyncio event loop (native extension).",
    .m_size = -1,
    .m_methods = &module_methods,
    .m_slots = null,
    .m_traverse = null,
    .m_clear = null,
    .m_free = null,
};

fn initGlobals() bool {
    handle_type = c.PyType_FromSpec(&handle_spec);
    if (handle_type == null) return false;
    str_create_future = c.PyUnicode_InternFromString("create_future");
    if (str_create_future == null) return false;
    str_set_result = c.PyUnicode_InternFromString("set_result");
    if (str_set_result == null) return false;
    str_set_exception = c.PyUnicode_InternFromString("set_exception");
    if (str_set_exception == null) return false;
    str_cancelled = c.PyUnicode_InternFromString("cancelled");
    if (str_cancelled == null) return false;
    str_call_exception_handler = c.PyUnicode_InternFromString("call_exception_handler");
    if (str_call_exception_handler == null) return false;
    str_loop = c.PyUnicode_InternFromString("loop");
    if (str_loop == null) return false;
    sockfuture_kwnames = c.PyTuple_Pack(1, str_loop);
    if (sockfuture_kwnames == null) return false;

    // Build the SockFuture type as a subclass of asyncio.Future, appending our
    // completion field just past the base object's fields.
    const asyncio = c.PyImport_ImportModule("asyncio") orelse return false;
    defer c.Py_DecRef(asyncio);
    const future_type = c.PyObject_GetAttrString(asyncio, "Future") orelse return false;
    // future_type is kept alive by the new type's tp_base; we intentionally
    // leak this module-lifetime reference rather than track ownership.
    future_cancel_super = c.PyObject_GetAttrString(future_type, "cancel");
    if (future_cancel_super == null) return false;
    const base_tp: *c.PyTypeObject = @ptrCast(@alignCast(future_type));
    // Appending SockExtra past tp_basicsize is only sound while Future is
    // fixed-size. tp_dictoffset == -1 marks Py_TPFLAGS_MANAGED_DICT (3.13+),
    // whose state lives in the preheader ahead of the object, so appending
    // after the struct stays clear of it. Any other negative offset puts the
    // dict at a negative offset from the end of a variable-size object, which
    // our field would land on, as would tp_itemsize != 0.
    if (base_tp.tp_itemsize != 0 or base_tp.tp_dictoffset < -1) {
        _ = c.PyErr_SetString(c.PyExc_RuntimeError, "unexpected asyncio.Future layout for SockFuture");
        return false;
    }
    const base_size: usize = @intCast(base_tp.tp_basicsize);
    sockfuture_offset = base_size;
    sockfuture_spec.basicsize = @intCast(base_size + @sizeOf(SockExtra));
    sockfuture_slots[0].pfunc = future_type; // Py_tp_base
    sockfuture_type = c.PyType_FromSpec(&sockfuture_spec);
    if (sockfuture_type == null) return false;

    // Transport strings + type.
    const names = [_][*c]const u8{
        "connection_made", "data_received",  "eof_received", "connection_lost",
        "pause_writing",   "resume_writing", "close",        "_detach",
        "fileno",          "get_buffer",     "buffer_updated", "detach",
    };
    const slots = [_]*?*c.PyObject{
        &str_connection_made, &str_data_received,  &str_eof_received, &str_connection_lost,
        &str_pause_writing,   &str_resume_writing, &str_close,      &str_detach,
        &str_fileno,          &str_get_buffer,     &str_buffer_updated, &str_sock_detach,
    };
    for (names, slots) |n, s| {
        s.* = c.PyUnicode_InternFromString(n);
        if (s.* == null) return false;
    }
    py_neg_one = c.PyLong_FromLong(-1);
    if (py_neg_one == null) return false;
    const asyncio_mod = c.PyImport_ImportModule("asyncio") orelse return false;
    defer c.Py_DecRef(asyncio_mod);
    buffered_protocol_type = c.PyObject_GetAttrString(asyncio_mod, "BufferedProtocol");
    if (buffered_protocol_type == null) return false;
    transport_type = c.PyType_FromSpec(&transport_spec);
    if (transport_type == null) return false;
    return true;
}

export fn PyInit__blazio() callconv(.c) ?*c.PyObject {
    const m = c.PyModule_Create2(&moduledef, c.PYTHON_API_VERSION) orelse return null;

    if (!initGlobals()) {
        c.Py_DecRef(m);
        return null;
    }

    const loop_type = c.PyType_FromSpec(&loop_spec) orelse {
        c.Py_DecRef(m);
        return null;
    };
    if (c.PyModule_AddObjectRef(m, "Loop", loop_type) < 0) {
        c.Py_DecRef(loop_type);
        c.Py_DecRef(m);
        return null;
    }
    c.Py_DecRef(loop_type);

    return m;
}

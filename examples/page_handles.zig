//! Run: zig run examples/page_handles.zig
//! Test: zig test examples/page_handles.zig
//! Zig 0.16. An in-memory example: disk reads, eviction, and recovery are omitted.
const std = @import("std");

const PageType = enum { metadata_page, data_page };
const MetadataPage = struct { total_pages: u32 = 2 };
const DataPage = struct { counter: u64 = 0 };
const Page = union(PageType) {
    metadata_page: MetadataPage,
    data_page: DataPage,
};

fn PageTypeToType(comptime kind: PageType) type {
    return switch (kind) {
        .metadata_page => MetadataPage,
        .data_page => DataPage,
    };
}

const Frame = struct {
    // Protects the actual page contents: shared for reads, exclusive for writes.
    latch: std.Io.RwLock = .init,
    page: Page,

    // These fields are protected by Pool.mutex.
    pin_count: usize = 0,
    dirty: bool = false,
};

const Pool = struct {
    io: std.Io,
    mutex: std.Io.Mutex = .init,

    // Fixed frames keep pointers and locks stable. Don't move the pool while in use.
    // In this example page number == frame index; no page table is needed.
    frames: [2]Frame = .{
        .{ .page = .{ .metadata_page = .{} } },
        .{ .page = .{ .data_page = .{} } },
    },

    fn read_page(self: *Pool, comptime kind: PageType, number: usize) !Handle(kind, false) {
        return self.acquire(kind, false, number);
    }

    fn write_page(self: *Pool, comptime kind: PageType, number: usize) !Handle(kind, true) {
        return self.acquire(kind, true, number);
    }

    fn acquire(self: *Pool, comptime kind: PageType, comptime writable: bool, number: usize) !Handle(kind, writable) {
        if (number >= self.frames.len) return error.PageNotFound;
        const frame = &self.frames[number];

        // Pin BEFORE waiting for the page latch: eviction must not reuse this frame.
        self.mutex.lockUncancelable(self.io);
        frame.pin_count += 1;
        self.mutex.unlock(self.io);
        errdefer self.unpin(frame, false);

        // Never wait for a page latch while holding the pool mutex.
        if (writable) {
            frame.latch.lockUncancelable(self.io);
        } else {
            frame.latch.lockSharedUncancelable(self.io);
        }
        errdefer {
            if (writable) frame.latch.unlock(self.io) else frame.latch.unlockShared(self.io);
        }

        // Check the union tag while the page is latched. On failure, errdefer
        // releases the latch and pin so a bad request doesn't leak resources.
        if (std.meta.activeTag(frame.page) != kind) return error.WrongPageType;

        return .{
            .page = &@field(frame.page, @tagName(kind)),
            .pool = self,
            .frame = frame,
        };
    }

    fn unpin(self: *Pool, frame: *Frame, dirty: bool) void {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);

        std.debug.assert(frame.pin_count > 0);
        // Publish dirty state BEFORE dropping the pin. An evictor must check
        // these fields under this same mutex and reserve a victim before unlocking.
        if (dirty) frame.dirty = true;
        frame.pin_count -= 1;
    }
};

// writable=false -> *const DataPage (or MetadataPage), writable=true -> *DataPage.
fn Handle(comptime kind: PageType, comptime writable: bool) type {
    return struct {
        const Self = @This();
        page: if (writable) *PageTypeToType(kind) else *const PageTypeToType(kind),
        pool: *Pool,
        frame: *Frame,
        released: bool = false,

        fn release(self: *Self) void {
            std.debug.assert(!self.released);

            // Unlock first, then drop the pin. The pin keeps the frame alive
            // until we have finished touching its latch.
            if (writable) {
                self.frame.latch.unlock(self.pool.io);
            } else {
                self.frame.latch.unlockShared(self.pool.io);
            }
            // Conservatively mark every write handle dirty, even if unchanged.
            self.pool.unpin(self.frame, writable);
            self.released = true;
        }
    };
}

fn writer(pool: *Pool) void {
    for (0..1000) |_| {
        var handle = pool.write_page(.data_page, 1) catch unreachable;
        defer handle.release(); // Runs at the end of EACH loop iteration.
        handle.page.counter += 1;
    }
}

fn reader(pool: *Pool) void {
    var previous: u64 = 0;
    for (0..1000) |_| {
        var handle = pool.read_page(.data_page, 1) catch unreachable;
        defer handle.release();
        std.debug.assert(handle.page.counter >= previous);
        previous = handle.page.counter;
        // handle.page.counter += 1; // Compile error: read-only pointer.
    }
}

fn runExample(io: std.Io) !void {
    var pool: Pool = .{ .io = io };
    var threads: [6]std.Thread = undefined;
    var started: usize = 0;
    // Join existing threads even if spawning another thread fails.
    errdefer for (threads[0..started]) |thread| thread.join();
    for (0..threads.len) |i| {
        threads[i] = if (i < 4)
            try std.Thread.spawn(.{}, writer, .{&pool})
        else
            try std.Thread.spawn(.{}, reader, .{&pool});
        started += 1;
    }
    for (threads) |thread| thread.join();

    // All workers joined, so inspecting pool state here needs no locks.
    std.debug.assert(pool.frames[1].page.data_page.counter == 4000);
    std.debug.assert(pool.frames[1].pin_count == 0);
    std.debug.assert(pool.frames[1].dirty);
}

pub fn main() !void {
    var threaded = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer threaded.deinit();
    try runExample(threaded.io());
    std.debug.print("4 writers + 2 readers: counter=4000, pins=0, dirty=true\n", .{});
}

test "concurrent readers and writers" {
    try runExample(std.testing.io);
}

test "wrong type releases both the pin and the latch" {
    var pool: Pool = .{ .io = std.testing.io };
    try std.testing.expectError(error.WrongPageType, pool.write_page(.metadata_page, 1));
    try std.testing.expectError(error.WrongPageType, pool.read_page(.metadata_page, 1));
    try std.testing.expectError(error.PageNotFound, pool.read_page(.data_page, 10));
    try std.testing.expectEqual(@as(usize, 0), pool.frames[1].pin_count);
    var handle = try pool.write_page(.data_page, 1);
    defer handle.release();
    handle.page.counter = 1;
}

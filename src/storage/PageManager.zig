const std = @import("std");
const muscle = @import("../muscle.zig");
const page_types = @import("page_types.zig");
const Journal = @import("Journal.zig");
const IO = @import("io.zig").IO;

const assert = std.debug.assert;
const PageNumber = muscle.PageNumber;
const PAGE_SIZE = muscle.PAGE_SIZE;
const DBMetadataPage = page_types.DBMetadataPage;
const OverflowPage = page_types.OverflowPage;
const FreePage = page_types.FreePage;
const Page = page_types.Page;
const serde = muscle.common.serde;
const BoundedArray = muscle.common.BoundedArray;

const logger = std.log.scoped(.page_manager);

// Default number of cached pages used by database callers.
pub const DEFAULT_CACHE_SIZE = 128;

// PageManager is responsible to manage pages of database file.
// It's job is to read and interpret the page by page number
// It's job is to interpret and write page by page number
// It maintains list of dirty pages that are not yet written to the disk
// Depending upon some strategy it will try to write the pages to database file
const PageManager = @This();

allocator: std.mem.Allocator,
cache_size: usize, // maximum number of resident pages

io: IO,

journal: Journal,

clock_position: usize,
clock_reference_bits: []?u1,
page_table: PageTable,
pages: std.ArrayList(?PageData),

const PageTable = std.AutoHashMap(muscle.PageNumber, PageMeta);

const PageData = struct {
    page_number: PageNumber,
    page: muscle.Page,
};

const PageMeta = struct { index: usize, pin_count: usize = 0, dirty: bool = false };

pub fn init(database_file_path: []const u8, cache_size: usize, allocator: std.mem.Allocator) !PageManager {
    if (cache_size == 0) return error.InvalidCacheSize;
    logger.debug("Opening Database file.", .{});
    var io = try IO.init(allocator, database_file_path);
    errdefer io.deinit();

    const clock_reference_bits = try allocator.alloc(?u1, cache_size);
    errdefer allocator.free(clock_reference_bits);
    for (clock_reference_bits) |*bit| {
        bit.* = null;
    }

    var page_table = PageTable.init(allocator);
    errdefer page_table.deinit();
    var pages = try std.ArrayList(?PageData).initCapacity(allocator, cache_size);
    errdefer pages.deinit(allocator);

    var journal = try Journal.init(allocator, database_file_path);
    errdefer journal.deinit();

    var self = PageManager{
        .allocator = allocator,
        .cache_size = cache_size,
        .io = io,
        .journal = journal,
        .clock_position = 0,
        .clock_reference_bits = clock_reference_bits,
        .page_table = page_table,
        .pages = pages,
    };

    try self.load_metadata();
    return self;
}

pub fn deinit(self: *PageManager) void {
    self.allocator.free(self.clock_reference_bits);
    self.page_table.deinit();
    self.pages.deinit(self.allocator);
    self.journal.deinit();
    self.io.deinit();
}

fn load_metadata(self: *PageManager) !void {
    // try to read metadata page
    // if we can't read metadata page that means it does not exists (we need to create new metadata page)
    var buf = [_]u8{0} ** PAGE_SIZE;
    const bytes_read = try self.io.read(0, &buf);

    if (bytes_read == 0) {
        logger.debug("Database file is empty. Initializing metadata for the first time.", .{});
        const initial_metadata = DBMetadataPage.init();
        const bytes = try initial_metadata.to_bytes();
        for (&bytes, 0..bytes.len) |*item, i| buf[i] = item.*;
        _ = try self.io.write(0, &buf);
    } else if (bytes_read != PAGE_SIZE) @panic("Page is corrupted.");

    assert(self.pages.items.len == 0); // Should only get called from init()
    self.pages.appendAssumeCapacity(.{
        .page_number = 0,
        .page = .{ .metadata_page = serde.deserialize_page(DBMetadataPage, &buf) },
    });
    try self.page_table.put(0, .{ .index = 0 });
    self.clock_reference_bits[0] = 1;
}

// commit gets called when we have to evict pages to make space OR when we are done with all updates in query
pub fn commit(self: *PageManager, execution_completed: bool) !void {
    // persist journal
    try self.journal.persist();

    for (self.pages.items) |data| {
        if (data == null) continue;

        const page_number = data.?.page_number;
        const meta = self.page_table.getPtr(page_number) orelse unreachable;
        if (meta.dirty) {
            if (meta.pin_count > 0) {
                assert(!execution_completed);
                // Someone still has a mutable pointer and is in the middle of doing the updates
                // @todo We could end up in a situation where all pages are pinned and we can't really evict anything to make space
                continue;
            }

            // @todo sequential IO to disk. Should be handled during file write
            _ = self.io.write(
                page_number,
                // dirty pages will always be inside the cache
                &data.?.page.to_serialized_bytes(),
            ) catch |io_err| {
                logger.err(
                    "Failed to save a page during commit. page number: {d} error: {any}\n",
                    .{ page_number, io_err },
                );
                return io_err;
            };

            meta.dirty = false;
        }
    }

    if (execution_completed) try self.journal.clear();
}

// Moves the original page copies from the journal file back to the database file.
pub fn rollback(self: *PageManager) !void {
    var n_reverted: u32 = 0;
    var offset: u32 = 0;
    while (true) {
        // @Todo sequential io // ran into simd error when trying earlier
        // https://chatgpt.com/share/67f2613a-19e0-8000-b8a8-af6aa0fa5725
        var results = try self.journal.batch_get_original_pages(offset);
        if (results.n_read == 0) break;
        for (results.pages[0..results.n_read]) |*item| {
            _ = try self.io.write(item.page_number, &item.page);

            // Cached pages may still contain the changes that were just rolled back
            // @todo when we start keeping the page_type inside journal then we can simply sync the
            // page state with cache
            const removed = self.page_table.fetchRemove(item.page_number);
            if (removed) |kv| {
                assert(self.pages.items[kv.value.index] != null);
                self.pages.items[kv.value.index] = null;
                self.clock_reference_bits[kv.value.index] = null;
            }
        }
        n_reverted += results.n_read;
        if (results.n_read < results.pages.len) break;
        offset += results.n_read;
    }

    // need to truncate file until first_newly_alloced
    if (self.journal.get_first_newly_alloced_page()) |first_newly_alloced| {
        try self.io.truncate(first_newly_alloced);
        logger.debug("Truncated file to page number: {}\n", .{first_newly_alloced});
        for (self.pages.items, 0..) |data, index| {
            if (data) |cached| {
                if (cached.page_number >= first_newly_alloced) {
                    const removed = self.page_table.remove(cached.page_number);
                    assert(removed);
                    self.pages.items[index] = null;
                    self.clock_reference_bits[index] = null;
                }
            }
        }
    }

    try self.journal.clear();
    logger.debug("Rollback Completed. Reverted {} pages.", .{n_reverted});
}

pub fn get_mut(
    self: *PageManager,
    comptime tag: muscle.PageType,
    page_number: muscle.PageNumber,
) !*muscle.Page.value_type(tag) {
    try self.load(tag, page_number);

    const meta = self.page_table.getPtr(page_number).?;
    assert(meta.pin_count == 0); // in single threaded mode
    meta.pin_count += 1;
    const record = !meta.dirty;
    meta.dirty = true;
    self.clock_reference_bits[meta.index] = 1;
    const page = &self.pages.items[meta.index].?.page;

    if (record) {
        const original_bytes = page.to_serialized_bytes();
        // if some page already dirty we know for sure that it's part of journal
        // if page is not dirty it still can be part of journal because we might have
        // updated it during previous partial commit(commit called from PageManager).
        // So it is the job of journal to record conditionally
        try self.journal.record(page_number, original_bytes);
    }

    return switch (tag) {
        .metadata_page => &page.metadata_page,
        .data_page => &page.data_page,
        .free_page => &page.free_page,
        .overflow_page => &page.overflow_page,
    };
}

pub fn get(
    self: *PageManager,
    comptime tag: muscle.PageType,
    page_number: muscle.PageNumber,
) !*const muscle.Page.value_type(tag) {
    try self.load(tag, page_number);

    const meta = self.page_table.getPtr(page_number).?;
    assert(meta.pin_count == 0); // temp: single threaded
    meta.pin_count += 1;
    // @todo need to ensure if someone is holding mutable pointer we don't return the page until it gets released
    self.clock_reference_bits[meta.index] = 1;
    const page = &self.pages.items[meta.index].?.page;

    return switch (tag) {
        .metadata_page => &page.metadata_page,
        .data_page => &page.data_page,
        .free_page => &page.free_page,
        .overflow_page => &page.overflow_page,
    };
}

pub fn release(self: *PageManager, page_number: muscle.PageNumber) void {
    const meta = self.page_table.getPtr(page_number).?;
    meta.pin_count -= 1;
}

fn read_raw(self: *PageManager, page_number: muscle.PageNumber, buf: []u8) void {
    const bytes_read = self.io.read(page_number, buf) catch {
        @panic("Page is not present. The call to fetch invalid page should not have been made.");
    };

    if (bytes_read == 0) {
        @panic("Page does not exist on database file.");
    }

    if (bytes_read != PAGE_SIZE) @panic("Page is corrupted.");
}

/// Loads the page from disk and caches it
fn load(self: *PageManager, comptime tag: muscle.PageType, page_number: muscle.PageNumber) !void {
    if (self.page_table.get(page_number)) |info| {
        self.clock_reference_bits[info.index] = 1;
        return;
    }

    var buf = [_]u8{0} ** PAGE_SIZE;
    self.read_raw(page_number, &buf);
    try self.cache(.{ .page_number = page_number, .page = muscle.Page.init_from_bytes(tag, &buf) }, false);
}

fn cache(self: *PageManager, data: PageData, mark_dirty: bool) !void {
    // Avoid one page being placed in two slots
    if (self.page_table.getPtr(data.page_number)) |meta| {
        if (mark_dirty) meta.dirty = true;
        self.pages.items[meta.index] = data;
        return;
    }

    // Allocate before choosing a victim so failure preserves all cached mappings.
    try self.page_table.ensureUnusedCapacity(1);
    if (self.pages.items.len < self.cache_size) {
        try self.pages.ensureUnusedCapacity(self.allocator, 1);
    }
    const index = self.next_free_slot() orelse blk: {
        try self.commit(false);
        break :blk self.next_free_slot() orelse return error.CacheFull;
    };

    if (index == self.pages.items.len) {
        self.pages.appendAssumeCapacity(data);
    } else {
        if (self.pages.items[index]) |victim| {
            const removed = self.page_table.remove(victim.page_number);
            assert(removed);
        }
        self.pages.items[index] = data;
    }

    self.page_table.putAssumeCapacity(data.page_number, .{
        .index = index,
        .dirty = mark_dirty,
    });

    self.clock_reference_bits[index] = 1;
}

fn next_free_slot(self: *PageManager) ?usize {
    var idx: ?usize = null;
    for (self.pages.items, 0..) |page, i| {
        if (page == null) {
            idx = i;
            break;
        }
    }

    if (idx == null) {
        if (self.pages.items.len < self.cache_size) {
            idx = self.pages.items.len;
        } else {
            // Two passes give every referenced page second chance.
            var scanned: usize = 0;
            while (scanned < 2 * self.pages.items.len) : (scanned += 1) {
                const index = self.clock_position;
                self.clock_position = (index + 1) % self.pages.items.len;
                const victim = self.pages.items[index].?;
                const meta = self.page_table.get(victim.page_number).?;
                if (meta.pin_count > 0 or meta.dirty) continue;

                if (self.clock_reference_bits[index] == 1) {
                    self.clock_reference_bits[index] = 0;
                    continue;
                }

                idx = index;
                break;
            }
        }
    }

    return idx;
}

pub fn get_free(self: *PageManager, comptime tag: muscle.PageType, metadata: *DBMetadataPage) !struct {
    page_number: muscle.PageNumber,
    ptr: *muscle.Page.value_type(tag),
} {
    if (metadata.first_free_page == 0) {
        //
        // Because the page is not on the disk we need to make sure it's pinned / marked dirty in cache
        // to make sure it's not evicted.
        //

        const free_page_number = metadata.total_pages;
        // Calling cache() directly avoids reading the page from disk
        try self.cache(.{ .page_number = free_page_number, .page = muscle.Page.init(tag) }, true);
        // Save to journal so we can revert in case of rollback
        self.journal.maybe_set_first_newly_alloced_page(free_page_number);
        metadata.total_pages += 1;
        return .{ .page_number = free_page_number, .ptr = try self.get_mut(tag, free_page_number) };
    } else {
        const free_page_number = metadata.first_free_page;

        {
            const meta = self.page_table.get(free_page_number);
            assert(meta == null or meta.?.pin_count == 0);
        }

        var next_free_page: muscle.PageNumber = 0;
        {
            const free_page = try self.get(.free_page, free_page_number);
            defer self.release(free_page_number);
            next_free_page = free_page.next;
        }

        metadata.first_free_page = next_free_page;
        metadata.free_pages -= 1;
        try self.cache(.{ .page_number = free_page_number, .page = muscle.Page.init(tag) }, true);
        return .{ .page_number = free_page_number, .ptr = try self.get_mut(tag, free_page_number) };
    }
}

pub fn free(self: *PageManager, metadata: *DBMetadataPage, page_number: PageNumber) !void {
    // We should never attempt to free metadata page
    assert(page_number > 0);

    var free_page = FreePage.init();
    free_page.next = metadata.first_free_page;
    metadata.first_free_page = page_number;
    metadata.free_pages += 1;

    // The page we are freeing is allowed to be dirty but it can't be pinned
    if (self.page_table.getPtr(page_number)) |meta| {
        assert(meta.pin_count == 0);
        // Record original state inside journal
        if (!meta.dirty) {
            const original = self.pages.items[meta.index].?;
            assert(original.page_number == page_number);
            const original_bytes = original.page.to_serialized_bytes();
            try self.journal.record(page_number, original_bytes);
        }
    }

    try self.cache(.{ .page = .{ .free_page = free_page }, .page_number = page_number }, true);
}

test {
    std.testing.refAllDecls(@This());
    _ = @import("../testing/page_manager.zig");
}

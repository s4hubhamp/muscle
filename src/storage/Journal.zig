const std = @import("std");
const muscle = @import("../muscle.zig");
const IO = @import("io.zig").IO;

const logger = std.log.scoped(.journal);

const assert = std.debug.assert;
const PAGE_SIZE = muscle.PAGE_SIZE;

pub const JOURNAL_IN_MEM_CAP = 128;

// Journal stores the original state of pages before update/delete operations
// If update/delete fails in the middle we can rollback to original state
// If update/delete completes we clear the journal
// Note: create is just a update for some page
//
const Journal = @This();

io: IO,
// Keep unsaved page copies on the heap: embedding them makes database init
// consume large stack frames when Journal and PageManager are returned by value.
allocator: std.mem.Allocator,
entries: *JournalEntries,
// this metadata does not contain newer stuff from entries. it contains persisted state on disk
metadata: JournalMetadataPage,

const JournalEntries = muscle.common.BoundedArray(JournalEntry, JOURNAL_IN_MEM_CAP);
const JournalEntry = struct {
    page_number: u32,
    entry: [muscle.PAGE_SIZE]u8,
};

const JournalMetadataPage = extern struct {
    // zero indicates no allocation
    first_new_alloced_page: u32,
    n_pages: u32,
    pages: [1022]u32, // This also becomes max pages single query can update

    comptime {
        assert(@alignOf(JournalMetadataPage) == 4);
        assert(@sizeOf(JournalMetadataPage) == muscle.PAGE_SIZE);
    }

    fn init() JournalMetadataPage {
        return JournalMetadataPage{
            .first_new_alloced_page = 0,
            .n_pages = 0,
            .pages = [_]u32{0} ** 1022,
        };
    }
};

pub fn init(allocator: std.mem.Allocator, database_file_path: []const u8) !Journal {
    const journal_file_path = try std.mem.concat(allocator, u8, &.{ database_file_path, ".journal" });
    defer allocator.free(journal_file_path);
    logger.debug("Opening Journal file.", .{});
    var io = try IO.init(allocator, journal_file_path);
    errdefer io.deinit();

    // load metadata
    var metadata: JournalMetadataPage = undefined;
    var buffer = [_]u8{0} ** muscle.PAGE_SIZE;
    const bytes_read = try io.read(0, &buffer);

    if (bytes_read > 0) {
        assert(bytes_read == muscle.PAGE_SIZE);
        metadata = @as(*JournalMetadataPage, @ptrCast(@alignCast(&buffer))).*;
    } else {
        metadata = JournalMetadataPage.init();
    }

    const entries = try allocator.create(JournalEntries);
    entries.len = 0;
    return Journal{
        .io = io,
        .allocator = allocator,
        .entries = entries,
        .metadata = metadata,
    };
}

pub fn deinit(self: *Journal) void {
    self.allocator.destroy(self.entries);
    self.io.deinit();
}

const OriginalPage = struct { page_number: u32, page: [muscle.PAGE_SIZE]u8 };
const BATCH_GET_SIZE = 16;

pub fn get_first_newly_alloced_page(self: *const Journal) ?u32 {
    if (self.metadata.first_new_alloced_page == 0) {
        return null;
    }
    return self.metadata.first_new_alloced_page;
}

pub fn maybe_set_first_newly_alloced_page(self: *Journal, page_number: u32) void {
    if (self.metadata.first_new_alloced_page == 0) {
        self.metadata.first_new_alloced_page = page_number;
    }
}

pub fn batch_get_original_pages(self: *Journal, offset: u32) !struct {
    pages: [BATCH_GET_SIZE]OriginalPage,
    n_read: u32,
} {
    const metadata = &self.metadata;
    var pages = [_]OriginalPage{OriginalPage{ .page_number = 0, .page = undefined }} ** BATCH_GET_SIZE;

    var i: u32 = offset;
    var j: u8 = 0;
    while (i < metadata.n_pages and j < BATCH_GET_SIZE) {
        const original_page_number = self.metadata.pages[i];
        pages[j].page_number = original_page_number;
        // Journal page zero is metadata; originals follow in recording order.
        _ = try self.io.read(i + 1, &pages[j].page);
        i += 1;
        j += 1;
    }

    if (j < BATCH_GET_SIZE) {
        // total collected - pages from metadata
        var already_collected_pages_from_entries = i - metadata.n_pages;

        while (already_collected_pages_from_entries < self.entries.len and j < BATCH_GET_SIZE) {
            pages[j] = .{
                .page_number = self.entries.buffer[already_collected_pages_from_entries].page_number,
                .page = self.entries.buffer[already_collected_pages_from_entries].entry,
            };
            j += 1;
            already_collected_pages_from_entries += 1;
        }
    }

    return .{ .pages = pages, .n_read = j };
}

// record original state of the page
pub fn record(self: *Journal, page_number: u32, entry: [muscle.PAGE_SIZE]u8) !void {
    // check if record already exists
    for (0..self.metadata.n_pages) |i| {
        if (self.metadata.pages[i] == page_number) {
            return;
        }
    }

    // check if it exists inside entries
    for (self.entries.const_slice()) |*e| {
        if (e.page_number == page_number) {
            return;
        }
    }

    // if unsaved entries are full then persist first
    if (self.entries.len == self.entries.capacity()) {
        try self.persist();
    }

    self.entries.push(JournalEntry{ .page_number = page_number, .entry = entry });
}

// Save all the original unsaved pages to the journal file.
// After we write all the pages then we update the header page saving the
// metadata of journal file.
pub fn persist(self: *Journal) !void {
    if (self.entries.len == 0 and self.metadata.first_new_alloced_page == 0) return;

    var metadata = &self.metadata;

    // write unsaved pages
    for (self.entries.const_slice()) |*entry| {
        const page_number = metadata.n_pages + 1;
        _ = try self.io.write(page_number, &entry.entry);
        metadata.pages[metadata.n_pages] = entry.page_number;
        metadata.n_pages += 1;
    }

    // write metadata page
    // NOTE: It's important that we write metadata page only after saving
    // all the entries.
    _ = try self.io.write(0, std.mem.asBytes(metadata));

    // reset entries
    self.entries.clear();
}

// clear the journal file
pub fn clear(self: *Journal) !void {
    if (self.entries.len > 0 or
        self.metadata.n_pages > 0 or
        self.metadata.first_new_alloced_page > 0)
    {
        self.entries.clear();
        self.metadata = JournalMetadataPage.init();
        try self.io.truncate(0);
    }
}

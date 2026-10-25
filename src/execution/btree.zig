const std = @import("std");
const muscle = @import("../muscle.zig");

const assert = std.debug.assert;
const serde = muscle.common.serde;
const BoundedArray = muscle.common.BoundedArray;
const PageManager = muscle.PageManager;
const page_types = muscle.page_types;
const Page = page_types.Page;
const Cell = page_types.Cell;

const Self = @This();

context: *muscle.QueryContext,
root_page_number: muscle.PageNumber,
// data type of *key* used inside the btree
primary_key_data_type: muscle.DataType,

pub fn init(
    context: *muscle.QueryContext,
    root_page_number: muscle.PageNumber,
    primary_key_data_type: muscle.DataType,
) Self {
    return Self{
        .context = context,
        .root_page_number = root_page_number,
        .primary_key_data_type = primary_key_data_type,
    };
}

const PathDetail = struct {
    parent: muscle.PageNumber,
    child: muscle.PageNumber, // this is here alongside the child_index to avoid array access
    child_index: u16, // this is the index in `.children` array.
};

fn search_internal(self: *const Self, key: []const u8) !std.ArrayList(PathDetail) {
    var path = std.ArrayList(PathDetail).empty;
    var page_number = self.root_page_number;

    while (true) {
        const current = page_number;
        const node = try self.context.pager.get(.data_page, current);
        defer self.context.pager.release(current);
        if (node.is_leaf()) break;

        const child_index = switch (node.search(key, self.primary_key_data_type)) {
            .found, .go_down => |i| i,
        };
        const path_detail = PathDetail{
            .parent = current,
            .child_index = child_index,
            .child = node.child_at_slot(child_index),
        };
        try path.append(self.context.arena, path_detail);
        page_number = path_detail.child;
    }

    return path;
}

/// Returns an owned copy of the row for a key, or null when it is absent.
pub fn find(self: *Self, key: []const u8) !?muscle.page_types.EncodedCellContent {
    var path = try self.search_internal(key);
    defer path.deinit(self.context.arena);
    const leaf_page = if (path.pop()) |parent| parent.child else self.root_page_number;
    const leaf = try self.context.pager.get(.data_page, leaf_page);
    defer self.context.pager.release(leaf_page);
    return switch (leaf.search(key, self.primary_key_data_type)) {
        .found => |slot| try self.context.arena.dupe(u8, leaf.cell_at_slot(slot).content),
        .go_down => null,
    };
}

pub fn find_first_leaf(self: *Self) !muscle.PageNumber {
    var curr = self.root_page_number;
    while (true) {
        const current = curr;
        const curr_page = try self.context.pager.get(.data_page, current);
        defer self.context.pager.release(current);
        if (curr_page.is_leaf()) return curr;
        curr = curr_page.cell_at_slot(0).left_child;
    }

    unreachable;
}

/// Locates the first possible row at a lower bound; slot may be past this leaf.
pub fn seek(self: *Self, key: []const u8, inclusive: bool) !struct { page: muscle.PageNumber, slot: Page.SlotArrayIndex } {
    var path = try self.search_internal(key);
    defer path.deinit(self.context.arena);
    const page = if (path.pop()) |parent| parent.child else self.root_page_number;
    const leaf = try self.context.pager.get(.data_page, page);
    defer self.context.pager.release(page);
    const slot = switch (leaf.search(key, self.primary_key_data_type)) {
        .found => |slot| if (inclusive) slot else slot + 1,
        .go_down => |slot| slot,
    };
    return .{ .page = page, .slot = slot };
}

fn assert_nonnull_key(key: []const u8) void {
    assert(key.len > 1 and key[0] != 0);
}

pub fn insert(self: *Self, key: []const u8, cell_bytes: []const u8) !void {
    assert_nonnull_key(key);
    var path = try self.search_internal(key);
    defer path.deinit(self.context.arena);

    var target_leaf_page = self.root_page_number;
    var leaf_index_in_parent: ?u16 = null;
    var leaf_parent_page: ?muscle.PageNumber = null;

    if (path.pop()) |leaf_parent_info| {
        leaf_parent_page = leaf_parent_info.parent;
        leaf_index_in_parent = leaf_parent_info.child_index;
        target_leaf_page = leaf_parent_info.child;
    }

    const search_result = blk: {
        const leaf = try self.context.pager.get(.data_page, target_leaf_page);
        defer self.context.pager.release(target_leaf_page);
        break :blk leaf.search(key, self.primary_key_data_type);
    };
    const cell = Cell.init(cell_bytes, null);

    switch (search_result) {
        .found => {
            return error.DuplicateKey;
        },
        .go_down => |insert_at_slot| {
            try self.balance(
                target_leaf_page,
                leaf_parent_page,
                leaf_index_in_parent,
                &path,
                .{ .leaf_operation = .{
                    .insert = .{
                        .cell = cell,
                        .insert_at_slot = insert_at_slot,
                    },
                } },
            );
        },
    }
}

pub fn update(self: *Self, key: []const u8, cell_bytes: []const u8) !void {
    assert_nonnull_key(key);
    const cell = Cell.init(cell_bytes, null);
    var path = try self.search_internal(key);
    defer path.deinit(self.context.arena);

    var target_leaf_page = self.root_page_number;
    var leaf_index_in_parent: ?u16 = null;
    var leaf_parent_page: ?muscle.PageNumber = null;

    if (path.pop()) |leaf_parent_info| {
        leaf_parent_page = leaf_parent_info.parent;
        leaf_index_in_parent = leaf_parent_info.child_index;
        target_leaf_page = leaf_parent_info.child;
    }

    const search_result = blk: {
        const leaf = try self.context.pager.get(.data_page, target_leaf_page);
        defer self.context.pager.release(target_leaf_page);
        break :blk leaf.search(key, self.primary_key_data_type);
    };

    switch (search_result) {
        .found => |update_at_slot| {
            const new_key = cell.get_keys_slice(false, self.primary_key_data_type);
            if (serde.compare_serialized_bytes(self.primary_key_data_type, key, new_key) != .eq) {
                var destination_path = try self.search_internal(new_key);
                defer destination_path.deinit(self.context.arena);
                const destination_page = if (destination_path.pop()) |parent| parent.child else self.root_page_number;
                {
                    const destination = try self.context.pager.get(.data_page, destination_page);
                    defer self.context.pager.release(destination_page);
                    if (destination.search(new_key, self.primary_key_data_type) == .found) return error.DuplicateKey;
                }

                // Preserve caller-provided slices that may reference pages changed by delete.
                const saved_key = try self.context.arena.dupe(u8, key);
                const saved_row = try self.context.arena.dupe(u8, cell_bytes);
                const saved_cell = Cell.init(saved_row, null);
                try self.delete(saved_key);
                try self.insert(saved_cell.get_keys_slice(false, self.primary_key_data_type), saved_row);
                return;
            }
            try self.balance(
                target_leaf_page,
                leaf_parent_page,
                leaf_index_in_parent,
                &path,
                .{ .leaf_operation = .{
                    .update = .{
                        .cell = cell,
                        .update_at_slot = update_at_slot,
                    },
                } },
            );
        },
        .go_down => {
            return error.KeyNotFound;
        },
    }
}

pub fn delete(self: *Self, key: []const u8) !void {
    assert_nonnull_key(key);
    var path = try self.search_internal(key);
    defer path.deinit(self.context.arena);

    var target_leaf_page = self.root_page_number;
    var leaf_index_in_parent: ?u16 = null;
    var leaf_parent_page: ?muscle.PageNumber = null;

    if (path.pop()) |leaf_parent_info| {
        leaf_parent_page = leaf_parent_info.parent;
        leaf_index_in_parent = leaf_parent_info.child_index;
        target_leaf_page = leaf_parent_info.child;
    }

    const search_result = blk: {
        const leaf = try self.context.pager.get(.data_page, target_leaf_page);
        defer self.context.pager.release(target_leaf_page);
        break :blk leaf.search(key, self.primary_key_data_type);
    };

    switch (search_result) {
        .found => |delete_at_slot| {
            try self.balance(
                target_leaf_page,
                leaf_parent_page,
                leaf_index_in_parent,
                &path,
                .{ .leaf_operation = .{
                    .delete = .{
                        .delete_at_slot = delete_at_slot,
                    },
                } },
            );
        },
        .go_down => {
            return error.KeyNotFound;
        },
    }
}

const LeafOperation = union(enum) {
    insert: struct {
        cell: Cell,
        insert_at_slot: Page.SlotArrayIndex,
    },
    update: struct {
        cell: Cell,
        update_at_slot: Page.SlotArrayIndex,
    },
    delete: struct {
        delete_at_slot: Page.SlotArrayIndex,
    },
};
const SiblingUpdateInfo = BoundedArray(struct {
    sibling_slot_index: Page.SlotArrayIndex,
    // zero indicates we freed sibling page
    sibling_page_number: muscle.PageNumber,
}, MAX_LOADED_SIBLINGS);
const TreeChangeInfo = struct {
    sibling_updates: SiblingUpdateInfo,
    // new page should get attached after last sibling
    newly_created_page: ?muscle.PageNumber = null,
};
fn balance(
    self: *Self,
    target_page_number: muscle.PageNumber, // the page we are balancing
    parent_page_number: ?muscle.PageNumber, // null for root page
    target_page_slot_inside_parent: ?u16, // null for root node
    path: *std.ArrayList(PathDetail),
    modification_request: union(enum) {
        leaf_operation: LeafOperation,
        propagated_changes: TreeChangeInfo,
    },
) !void {
    const pager = self.context.pager;
    const target_page = try pager.get_mut(.data_page, target_page_number);
    var target_pinned = true;
    defer if (target_pinned) pager.release(target_page_number);
    const is_leaf = target_page.is_leaf();
    const is_root = parent_page_number == null;

    var next_change_info: ?TreeChangeInfo = null;

    if (is_root) {
        if (is_leaf) {
            switch (modification_request.leaf_operation) {
                .insert => |data| {
                    target_page.insert(data.cell, data.insert_at_slot) catch {
                        try self.split_leaf_root(target_page, true, data.cell, data.insert_at_slot);
                    };
                },

                .update => |data| {
                    target_page.update(data.cell, data.update_at_slot) catch {
                        try self.split_leaf_root(target_page, false, data.cell, data.update_at_slot);
                    };
                },

                .delete => |data| {
                    target_page.remove(data.delete_at_slot);
                },
            }
        } else {
            const space_needed = try self.calculate_space_after_modifications(
                target_page,
                &modification_request.propagated_changes,
            );

            if (space_needed <= Page.CONTENT_MAX_SIZE) {
                try self.update_internal_node_with_change_info(
                    target_page,
                    &modification_request.propagated_changes,
                );

                // if root becomes empty after update, then copy right_child into root and free right_child
                if (target_page.content_size == 0) {
                    const right_number = target_page.right_child;
                    const right = try pager.get(.data_page, right_number);
                    target_page.* = right.*;
                    pager.release(right_number);
                    try pager.free(self.context.catalog.metadata, right_number);
                }
            } else {
                try self.split_internal_root(target_page, modification_request.propagated_changes);
            }
        }

        return;
    }

    if (is_leaf) {
        switch (modification_request.leaf_operation) {
            .insert => |data| {
                target_page.insert(data.cell, data.insert_at_slot) catch {
                    pager.release(target_page_number);
                    target_pinned = false;
                    var siblings = LoadedSiblings{};
                    defer self.release_siblings(&siblings);
                    try self.load_siblings(parent_page_number.?, target_page_slot_inside_parent.?, &siblings);

                    // distribute
                    next_change_info = try self.modify_leaf_node(&siblings, true, data.cell, target_page_number, data.insert_at_slot);
                };
            },

            .update => |data| {
                target_page.update(data.cell, data.update_at_slot) catch {
                    pager.release(target_page_number);
                    target_pinned = false;
                    var siblings = LoadedSiblings{};
                    defer self.release_siblings(&siblings);
                    try self.load_siblings(parent_page_number.?, target_page_slot_inside_parent.?, &siblings);

                    // distribute
                    next_change_info = try self.modify_leaf_node(&siblings, false, data.cell, target_page_number, data.update_at_slot);
                };
            },

            .delete => |data| {
                target_page.remove(data.delete_at_slot);

                // need to check if the child becomes empty after deleting an key
                // if it does then we will need to free this page and balance the tree
                if (target_page.num_slots == 0) {
                    next_change_info = TreeChangeInfo{
                        .sibling_updates = SiblingUpdateInfo{},
                    };
                    next_change_info.?.sibling_updates.push(.{
                        .sibling_page_number = 0,
                        .sibling_slot_index = target_page_slot_inside_parent.?,
                    });
                    pager.release(target_page_number);
                    target_pinned = false;
                    try self.free_page(target_page_number);
                }
            },
        }
    } else {
        // internal nodes

        const space_needed = try self.calculate_space_after_modifications(
            target_page,
            &modification_request.propagated_changes,
        );

        if (space_needed == 0 or space_needed > Page.CONTENT_MAX_SIZE) {
            pager.release(target_page_number);
            target_pinned = false;
            var siblings = LoadedSiblings{};
            defer self.release_siblings(&siblings);
            try self.load_siblings(parent_page_number.?, target_page_slot_inside_parent.?, &siblings);

            next_change_info = try self.modify_internal_node(
                &siblings,
                target_page_number,
                &modification_request.propagated_changes,
            );
        } else {
            try self.update_internal_node_with_change_info(
                target_page,
                &modification_request.propagated_changes,
            );

            // assert that we should not end up removing all cells
            assert(target_page.num_slots > 0);
        }
    }

    if (target_pinned) {
        pager.release(target_page_number);
        target_pinned = false;
    }

    // no further balancing is needed
    if (next_change_info == null) {
        return;
    }

    // call balance on the parent
    if (path.pop()) |parent_info| {
        try self.balance(
            parent_info.child,
            parent_info.parent,
            parent_info.child_index,
            path,
            .{ .propagated_changes = next_change_info.? },
        );
    } else {
        try self.balance(
            parent_page_number.?,
            null,
            null,
            path,
            .{ .propagated_changes = next_change_info.? },
        );
    }
}

const MAX_LOADED_SIBLINGS = 3;
const LoadedSiblings = BoundedArray(
    struct {
        page_number: muscle.PageNumber,
        page: *Page,
        pinned: bool = true,
        slot_index: Page.SlotArrayIndex,
    },
    MAX_LOADED_SIBLINGS,
);
fn release_siblings(self: *Self, siblings: *LoadedSiblings) void {
    for (siblings.slice()) |*sibling| {
        if (sibling.pinned) {
            self.context.pager.release(sibling.page_number);
            sibling.pinned = false;
        }
    }
}

// @Perf we can just use left and right pointers instead of using parent
// @Perf use heap?
fn load_siblings(
    self: *Self,
    parent_page_number: muscle.PageNumber,
    child_index: u16,
    siblings: *LoadedSiblings,
) !void {
    const parent = try self.context.pager.get(.data_page, parent_page_number);
    defer self.context.pager.release(parent_page_number);

    var num_siblings_per_side: u8 = 1;
    if (child_index == 0 or child_index == parent.num_slots) num_siblings_per_side = 2;

    for (child_index -| num_siblings_per_side..child_index + num_siblings_per_side + 1) |index| {
        if (index > parent.num_slots) break;

        const page_number = parent.child_at_slot(@intCast(index));
        siblings.push(.{
            .page_number = page_number,
            .page = try self.context.pager.get_mut(.data_page, page_number),
            .slot_index = @intCast(index),
        });
    }
}

fn update_left_pointer(self: *Self, page_number: muscle.PageNumber, left: muscle.PageNumber) !void {
    // Zero marks the end of a sibling chain; page zero contains database metadata.
    if (page_number == 0) return;
    const page = try self.context.pager.get_mut(.data_page, page_number);
    defer self.context.pager.release(page_number);
    page.left = left;
}

fn free_page(self: *Self, page_number: muscle.PageNumber) !void {
    const neighbors = blk: {
        const page = try self.context.pager.get(.data_page, page_number);
        defer self.context.pager.release(page_number);
        break :blk .{ .left = page.left, .right = page.right };
    };
    if (neighbors.left > 0) {
        const left = try self.context.pager.get_mut(.data_page, neighbors.left);
        defer self.context.pager.release(neighbors.left);
        left.right = neighbors.right;
    }
    try self.update_left_pointer(neighbors.right, neighbors.left);

    try self.context.pager.free(self.context.catalog.metadata, page_number);
}

fn get_divider_key(
    self: *Self,
    node: *const Page,
) ![]const u8 {
    //
    // Divider key is the key which is less than or equal to all the keys from subtree attached to node.
    //
    // Logic has to be different for different types of pages.
    // When node is a leaf node then it will be last key Otherwise we need to traverse the subtree towards right
    // reach leaf and return collect last cell from there.
    //
    // @Perf
    // Note: When someone ask for divider key on some page all needed updates are already done to subtree
    // linked to that page so we can cache the keys by page number for easy retrieval.
    //

    var slice: []const u8 = undefined;

    if (node.is_leaf()) {
        const cell = node.cell_at_slot(node.num_slots - 1);
        slice = cell.get_keys_slice(!node.is_leaf(), self.primary_key_data_type);
    } else {
        // traverse right until we reach leaf or we find inside the cache
        var curr = node.right_child;

        while (true) {
            assert(curr > 0);

            const current = curr;
            const curr_page = try self.context.pager.get(.data_page, current);
            defer self.context.pager.release(current);

            if (curr_page.is_leaf()) {
                const cell = curr_page.cell_at_slot(curr_page.num_slots - 1);
                return try self.context.arena.dupe(u8, cell.get_keys_slice(false, self.primary_key_data_type));
            }

            // traverse towards right
            curr = curr_page.right_child;
        }
    }

    // @important: return pointer to the heap memory
    return try self.context.arena.dupe(u8, slice);
}

// this updates the node assuming the needed space is available
fn update_internal_node_with_change_info(
    self: *Self,
    node: *Page,
    change_info: *const TreeChangeInfo,
) !void {
    const pager = self.context.pager;

    for (change_info.sibling_updates.const_slice()) |info| {
        if (info.sibling_page_number == 0) {
            // we have freed child attached to this node
            // we should also let go of this divider key

            // if we have freed right child then attach left_child of last as new right child and free existing last slot
            if (info.sibling_slot_index == node.num_slots) {
                const last_cell = node.cell_at_slot(node.num_slots - 1);
                node.right_child = last_cell.left_child;
                node.remove(node.num_slots - 1);
            } else {
                node.remove(info.sibling_slot_index);
            }
        } else {

            // if sibling is last one we don't need to update divider key
            if (info.sibling_slot_index == node.num_slots) {
                break;
            }

            const sibling_node = try pager.get(.data_page, info.sibling_page_number);
            defer pager.release(info.sibling_page_number);
            const divider_cell = Cell.init(try self.get_divider_key(sibling_node), info.sibling_page_number);
            try node.update(divider_cell, info.sibling_slot_index);
        }
    }

    // if we have new page then add new divider key after last sibling
    if (change_info.newly_created_page) |new_page_number| {
        const last_sibling_info = change_info.sibling_updates.get(change_info.sibling_updates.len - 1);

        var divider_cell: Cell = undefined;

        // if the last sibling is the right child
        if (last_sibling_info.sibling_slot_index == node.num_slots) {
            const right_child = node.right_child;
            assert(last_sibling_info.sibling_page_number == right_child);
            const curr_last_node = try pager.get(.data_page, right_child);
            defer pager.release(right_child);
            // right_child will become left_child of divider key
            divider_cell = Cell.init(try self.get_divider_key(curr_last_node), right_child);
            try node.append(divider_cell);
            node.right_child = new_page_number;
        } else {
            const new_page_node = try pager.get(.data_page, new_page_number);
            defer pager.release(new_page_number);
            divider_cell = Cell.init(try self.get_divider_key(new_page_node), new_page_number);
            try node.insert(divider_cell, last_sibling_info.sibling_slot_index + 1);
        }
    }
}

// this tells how much resultant space will become after incorporating
// prev distribution change with existing cells
fn calculate_space_after_modifications(
    self: *Self,
    curr_state: *const Page,
    change_info: *const TreeChangeInfo,
) !usize {
    var space_needed: usize = 0;
    var last_increment: usize = 0;

    const first_updated_slot_index = change_info.sibling_updates.get(0).sibling_slot_index;
    const last_updated_slot_index =
        change_info.sibling_updates.get(change_info.sibling_updates.len - 1).sibling_slot_index;

    for (0..first_updated_slot_index) |slot_index| {
        const cell = curr_state.cell_at_slot(@intCast(slot_index));
        last_increment = cell.size + @sizeOf(Page.SlotArrayEntry);
        space_needed += last_increment;
    }

    for (change_info.sibling_updates.const_slice()) |info| {
        // for right child we don't need space
        // but if the page was previously freed then previous cell will give new right child and hence
        // we need to subtract space
        if (info.sibling_slot_index == curr_state.num_slots and info.sibling_page_number > 0)
            break;

        // if we have freed some siblings
        if (info.sibling_page_number == 0) {
            // if we have freed right child then previous key is not needed
            if (info.sibling_slot_index == curr_state.num_slots) {
                assert(last_increment > 0);
                space_needed -= last_increment;
            }
        } else {
            const node = try self.context.pager.get(.data_page, info.sibling_page_number);
            defer self.context.pager.release(info.sibling_page_number);
            const cell_size = (try self.get_divider_key(node)).len + Cell.HEADER_SIZE;
            last_increment = cell_size + @sizeOf(Page.SlotArrayEntry);
            space_needed += last_increment;
        }
    }

    if (last_updated_slot_index + 1 < curr_state.num_slots) {
        for (last_updated_slot_index + 1..curr_state.num_slots) |slot_index| {
            const cell = curr_state.cell_at_slot(@intCast(slot_index));
            last_increment = cell.size + @sizeOf(Page.SlotArrayEntry);
            space_needed += last_increment;
        }
    }

    if (change_info.newly_created_page) |new_page_number| {
        const node = try self.context.pager.get(.data_page, new_page_number);
        defer self.context.pager.release(new_page_number);
        const new_cell_size = (try self.get_divider_key(node)).len + Cell.HEADER_SIZE;
        space_needed += @intCast(new_cell_size);
        space_needed += @sizeOf(Page.SlotArrayEntry);
    }

    return space_needed;
}

fn modify_leaf_node(
    self: *Self,
    siblings: *LoadedSiblings,
    is_new_cell: bool,
    cell: Cell,
    cell_page_number: muscle.PageNumber,
    cell_slot_index: Page.SlotArrayIndex,
) !TreeChangeInfo {
    const right_neighbor = siblings.get(siblings.len - 1).page.right;
    const arena = self.context.arena;

    var raw_cells = std.ArrayList([]u8).empty;
    //defer {
    //    for (raw_cells.items) |slice| {
    //        self.context.arena.free(slice);
    //    }
    //    raw_cells.deinit();
    //}

    // collect cells
    for (siblings.slice()) |*s| {
        for (0..s.page.num_slots) |slot| {
            var bytes_slice: []u8 = undefined;

            if (s.page_number == cell_page_number and slot == cell_slot_index) {
                // if it's a new cell then we need to add this new cell before existing cell
                if (is_new_cell) {
                    bytes_slice = try arena.alloc(u8, cell.size);
                    cell.to_bytes(bytes_slice);
                    try raw_cells.append(arena, bytes_slice);

                    // add existing cell
                    bytes_slice = try arena.dupe(u8, s.page.raw_cell_slice_at_slot(@intCast(slot)));
                    try raw_cells.append(arena, bytes_slice);
                } else {
                    // skip adding existing cell and only add new cell
                    bytes_slice = try arena.alloc(u8, cell.size);
                    cell.to_bytes(bytes_slice);
                    try raw_cells.append(arena, bytes_slice);
                }
            } else {
                bytes_slice = try arena.dupe(u8, s.page.raw_cell_slice_at_slot(@intCast(slot)));
                try raw_cells.append(arena, bytes_slice);
            }
        }

        // if we need to insert at last
        if (s.page_number == cell_page_number and cell_slot_index == s.page.num_slots) {
            const bytes_slice = try arena.alloc(u8, cell.size);
            cell.to_bytes(bytes_slice);
            try raw_cells.append(arena, bytes_slice);
        }

        // reset sibling
        s.page.reset_content();
    }

    var change_info = TreeChangeInfo{
        .sibling_updates = SiblingUpdateInfo{},
    };

    // distribute
    // @Perf Before we distribute the cells it would be great if we make sure the pages are in ascending order
    var curr: u16 = 0;
    var last_filled_sibling_index: u16 = 0;

    for (siblings.slice(), 0..) |*sib, i| {
        if (curr == raw_cells.items.len) {
            self.context.pager.release(sib.page_number);
            sib.pinned = false;
            try self.context.pager.free(self.context.catalog.metadata, sib.page_number);
            // mark siblings as free
            change_info.sibling_updates.push(.{
                .sibling_slot_index = sib.slot_index,
                .sibling_page_number = 0,
            });

            continue;
        }

        last_filled_sibling_index = @intCast(i);

        while (curr < raw_cells.items.len) {
            var failed = false;
            sib.page.append(Cell.from_bytes(raw_cells.items[curr])) catch |err| {
                assert(err == error.Overflow);
                failed = true;
            };

            if (failed) {
                change_info.sibling_updates.push(.{
                    .sibling_slot_index = sib.slot_index,
                    .sibling_page_number = sib.page_number,
                });

                // move to next sibling
                break;
            }

            curr += 1;
        }
    }

    // if we still have cells we need to create new page
    if (curr < raw_cells.items.len) {
        const allocated = try self.context.pager.get_free(.data_page, self.context.catalog.metadata);
        defer self.context.pager.release(allocated.page_number);
        const new_page_number = allocated.page_number;
        const new_page = allocated.ptr;

        while (curr < raw_cells.items.len) {
            try new_page.append(Cell.from_bytes(raw_cells.items[curr]));
            curr += 1;
        }

        var last_sibling = &siblings.slice()[siblings.len - 1];
        const last_siblings_right_neighbor_page = last_sibling.page.right;

        // update pointers
        new_page.right = last_sibling.page.right;
        last_sibling.page.right = new_page_number;
        new_page.left = last_sibling.page_number;

        try self.update_left_pointer(last_siblings_right_neighbor_page, new_page_number);

        change_info.newly_created_page = new_page_number;
    } else {
        // when we have freed some siblings we need to adjust left, right pointers
        if (last_filled_sibling_index < siblings.len - 1) {
            var last_filled_sibling = &siblings.buffer[last_filled_sibling_index];

            last_filled_sibling.page.right = right_neighbor;

            try self.update_left_pointer(right_neighbor, last_filled_sibling.page_number);
        }
    }

    return change_info;
}

fn split_internal_root(
    self: *Self,
    root: *Page,
    change_info: TreeChangeInfo,
) !void {
    const pager = self.context.pager;

    var raw_cells = try std.ArrayList([]u8).initCapacity(
        self.context.arena,
        root.num_slots + 1,
    );
    //defer {
    //    for (raw_cells.items) |slice| {
    //        self.context.arena.free(slice);
    //    }
    //    raw_cells.deinit();
    //}

    // first collect all cells before siblings
    const first_sibling_index = change_info.sibling_updates.get(0).sibling_slot_index;
    for (0..first_sibling_index) |slot| {
        var bytes_slice: []u8 = undefined;

        bytes_slice = try self.context.arena.dupe(u8, root.raw_cell_slice_at_slot(@intCast(slot)));
        try raw_cells.append(self.context.arena, bytes_slice);
    }

    var skip_new_page_cell = false;

    // siblings are updated so get the updated last cells
    for (change_info.sibling_updates.const_slice()) |sibling_info| {
        // handle the last sibling
        if (sibling_info.sibling_slot_index == root.num_slots) {
            // last sibling is right_child so it doesn't need a cell
            // but if we do have a new page after last sibling we will create a cell here itself
            if (change_info.newly_created_page) |new_page_number| {
                root.right_child = new_page_number;
                skip_new_page_cell = true;
            } else {
                break;
            }
        }

        var cell: Cell = undefined;
        var bytes_slice: []u8 = undefined;

        const sibling = try pager.get(.data_page, sibling_info.sibling_page_number);
        defer pager.release(sibling_info.sibling_page_number);
        cell = Cell.init(try self.get_divider_key(sibling), sibling_info.sibling_page_number);
        bytes_slice = try self.context.arena.alloc(u8, cell.size);
        cell.to_bytes(bytes_slice);
        try raw_cells.append(self.context.arena, bytes_slice);
    }

    // if new page is added need to add cell
    if (change_info.newly_created_page) |new_page_number| {
        if (!skip_new_page_cell) {
            // cell content depends new page
            var cell: Cell = undefined;

            const new_page = try pager.get(.data_page, new_page_number);
            defer pager.release(new_page_number);
            cell = Cell.init(try self.get_divider_key(new_page), new_page_number);
            const bytes_slice = try self.context.arena.alloc(u8, cell.size);
            cell.to_bytes(bytes_slice);
            try raw_cells.append(self.context.arena, bytes_slice);
        }
    }

    // collect remaning cells from last_sibling_index .. root.num_slots
    const last_sibling_index = change_info.sibling_updates.get(change_info.sibling_updates.len - 1).sibling_slot_index;
    if (last_sibling_index + 1 < root.num_slots) {
        for (last_sibling_index + 1..root.num_slots) |slot| {
            var bytes_slice: []u8 = undefined;

            bytes_slice = try self.context.arena.dupe(u8, root.raw_cell_slice_at_slot(@intCast(slot)));
            try raw_cells.append(self.context.arena, bytes_slice);
        }
    }

    // distribute
    {
        var new_root = Page.init();

        const left = try pager.get_free(.data_page, self.context.catalog.metadata);
        defer pager.release(left.page_number);
        const right = try pager.get_free(.data_page, self.context.catalog.metadata);
        defer pager.release(right.page_number);

        // we need to have at least one cell inside right so our logic is designed for that
        // @Perf: we can probably try to improve the logic and try to distribute such that difference between left's size and right's size is as minimal as possible

        assert(raw_cells.items.len > 2);

        var fill_right = false;
        for (raw_cells.items, 0..) |cell_bytes, i| {
            var cell = Cell.from_bytes(cell_bytes);

            if (raw_cells.items.len - i == 2) {
                fill_right = true;
            }

            if (!fill_right) {
                left.ptr.append(cell) catch |err| {
                    assert(err == error.Overflow);
                    fill_right = true;
                };
            }

            if (fill_right) {
                if (new_root.num_slots == 0) {
                    left.ptr.right_child = cell.left_child;
                    cell.left_child = left.page_number;
                    try new_root.append(cell);
                    new_root.right_child = right.page_number;
                } else {
                    try right.ptr.append(cell);
                }
            }
        }

        right.ptr.right_child = root.right_child;
        left.ptr.right = right.page_number;
        right.ptr.left = left.page_number;

        // After distribution we should have at least one cell inside right
        assert(right.ptr.num_slots > 0);
        root.* = new_root;
    }
}

fn modify_internal_node(
    self: *Self,
    siblings: *LoadedSiblings,
    // for which page number below change info is for
    change_info_page_number: muscle.PageNumber,
    // previously done updates to page which is amongst loaded siblings
    change_info: *const TreeChangeInfo,
) !TreeChangeInfo {
    const right_neighbor = siblings.get(siblings.len - 1).page.right;
    var next_change_info = TreeChangeInfo{
        .sibling_updates = SiblingUpdateInfo{},
    };
    var raw_cells = std.ArrayList([]u8).empty;
    //defer {
    //    for (raw_cells.items) |slice| {
    //        self.context.arena.free(slice);
    //    }
    //    raw_cells.deinit();
    //}

    // first collect all cells inside the siblings
    // for all right_child's we will create a cell so that it's easy when we start putting them
    for (siblings.slice()) |*sibling_info| {
        const sibling_page_number = sibling_info.page_number;
        const sibling = sibling_info.page;
        var bytes_slice: []u8 = undefined;

        if (sibling_page_number == change_info_page_number) {
            const first_updated_slot_index = change_info.sibling_updates.get(0).sibling_slot_index;
            const last_updated_slot_index =
                change_info.sibling_updates.get(change_info.sibling_updates.len - 1).sibling_slot_index;

            // collect cells before update
            for (0..first_updated_slot_index) |slot_index| {
                bytes_slice = try self.context.arena.dupe(u8, sibling.raw_cell_slice_at_slot(@intCast(slot_index)));
                try raw_cells.append(self.context.arena, bytes_slice);
            }

            // collect latest with change info
            for (change_info.sibling_updates.const_slice()) |info| {
                // collect latest info for pages which we didn't free
                if (info.sibling_page_number == 0) {
                    // when we first encounter free page we know for sure that pages
                    // after that are also freed. We can add assert here to verify
                    break;
                }

                const node = try self.context.pager.get(.data_page, info.sibling_page_number);
                defer self.context.pager.release(info.sibling_page_number);
                const cell = Cell.init(
                    try self.get_divider_key(node),
                    info.sibling_page_number,
                );
                bytes_slice = try self.context.arena.alloc(u8, cell.size);
                cell.to_bytes(bytes_slice);
                try raw_cells.append(self.context.arena, bytes_slice);
            }

            // new ones should be added before adding remaining
            if (change_info.newly_created_page) |new_page_number| {
                const new_page = try self.context.pager.get(.data_page, new_page_number);
                defer self.context.pager.release(new_page_number);
                const cell = Cell.init(try self.get_divider_key(new_page), new_page_number);
                bytes_slice = try self.context.arena.alloc(u8, cell.size);
                cell.to_bytes(bytes_slice);
                try raw_cells.append(self.context.arena, bytes_slice);
            }

            // collect remaining slots
            if (last_updated_slot_index + 1 < sibling.num_slots + 1) {
                for (last_updated_slot_index + 1..sibling.num_slots + 1) |slot_index| {
                    // check if this is right child
                    if (slot_index == sibling.num_slots) {
                        const right_child = try self.context.pager.get(.data_page, sibling.right_child);
                        defer self.context.pager.release(sibling.right_child);
                        const cell = Cell.init(
                            try self.get_divider_key(right_child),
                            sibling.right_child,
                        );
                        bytes_slice = try self.context.arena.alloc(u8, cell.size);
                        cell.to_bytes(bytes_slice);
                        try raw_cells.append(self.context.arena, bytes_slice);
                    } else {
                        bytes_slice = try self.context.arena.dupe(
                            u8,
                            sibling.raw_cell_slice_at_slot(@intCast(slot_index)),
                        );
                        try raw_cells.append(self.context.arena, bytes_slice);
                    }
                }
            }
        } else {
            for (0..sibling.num_slots) |slot| {
                bytes_slice = try self.context.arena.dupe(u8, sibling.raw_cell_slice_at_slot(@intCast(slot)));
                try raw_cells.append(self.context.arena, bytes_slice);
            }

            {
                // Note: this can be also obtained from just copying cell from parent if parent is available here we can skip loading right_child
                const right_child = try self.context.pager.get(.data_page, sibling.right_child);
                defer self.context.pager.release(sibling.right_child);
                const cell = Cell.init(
                    try self.get_divider_key(right_child),
                    sibling.right_child,
                );
                bytes_slice = try self.context.arena.alloc(u8, cell.size);
                cell.to_bytes(bytes_slice);
                try raw_cells.append(self.context.arena, bytes_slice);
            }
        }

        // reset
        sibling.reset_content();
    }

    // put the cells starting from first sibling until sibling gets full
    // when sibling gets full we will attach right child and record change for parent
    // continue this until all cells are filled or we don't have any siblings left to fill
    // Maybe create new node or free

    // distribute
    // @Perf Before we distribute the cells it would be great if we make sure the pages are in ascending order
    var curr: u16 = 0;
    var last_filled_sibling_index: u16 = 0;
    for (siblings.slice(), 0..) |*sib, i| {
        if (curr == raw_cells.items.len) {
            self.context.pager.release(sib.page_number);
            sib.pinned = false;
            try self.context.pager.free(self.context.catalog.metadata, sib.page_number);
            // mark siblings as free
            next_change_info.sibling_updates.push(.{
                .sibling_slot_index = sib.slot_index,
                .sibling_page_number = 0,
            });

            continue;
        }

        last_filled_sibling_index = @intCast(i);

        while (curr < raw_cells.items.len) {
            var attach_right_child_and_move_to_next_sibling = false;

            // if we have only have three cells left and we can't fit two inside current sibling
            // then we will need to use one for right_child, and other two for next sibling
            if (raw_cells.items.len - curr == 3) {
                // need to check if we can fit two in this node itself (third will be right_child)
                var needed_space: usize = 0;
                needed_space += Cell.from_bytes(raw_cells.items[curr]).size;
                needed_space += Cell.from_bytes(raw_cells.items[curr + 1]).size;
                needed_space += 2 * @sizeOf(Page.SlotArrayEntry);

                if (needed_space > sib.page.free_space()) {
                    attach_right_child_and_move_to_next_sibling = true;
                }
            }

            // attach last one as right_child
            if (raw_cells.items.len - curr == 1) {
                attach_right_child_and_move_to_next_sibling = true;
            }

            if (!attach_right_child_and_move_to_next_sibling) {
                sib.page.append(Cell.from_bytes(raw_cells.items[curr])) catch |err| {
                    assert(err == error.Overflow);
                    attach_right_child_and_move_to_next_sibling = true;
                };
            }

            if (attach_right_child_and_move_to_next_sibling) {
                // attach right child and record change_info
                const cell = Cell.from_bytes(raw_cells.items[curr]);
                sib.page.right_child = cell.left_child;

                next_change_info.sibling_updates.push(.{
                    .sibling_slot_index = sib.slot_index,
                    .sibling_page_number = sib.page_number,
                });

                curr += 1;
                // move to next sibling
                break;
            }

            curr += 1;
        }
    }

    // if we still have cells we need to create new page
    if (curr < raw_cells.items.len) {
        // we shouldn't have only have one cell at this point
        assert(raw_cells.items.len - curr > 1);

        const allocated = try self.context.pager.get_free(.data_page, self.context.catalog.metadata);
        defer self.context.pager.release(allocated.page_number);
        const new_page_number = allocated.page_number;
        const new_page = allocated.ptr;

        for (curr..raw_cells.items.len - 1) |i| {
            try new_page.append(Cell.from_bytes(raw_cells.items[i]));
        }

        // set last one as right_child
        {
            const cell = Cell.from_bytes(raw_cells.items[raw_cells.items.len - 1]);
            new_page.right_child = cell.left_child;
        }

        var last_sibling = &siblings.slice()[siblings.len - 1];
        const last_siblings_right_neighbor_page = last_sibling.page.right;

        // update pointers
        new_page.right = last_siblings_right_neighbor_page;
        last_sibling.page.right = new_page_number;
        new_page.left = last_sibling.page_number;

        try self.update_left_pointer(last_siblings_right_neighbor_page, new_page_number);

        next_change_info.newly_created_page = new_page_number;
    }
    // when we have freed some siblings we need to adjust left, right pointers
    else if (last_filled_sibling_index < siblings.len - 1) {
        var last_filled_sibling = &siblings.buffer[last_filled_sibling_index];

        last_filled_sibling.page.right = right_neighbor;

        try self.update_left_pointer(right_neighbor, last_filled_sibling.page_number);
    }

    return next_change_info;
}

fn split_leaf_root(
    self: *Self,
    root: *Page,
    is_new_cell: bool,
    cell: Cell,
    slot_index: Page.SlotArrayIndex,
) !void {
    const pager = self.context.pager;
    const left = try pager.get_free(.data_page, self.context.catalog.metadata);
    defer pager.release(left.page_number);
    const right = try pager.get_free(.data_page, self.context.catalog.metadata);
    defer pager.release(right.page_number);

    var fill_right = false;
    for (0..root.num_slots) |curr_slot| {
        if (curr_slot == slot_index) {
            if (!fill_right) {
                left.ptr.append(cell) catch |err| {
                    assert(err == error.Overflow);
                    fill_right = true;
                };
            }

            if (fill_right) {
                try right.ptr.append(cell);
            }

            if (!is_new_cell) continue;
        }

        const curr_cell = root.cell_at_slot(@intCast(curr_slot));
        if (!fill_right) {
            left.ptr.append(curr_cell) catch |err| {
                assert(err == error.Overflow);
                fill_right = true;
            };
        }

        if (fill_right) {
            try right.ptr.append(curr_cell);
        }
    }

    // if the cell is meant to be inserted at last
    if (slot_index == root.num_slots) {
        if (!fill_right) {
            left.ptr.append(cell) catch |err| {
                assert(err == error.Overflow);
                fill_right = true;
            };
        }

        if (fill_right) {
            try right.ptr.append(cell);
        }
    }

    // pivot is the last cell inside the left
    const pivot_cell = Cell.init(try self.get_divider_key(left.ptr), left.page_number);

    // reset the root
    root.reset_content();
    // attach right page
    root.right_child = right.page_number;
    // attach left page
    try root.append(pivot_cell);

    // set left and right pointers
    left.ptr.right = right.page_number;
    right.ptr.left = left.page_number;
}

test {
    _ = @import("../testing/btree-tests.zig");
}

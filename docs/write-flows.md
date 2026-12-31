# MuscleDB write-flow diagrams

Open [write-flow.html](write-flow.html) in any browser. It works offline and includes clickable source references and a commit walkthrough.

Snapshot: current working tree on 19 October 2026. These diagrams describe the implementation, including its current limitations; they are not a runtime trace.

## 1 · End-to-end

One execute() call parses and plans all supplied statements, executes them, then finishes the write scope before returning a result.

```mermaid
flowchart TD
  sql["Muscle.execute(query)<br/>Parse → analyze → make_plans"]
  plans["Execute write plans<br/>INSERT / UPDATE / DELETE"]
  tree["BTree.insert / update / delete<br/>Search to leaf → balance()"]
  pager["PageManager.update_page<br/>Original image + latest cached bytes"]
  partial["commit(false)<br/>Flush current batch; keep journal"]
  finish["Execution finished?<br/>All plans succeeded or an error occurred"]
  full["Success: commit(true)<br/>Flush remainder → clear journal"]
  rollback["Error: rollback + catalog reload<br/>Undo all partial batches too"]
  result["Return query result<br/>Success or handled client error"]
  sql --> plans
  plans --> tree
  tree -->|"page changes"| pager
  pager -->|"capacity reached"| partial
  tree -->|"operation / plan loop done"| finish
  finish -->|"success"| full
  finish -->|"error"| rollback
  full --> result
  rollback --> result
```

- A partial commit is a batch flush within the same write scope. It does not make that batch independent of rollback. After it returns, the suspended page operation continues.
- Explicit SQL COMMIT / ROLLBACK are not implemented: their parser functions are unreachable. These diagrams show internal pager commits.

Source references:

- **Muscle.execute(query)**: [src/database.zig:40](../src/database.zig#L40) — Parser and analyzer run before execution. All plans from this call share the pager and final commit/rollback decision.
- **Execute write plans**: [src/planner.zig:67](../src/planner.zig#L67) — INSERT serializes a row. UPDATE materializes and validates all replacement rows before writing. DELETE copies all selected keys before modifying the tree. Sources can be exact lookup, range scan, or filtered scan.
- **BTree.insert / update / delete**: [src/execution/BTree.zig:108](../src/execution/BTree.zig#L108) — The leaf operation is performed inside balance(). A successful local write may finish here; overflow or empty pages can cause redistribution and recursive parent changes.
- **PageManager.update_page**: [src/storage/PageManager.zig:167](../src/storage/PageManager.zig#L167) — Every changed tree page goes through the pager. Allocating and freeing pages also affects pager state and catalog allocation metadata.
- **commit(false)**: [src/storage/PageManager.zig:158](../src/storage/PageManager.zig#L158) — mark_dirty() checks capacity before adding a page. If 1,000 pages are already dirty, it flushes that batch and then marks the requested page. This can happen during a balancing call.
- **Execution finished?**: [src/database.zig:126](../src/database.zig#L126) — The executor decides whether to commit or roll back after the plan loop. Propagated write errors also have an errdefer rollback path.
- **Success: commit(true)**: [src/storage/PageManager.zig:98](../src/storage/PageManager.zig#L98) — The final call writes dirty pages and clears the journal, even if a partial commit left no dirty pages. The result is returned afterward. A final commit error currently panics.
- **Error: rollback + catalog reload**: [src/database.zig:149](../src/database.zig#L149) — rollback_and_refresh() restores original pages, truncates appended pages, clears dirty/cache/journal state, and rebuilds the catalog.
- **Return query result**: [src/database.zig:145](../src/database.zig#L145) — Results may be built during execution, but execute() returns after its final commit or rollback decision.

## 2 · INSERT / UPDATE / DELETE

SQL preparation differs, but all three paths search for a leaf and call balance().

```mermaid
flowchart TD
  insert["INSERT plan<br/>Resolve values; validate; serialize"]
  update["UPDATE plan<br/>Read + validate every replacement"]
  delete["DELETE plan<br/>Collect owned copies of all keys"]
  bi["BTree.insert(key,row)<br/>Duplicate → error; absent → insert"]
  bu["BTree.update(key,row)<br/>Found → replace; absent → error"]
  bd["BTree.delete(key)<br/>Found → remove; absent → error"]
  balance["balance(leaf_operation)<br/>Modify leaf; propagate if needed"]
  pages["Pager page changes<br/>Tree pages; links; allocation/free state"]
  catalog["Catalog persistence by plan<br/>INSERT always; UPDATE if rows changed"]
  done["Return affected-row count<br/>Executor later performs commit(true)"]
  insert --> bi
  update --> bu
  delete --> bd
  bi --> balance
  bu --> balance
  bd --> balance
  balance --> pages
  pages -->|"INSERT / changed UPDATE"| catalog
  catalog --> done
  pages -->|"DELETE"| done
```

- balance() is the mutation entry point, not a cleanup pass that always follows an already-written row.
- Allocation/free-list changes touch in-memory catalog metadata. The diagram records actual call paths and does not assert that every path persists that metadata correctly.

Source references:

- **INSERT plan**: [src/planner.zig:83](../src/planner.zig#L83) — Apply NULL/default and auto-increment handling, validate types and sizes, serialize the row and primary key, then call btree.insert().
- **UPDATE plan**: [src/planner.zig:189](../src/planner.zig#L189) — Materialize changes first. Assignment expressions read the original row. SQL planning rejects primary-key and unique-column assignments.
- **DELETE plan**: [src/planner.zig:270](../src/planner.zig#L270) — Finish reading the selection before deleting keys so structural mutations do not invalidate the scan.
- **BTree.insert(key,row)**: [src/execution/BTree.zig:108](../src/execution/BTree.zig#L108) — search_internal() records the parent path; search the leaf for the insertion slot. An existing key returns DuplicateKey.
- **BTree.update(key,row)**: [src/execution/BTree.zig:147](../src/execution/BTree.zig#L147) — The low-level API also supports a changed key: validate destination, save input bytes, delete old key, insert new row. SQL UPDATE disallows changing the primary key.
- **BTree.delete(key)**: [src/execution/BTree.zig:202](../src/execution/BTree.zig#L202) — Search the path and leaf slot. Missing keys return KeyNotFound at the tree API.
- **balance(leaf_operation)**: [src/execution/BTree.zig:262](../src/execution/BTree.zig#L262) — INSERT and UPDATE attempt the page operation first. Overflow invokes sibling redistribution or a root split. DELETE propagates when a non-root leaf becomes empty.
- **Pager page changes**: [src/storage/PageManager.zig:167](../src/storage/PageManager.zig#L167) — All touched pages enter the shared dirty-page and journaling path. Partial commits may occur inside this work; they are not a separate phase after balancing.
- **Catalog persistence by plan**: [src/catalog/CatalogManager.zig:128](../src/catalog/CatalogManager.zig#L128) — update_table() refreshes table metadata and stages page 0 via update_page(). DeletePlan does not call update_table(); this diagram does not imply an extra catalog-save step for DELETE.
- **Return affected-row count**: [src/database.zig:89](../src/database.zig#L89) — The per-plan return is not the final commit boundary. The executor completes the remaining plans before finishing the write scope.

## 3 · B-tree balancing

Byte capacity and empty pages drive these branches. This implementation does not apply a general half-full occupancy rule.

```mermaid
flowchart TD
  entry["balance(target, request)<br/>Root or non-root? Leaf or internal?"]
  root["Root handling<br/>Apply locally / split / collapse"]
  leaf["Non-root leaf<br/>Try insert / update / remove"]
  internal["Non-root internal node<br/>Apply propagated child changes"]
  persist["Stage touched pages<br/>update_page / alloc_free_page / free"]
  siblings["Load up to 3 sibling pages<br/>Target + nearby pages from parent"]
  repack["Redistribute cells / child entries<br/>Reuse pages; allocate extra; free unused"]
  propagate["Recurse to parent if changes exist<br/>Update divider keys / child references"]
  return["Return to caller<br/>No pending ancestor changes"]
  entry -->|"root"| root
  entry -->|"non-root leaf"| leaf
  entry -->|"non-root internal"| internal
  root --> persist
  leaf -->|"fits / nonempty delete"| persist
  leaf -->|"overflow"| siblings
  internal -->|"zero / overflow"| siblings
  siblings --> repack
  repack -->|"TreeChangeInfo"| propagate
  persist --> return
  leaf -->|"empty leaf freed"| propagate
  internal -->|"fits"| persist
```

- The recurse-to-parent node loops back to balance() conceptually; its recursive edge is omitted here to keep the diagram readable.
- Deleting a partially filled leaf does not trigger textbook borrow/merge balancing. Empty non-root leaves are freed; an empty internal root collapses by copying its right child into the existing root page.

Source references:

- **balance(target, request)**: [src/execution/BTree.zig:262](../src/execution/BTree.zig#L262) — Request is either a leaf operation or propagated TreeChangeInfo containing sibling updates and an optional newly created page.
- **Root handling**: [src/execution/BTree.zig:279](../src/execution/BTree.zig#L279) — Leaf root: insert/update directly or split on overflow; delete may leave an empty root leaf. Internal root: apply child changes if they fit, copy right child into root if empty, or split on overflow. The root page number is preserved.
- **Non-root leaf**: [src/execution/BTree.zig:338](../src/execution/BTree.zig#L338) — If insert/update fits, stage the page and return. A delete on a nonempty leaf stages it without occupancy-based merging. An empty leaf is unlinked/freed and removal propagates.
- **Non-root internal node**: [src/execution/BTree.zig:394](../src/execution/BTree.zig#L394) — calculate_space_after_modifications() computes required bytes. Nonzero content that fits is applied locally; zero or overflow invokes internal sibling redistribution.
- **Stage touched pages**: [src/storage/PageManager.zig:167](../src/storage/PageManager.zig#L167) — These calls can trigger a partial flush before balancing is complete. On root splits, new children are allocated and the original root page is rewritten.
- **Load up to 3 sibling pages**: [src/execution/BTree.zig:445](../src/execution/BTree.zig#L445) — load_siblings() chooses neighboring child slots under the same parent. Leaf cells are collected with the requested insertion/replacement and packed across pages.
- **Redistribute cells / child entries**: [src/execution/BTree.zig:654](../src/execution/BTree.zig#L654) — modify_leaf_node() and modify_internal_node() rebuild sibling contents, adjust links, and emit TreeChangeInfo. Distribution packs cells by available bytes rather than guaranteeing equal occupancy.
- **Recurse to parent if changes exist**: [src/execution/BTree.zig:417](../src/execution/BTree.zig#L417) — Pop the recorded search path and call balance(parent, propagated_changes). At the top, use the root-specific branch. Otherwise return when no further change is needed.
- **Return to caller**: [src/execution/BTree.zig:417](../src/execution/BTree.zig#L417) — The operation has finished staging its pages. The executor may still have more rows or plans to process before final commit.

## 4 · Dirty pages & commits

Partial and full commits share the same write loop. execution_completed only controls the final journal clear.

```mermaid
flowchart TD
  up["update_page(page, value)<br/>Is this page already dirty?"]
  original["Not dirty: read original bytes<br/>Cache hit or database-file read"]
  limit["mark_dirty()<br/>1,000 dirty pages already present?"]
  record["journal.record(original)<br/>Keep first before-image only"]
  cache["Serialize → cache.put()<br/>Newest bytes stay in memory"]
  commit["commit(false) OR commit(true)<br/>Any dirty pages?"]
  journal["Persist pending journal entries<br/>Original pages first, then header"]
  dbwrite["Write dirty pages → DB file<br/>Sort page numbers; clear dirty list"]
  keep["Partial: retain journal<br/>Return to suspended page operation"]
  clear["Full: journal.clear()<br/>Reset entries/header; truncate journal"]
  up -->|"not dirty"| original
  original --> limit
  limit -->|"after mark_dirty returns"| record
  record --> cache
  up -->|"already dirty"| cache
  limit -->|"full → partial"| commit
  commit -->|"dirty > 0"| journal
  journal --> dbwrite
  dbwrite -->|"false"| keep
  dbwrite -->|"true"| clear
  commit -->|"empty + true"| clear
```

- The capacity-triggered commit happens before the newly requested page is added. For update_page(), it also occurs before journal.record() and serialization of that page.
- The journal holds original page images (undo), not a redo log. Persisting its 64-entry buffer alone does not flush dirty database pages.
- The shared file I/O code uses positional writes and truncation without an explicit fsync/sync barrier. The arrows describe code ordering, not a guarantee of power-loss durability.

Source references:

- **update_page(page, value)**: [src/storage/PageManager.zig:167](../src/storage/PageManager.zig#L167) — If already dirty, skip the original-image recording branch and serialize directly into the cache. Repeated updates do not add another dirty-list entry.
- **Not dirty: read original bytes**: [src/storage/PageManager.zig:181](../src/storage/PageManager.zig#L181) — Get the current cached/disk bytes, then mark_dirty(). Journal.record() later deduplicates against both persisted records and pending entries so earlier partial flushes never replace the first original image.
- **mark_dirty()**: [src/storage/PageManager.zig:158](../src/storage/PageManager.zig#L158) — If full, call commit(false) before pushing this page. Then add the current page to the dirty list. Counting is by distinct dirty pages, not rows or SQL statements.
- **journal.record(original)**: [src/storage/Journal.zig:129](../src/storage/Journal.zig#L129) — Skip pages already recorded in journal metadata or pending entries. If 64 unsaved entries are already buffered, persist that buffer before appending the next original.
- **Serialize → cache.put()**: [src/storage/PageManager.zig:192](../src/storage/PageManager.zig#L192) — Dirty pages are protected from cache eviction. BufferPoolManager has capacity 1,024; eviction chooses a non-dirty page. get_page() returns a deserialized copy.
- **commit(false) OR commit(true)**: [src/storage/PageManager.zig:98](../src/storage/PageManager.zig#L98) — commit(false) comes from capacity pressure or a direct pager call. commit(true) comes from the executor after successful write execution.
- **Persist pending journal entries**: [src/storage/Journal.zig:155](../src/storage/Journal.zig#L155) — Journal.persist() writes original images and then metadata describing their database page numbers. If there are no pending entries, persist() returns immediately.
- **Write dirty pages → DB file**: [src/storage/PageManager.zig:112](../src/storage/PageManager.zig#L112) — For each sorted dirty page, write the current cached bytes via positional I/O. After successful writes, clear dirty_pages. The cache remains populated.
- **Partial: retain journal**: [src/storage/PageManager.zig:127](../src/storage/PageManager.zig#L127) — Clearing dirty_pages allows a new batch to accumulate, but the original-image journal spans all batches until the write scope finishes.
- **Full: journal.clear()**: [src/storage/Journal.zig:179](../src/storage/Journal.zig#L179) — A successful full commit ends the undo scope. With no dirty pages, commit(true) still clears the journal through its early-return branch.

## 5 · Rollback & restart

The journal spans partial flushes, allowing rollback to restore the original state of the write scope.

```mermaid
flowchart TD
  error["Write execution error<br/>Caught error / propagated error"]
  startup["Muscle.init() after restart<br/>Open pager → rollback before catalog"]
  undo["pager.rollback()<br/>Read original pages in batches of 16"]
  restore["Write originals back to DB<br/>Journal slot maps to DB page number"]
  truncate["Remove appended pages<br/>Truncate at first_new_alloced_page"]
  reset["Clear dirty list, journal & cache<br/>Avoid reading rolled-back cached bytes"]
  catalog["Build / reload catalog<br/>Then return error or finish startup"]
  error --> undo
  startup --> undo
  undo --> restore
  restore --> truncate
  truncate --> reset
  reset --> catalog
```

- Final commit failures are handled differently: Muscle.execute() currently panics inside its commit(true) catch. Do not interpret this graph as an immediate rollback guarantee for that branch.
- Restart recovery describes the persisted-journal path in the code. Filesystem crash consistency also depends on write ordering/durability, and explicit sync barriers are absent.

Source references:

- **Write execution error**: [src/database.zig:45](../src/database.zig#L45) — Handled execution errors set should_rollback; propagated errors after a write use errdefer. rollback_and_refresh() is the normal in-process recovery entry point.
- **Muscle.init() after restart**: [src/database.zig:21](../src/database.zig#L21) — Journal.init() loads persisted journal metadata. Startup calls pager.rollback() before building the catalog. In-memory pending entries from the previous process no longer exist.
- **pager.rollback()**: [src/storage/PageManager.zig:131](../src/storage/PageManager.zig#L131) — Journal.batch_get_original_pages() combines persisted originals and current pending entries. In-process rollback can use both; restart can only read persisted originals.
- **Write originals back to DB**: [src/storage/Journal.zig:93](../src/storage/Journal.zig#L93) — Journal page i+1 stores the original image; metadata.pages[i] gives the destination database page number. These page numbers are not interchangeable.
- **Remove appended pages**: [src/storage/PageManager.zig:147](../src/storage/PageManager.zig#L147) — New appended pages are tracked by the first appended page number. Reused free pages instead depend on saved original images and allocation metadata.
- **Clear dirty list, journal & cache**: [src/storage/PageManager.zig:152](../src/storage/PageManager.zig#L152) — Clear dirty_pages, journal.clear(), then empty the buffer cache. A failed rollback causes a panic on the handled-error path.
- **Build / reload catalog**: [src/database.zig:149](../src/database.zig#L149) — Startup initializes catalog after rollback. In-process rollback_and_refresh() constructs a fresh catalog from restored pages, deinitializes the old one and replaces it.

## Verification pointers

- `src/testing/page_manager.zig`: rollback after reopening across multiple partial commits; final commit after a partial flush with no dirty pages; mixed persisted/in-memory journal batches; automatic partial flushes and eviction.
- `src/testing/btree-tests.zig`: tree mutation behavior.

These are pointers to existing tests; creating the diagrams does not require running or modifying the database.

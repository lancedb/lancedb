[**@lancedb/lancedb**](../README.md) • **Docs**

***

[@lancedb/lancedb](../globals.md) / Branches

# Class: Branches

Branch manager for a [Table](Table.md).

Unlike tags, `create` and `checkout` return a new [Table](Table.md) handle scoped
to the branch; writes on it do not affect `main`.

## Methods

### checkout()

```ts
checkout(name, version?): Promise<Table>
```

Check out an existing branch and return a handle scoped to it.

With `version` set, the returned handle is pinned to that version of the
branch (a read-only, detached view); otherwise it tracks the branch's
latest and stays writable.

#### Parameters

* **name**: `string`

* **version?**: `number`

#### Returns

`Promise`&lt;[`Table`](Table.md)&gt;

***

### cherryPick()

```ts
cherryPick(fromBranch, dryRun): Promise<CherryPickResult>
```

Cherry-pick a branch onto main.

Set `dryRun` to `true` to preview. A failed cherry-pick resolves
with `status: "failed"` instead of throwing.

#### Parameters

* **fromBranch**: `string`
    Branch to cherry-pick from.

* **dryRun**: `boolean` = `false`
    When true, only preview. Defaults to false.

#### Returns

`Promise`&lt;[`CherryPickResult`](../interfaces/CherryPickResult.md)&gt;

***

### create()

#### create(name, options)

```ts
create(name, options): Promise<Table>
```

Create a branch from a tag and return a handle scoped to it.

On an Embedded table, this rejects if the RTE holds rows that have not been
merged into the base table: the branch would lack them. To branch anyway,
use a tag of a version from before RTE was enabled.

##### Parameters

* **name**: `string`
    Name of the new branch.

* **options**: [`CreateBranchOptions`](../interfaces/CreateBranchOptions.md)
    Named source. `fromTag` keeps the tag's branch and version.

##### Returns

`Promise`&lt;[`Table`](Table.md)&gt;

##### Example

```typescript
const branches = await table.branches();
const branch = await branches.create("exp", { fromTag: "baseline" });
```

#### create(name, fromRef, fromVersion)

```ts
create(
   name,
   fromRef?,
   fromVersion?): Promise<Table>
```

Create a branch and return a handle scoped to it.

On an Embedded table, this rejects if the RTE holds rows that have not been
merged into the base table: the branch would lack them. To branch anyway,
pass a `fromVersion` from before RTE was enabled.

##### Parameters

* **name**: `string`
    Name of the new branch.

* **fromRef?**: `string`
    Source branch to fork from. Defaults to `main`.

* **fromVersion?**: `number`
    A specific version on `fromRef`. Defaults to latest.

##### Returns

`Promise`&lt;[`Table`](Table.md)&gt;

***

### delete()

```ts
delete(name): Promise<void>
```

Delete a branch.

#### Parameters

* **name**: `string`

#### Returns

`Promise`&lt;`void`&gt;

***

### diff()

```ts
diff(fromBranch): Promise<BranchDiff>
```

Compare a branch against main without modifying either branch.

#### Parameters

* **fromBranch**: `string`

#### Returns

`Promise`&lt;[`BranchDiff`](../interfaces/BranchDiff.md)&gt;

***

### list()

```ts
list(): Promise<Record<string, ListedBranchContents>>
```

List all branches, mapping name to branch metadata.

Every entry always carries `createAt` (the branch creation time in Unix
seconds) and `metadata` (a string map), in addition to the fork source.

#### Returns

`Promise`&lt;`Record`&lt;`string`, [`ListedBranchContents`](../interfaces/ListedBranchContents.md)&gt;&gt;

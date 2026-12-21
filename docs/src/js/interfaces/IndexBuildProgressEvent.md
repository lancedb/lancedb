[**@lancedb/lancedb**](../README.md) • **Docs**

***

[@lancedb/lancedb](../globals.md) / IndexBuildProgressEvent

# Interface: IndexBuildProgressEvent

One index build progress event, delivered to the `progress` callback in
[IndexOptions](IndexOptions.md).

## Properties

### completed?

```ts
optional completed: number;
```

Work completed in this stage. Unset when unknown.

***

### event

```ts
event: "complete" | "start" | "progress";
```

`"start"`, `"progress"`, or `"complete"`.

***

### stage

```ts
stage: string;
```

The build stage, such as `"train_ivf"`.

***

### total?

```ts
optional total: number;
```

Total work in this stage. Unset when unknown.

***

### unit?

```ts
optional unit: string;
```

Unit of `completed` and `total`, such as `"iterations"`. Unset when unknown.

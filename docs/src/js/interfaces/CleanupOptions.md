[**@lancedb/lancedb**](../README.md) • **Docs**

***

[@lancedb/lancedb](../globals.md) / CleanupOptions

# Interface: CleanupOptions

Retention for one cleanup run. If omitted, the selected table or branch
policy applies, falling back to the deployment policy.

Pass a plain object to `cleanupAsync` and `explainCleanup`. If your settings
come from a class instance, pass `{ minAgeSeconds: config.minAgeSeconds }`.

## Properties

### minAgeSeconds?

```ts
optional minAgeSeconds: number;
```

Minimum old-version age in seconds. Zero is explicit, not omitted.

[**@lancedb/lancedb**](../README.md) • **Docs**

***

[@lancedb/lancedb](../globals.md) / FullTextSearchOptions

# Interface: FullTextSearchOptions

Options that control the behavior of a full text search

## Properties

### columns?

```ts
optional columns: string | string[];
```

The columns to search

If not specified, all indexed columns will be searched.
For now, only one column can be searched.

When the query is a [FullTextQuery](FullTextQuery.md), the query already names its
column(s), so these columns must match them (in the same order for a
[MultiMatchQuery](../classes/MultiMatchQuery.md)); otherwise a "Conflicting columns" error is
thrown. Omit this option to search the query's own columns.

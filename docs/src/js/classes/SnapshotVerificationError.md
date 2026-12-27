[**@lancedb/lancedb**](../README.md) • **Docs**

***

[@lancedb/lancedb](../globals.md) / SnapshotVerificationError

# Class: SnapshotVerificationError

A read could not be confirmed to come from the snapshot it was planned for.

Either the table or branch was dropped and created again, possibly at the same
version number, or it is now stored at a different location, or the snapshot
that the read reached could not be compared, for example because the server did
not report it. None of the rows or bytes that the read reached are returned.

If a namespace runs the queries, this is also thrown if the version disappears
or changes after the namespace has answered. If the version was already cleaned
up before the request, the namespace usually fails first, and its own not-found
error is thrown instead. If a branch was deleted and recreated, the read throws
another error. In every case the read is refused and no rows are returned.

Building a permutation through a server also throws this if the server counts
another number of rows than it then returns, as can happen with a filter that
uses `now()` or `random()`. Use a filter that always selects the same rows.

This is also a [NotSupportedError](NotSupportedError.md), which blob reads threw before this
type existed.

## Extends

- [`NotSupportedError`](NotSupportedError.md)

## Constructors

### new SnapshotVerificationError()

```ts
new SnapshotVerificationError(message, options?): SnapshotVerificationError
```

#### Parameters

* **message**: `string`

* **options?**: [`LanceErrorOptions`](../interfaces/LanceErrorOptions.md)

#### Returns

[`SnapshotVerificationError`](SnapshotVerificationError.md)

#### Inherited from

[`NotSupportedError`](NotSupportedError.md).[`constructor`](NotSupportedError.md#constructors)

## Properties

### cause?

```ts
optional cause: unknown;
```

#### Inherited from

[`NotSupportedError`](NotSupportedError.md).[`cause`](NotSupportedError.md#cause)

***

### code

```ts
readonly code: string;
```

#### Inherited from

[`NotSupportedError`](NotSupportedError.md).[`code`](NotSupportedError.md#code)

***

### columnName?

```ts
readonly optional columnName: string;
```

#### Inherited from

[`NotSupportedError`](NotSupportedError.md).[`columnName`](NotSupportedError.md#columnname)

***

### connectFailures?

```ts
readonly optional connectFailures: number;
```

#### Inherited from

[`NotSupportedError`](NotSupportedError.md).[`connectFailures`](NotSupportedError.md#connectfailures)

***

### databaseName?

```ts
readonly optional databaseName: string;
```

#### Inherited from

[`NotSupportedError`](NotSupportedError.md).[`databaseName`](NotSupportedError.md#databasename)

***

### errorCode?

```ts
readonly optional errorCode: string;
```

#### Inherited from

[`NotSupportedError`](NotSupportedError.md).[`errorCode`](NotSupportedError.md#errorcode)

***

### functionName?

```ts
readonly optional functionName: string;
```

#### Inherited from

[`NotSupportedError`](NotSupportedError.md).[`functionName`](NotSupportedError.md#functionname)

***

### grpcCode?

```ts
readonly optional grpcCode: number;
```

#### Inherited from

[`NotSupportedError`](NotSupportedError.md).[`grpcCode`](NotSupportedError.md#grpccode)

***

### indexName?

```ts
readonly optional indexName: string;
```

#### Inherited from

[`NotSupportedError`](NotSupportedError.md).[`indexName`](NotSupportedError.md#indexname)

***

### jobId?

```ts
readonly optional jobId: string;
```

#### Inherited from

[`NotSupportedError`](NotSupportedError.md).[`jobId`](NotSupportedError.md#jobid)

***

### jobRequestId?

```ts
readonly optional jobRequestId: string;
```

#### Inherited from

[`NotSupportedError`](NotSupportedError.md).[`jobRequestId`](NotSupportedError.md#jobrequestid)

***

### maxConnectFailures?

```ts
readonly optional maxConnectFailures: number;
```

#### Inherited from

[`NotSupportedError`](NotSupportedError.md).[`maxConnectFailures`](NotSupportedError.md#maxconnectfailures)

***

### maxReadFailures?

```ts
readonly optional maxReadFailures: number;
```

#### Inherited from

[`NotSupportedError`](NotSupportedError.md).[`maxReadFailures`](NotSupportedError.md#maxreadfailures)

***

### maxRequestFailures?

```ts
readonly optional maxRequestFailures: number;
```

#### Inherited from

[`NotSupportedError`](NotSupportedError.md).[`maxRequestFailures`](NotSupportedError.md#maxrequestfailures)

***

### message

```ts
message: string;
```

#### Inherited from

[`NotSupportedError`](NotSupportedError.md).[`message`](NotSupportedError.md#message)

***

### name

```ts
name: string;
```

#### Inherited from

[`NotSupportedError`](NotSupportedError.md).[`name`](NotSupportedError.md#name)

***

### namespacePath?

```ts
readonly optional namespacePath: string[];
```

#### Inherited from

[`NotSupportedError`](NotSupportedError.md).[`namespacePath`](NotSupportedError.md#namespacepath)

***

### path?

```ts
readonly optional path: string;
```

#### Inherited from

[`NotSupportedError`](NotSupportedError.md).[`path`](NotSupportedError.md#path)

***

### phase?

```ts
readonly optional phase: string;
```

#### Inherited from

[`NotSupportedError`](NotSupportedError.md).[`phase`](NotSupportedError.md#phase)

***

### readFailures?

```ts
readonly optional readFailures: number;
```

#### Inherited from

[`NotSupportedError`](NotSupportedError.md).[`readFailures`](NotSupportedError.md#readfailures)

***

### requestFailures?

```ts
readonly optional requestFailures: number;
```

#### Inherited from

[`NotSupportedError`](NotSupportedError.md).[`requestFailures`](NotSupportedError.md#requestfailures)

***

### requestId?

```ts
readonly optional requestId: string;
```

#### Inherited from

[`NotSupportedError`](NotSupportedError.md).[`requestId`](NotSupportedError.md#requestid)

***

### resourceKind?

```ts
readonly optional resourceKind: string;
```

#### Inherited from

[`NotSupportedError`](NotSupportedError.md).[`resourceKind`](NotSupportedError.md#resourcekind)

***

### resourceName?

```ts
readonly optional resourceName: string;
```

#### Inherited from

[`NotSupportedError`](NotSupportedError.md).[`resourceName`](NotSupportedError.md#resourcename)

***

### retryable?

```ts
readonly optional retryable: boolean;
```

#### Inherited from

[`NotSupportedError`](NotSupportedError.md).[`retryable`](NotSupportedError.md#retryable)

***

### sqlJobId?

```ts
readonly optional sqlJobId: string;
```

#### Inherited from

[`NotSupportedError`](NotSupportedError.md).[`sqlJobId`](NotSupportedError.md#sqljobid)

***

### stack?

```ts
optional stack: string;
```

#### Inherited from

[`NotSupportedError`](NotSupportedError.md).[`stack`](NotSupportedError.md#stack)

***

### statusCode?

```ts
readonly optional statusCode: number;
```

#### Inherited from

[`NotSupportedError`](NotSupportedError.md).[`statusCode`](NotSupportedError.md#statuscode)

***

### tableName?

```ts
readonly optional tableName: string;
```

#### Inherited from

[`NotSupportedError`](NotSupportedError.md).[`tableName`](NotSupportedError.md#tablename)

***

### code

```ts
readonly static code: "SnapshotVerification" = "SnapshotVerification";
```

#### Overrides

[`NotSupportedError`](NotSupportedError.md).[`code`](NotSupportedError.md#code-1)

***

### prepareStackTrace()?

```ts
static optional prepareStackTrace: (err, stackTraces) => any;
```

Optional override for formatting stack traces

#### Parameters

* **err**: `Error`

* **stackTraces**: `CallSite`[]

#### Returns

`any`

#### See

https://v8.dev/docs/stack-trace-api#customizing-stack-traces

#### Inherited from

[`NotSupportedError`](NotSupportedError.md).[`prepareStackTrace`](NotSupportedError.md#preparestacktrace)

***

### stackTraceLimit

```ts
static stackTraceLimit: number;
```

#### Inherited from

[`NotSupportedError`](NotSupportedError.md).[`stackTraceLimit`](NotSupportedError.md#stacktracelimit)

## Methods

### captureStackTrace()

```ts
static captureStackTrace(targetObject, constructorOpt?): void
```

Create .stack property on a target object

#### Parameters

* **targetObject**: `object`

* **constructorOpt?**: `Function`

#### Returns

`void`

#### Inherited from

[`NotSupportedError`](NotSupportedError.md).[`captureStackTrace`](NotSupportedError.md#capturestacktrace)

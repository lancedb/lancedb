[**@lancedb/lancedb**](../README.md) • **Docs**

***

[@lancedb/lancedb](../globals.md) / OAuthHeaderProvider

# Class: OAuthHeaderProvider

Example implementation: OAuth token provider with automatic refresh.

This is an example implementation showing how to manage OAuth tokens
with automatic refresh when they expire.

## Example

```typescript
async function fetchToken(): Promise<TokenResponse> {
  const response = await fetch("https://oauth.example.com/token", {
    method: "POST",
    body: JSON.stringify({
      grant_type: "client_credentials",
      client_id: "your-client-id",
      client_secret: "your-client-secret"
    }),
    headers: { "Content-Type": "application/json" }
  });
  const data = await response.json();
  return {
    accessToken: data.access_token,
    expiresIn: data.expires_in
  };
}

// The token is fetched before the first request and again before it expires.
const provider = new OAuthHeaderProvider(fetchToken);
const db = await connect("db://my-database", options, provider);
```

## Extends

- [`HeaderProvider`](HeaderProvider.md)

## Constructors

### new OAuthHeaderProvider()

```ts
new OAuthHeaderProvider(tokenFetcher, refreshBufferSeconds): OAuthHeaderProvider
```

Initialize the OAuth provider.

#### Parameters

* **tokenFetcher**
    Function to fetch new tokens. Should return object with 'accessToken' and optionally 'expiresIn'.

* **refreshBufferSeconds**: `number` = `300`
    How many seconds before expiry to refresh
    the token. Must be finite and non-negative. Defaults to 300 (5 minutes).

#### Returns

[`OAuthHeaderProvider`](OAuthHeaderProvider.md)

#### Throws

`TypeError` if `tokenFetcher` is not a function.

#### Throws

`RangeError` if `refreshBufferSeconds` is not a finite, non-negative number.

#### Overrides

[`HeaderProvider`](HeaderProvider.md).[`constructor`](HeaderProvider.md#constructors)

## Methods

### getHeaders()

```ts
getHeaders(): Record<string, string>
```

Get OAuth headers for the current token.

This method is synchronous, so it does not fetch or refresh the token.
Connections refresh the token when needed before they call it. Call
[refreshToken](OAuthHeaderProvider.md#refreshtoken) first when you call this method yourself.

#### Returns

`Record`&lt;`string`, `string`&gt;

Headers with Bearer token authorization.

#### Throws

If no token has been fetched yet.

#### Overrides

[`HeaderProvider`](HeaderProvider.md).[`getHeaders`](HeaderProvider.md#getheaders)

***

### refreshToken()

```ts
refreshToken(): Promise<void>
```

Manually refresh the token, even if it has not expired.
Connections do this when needed. Call it before you call getHeaders() yourself.

#### Returns

`Promise`&lt;`void`&gt;

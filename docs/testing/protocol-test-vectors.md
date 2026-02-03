# Protocol Test Vectors

## Sources

1. **Franz-go** - https://github.com/twmb/franz-go
2. **Redpanda** - https://github.com/redpanda-data/redpanda

## Test Vector Format

```typescript
export const VECTOR = {
  bytes: '0000002a...',  // Hex encoded
  decoded: { ... },
  expectedResponse: { ... }
}
```

## Usage

```typescript
import { PRODUCE_REQUEST_V7 } from './vectors/produce-v7'

it('parses produce request', () => {
  const parsed = parseRequest(Buffer.from(PRODUCE_REQUEST_V7.bytes, 'hex'))
  expect(parsed).toEqual(PRODUCE_REQUEST_V7.decoded)
})
```

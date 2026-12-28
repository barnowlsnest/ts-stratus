# ts-stratus

TypeScript client for [barnowlsnest/stratus](https://github.com/barnowlsnest/stratus)

## Requirements

Node.js 24.21 or newer (pinned to 24 in `.nvmrc`).

```bash
nvm use
npm install
```

To use it from another project, install it from git. `prepare` builds `dist/` during the install,
and the package ships `dist/` and the `.proto` the client reads at runtime. Pin a commit so the
client cannot change underneath you:

```bash
npm install github:barnowlsnest/ts-stratus#<commit>
```

The package is `private`, so it is not published to npm. When a bundler is involved, leave it
external so the `.proto` path resolves (`serverExternalPackages` in Next.js).

## Scripts

| Script  | What it does  |
| --- | --- |
| `npm test` | Runs `*.test.ts` files with Node's built-in test runner |
| `npm run test:watch` | Test runner in watch mode |
| `npm run typecheck` | `tsc --noEmit` — the only thing that checks types |
| `npm run build` | Emits JavaScript + declarations to `dist/` |
| `npm run lint` / `npm run lint:fix` | Type-aware ESLint |
| `npm run proto:sync` | Re-downloads the stratus `.proto` from GitHub |

## Conventions

Because Node executes the TypeScript source as-is, two rules apply:

- **Relative imports must include the `.ts` extension** (`import { greet } from "./greet.ts"`).
  `tsc` rewrites these to `.js` on build via `rewriteRelativeImportExtensions`.
- **Only erasable syntax is allowed.** `enum`, `namespace`, and constructor
  parameter properties are rejected by `erasableSyntaxOnly`, since Node strips
  types without transforming code. Use `const` objects and unions instead.

Type errors do not stop Node from running `.ts` files — Node ignores types
entirely. Run `npm run typecheck` (or rely on the editor and CI) to catch them.

## Stratus gRPC client

`src/index.ts` is the package entry point. It re-exports the public client for
the [stratus](https://github.com/barnowlsnest/stratus) `StreamService`. The
address defaults to `localhost:8000` and can be overridden with `STRATUS_ADDR`.

```ts
import { createStratusClient } from "ts-stratus";

const client = createStratusClient({ address: "localhost:8000" });

try {
  const info = await client.getStreamInfo({ deadlineMs: 5_000 });

  await client.add([{ dedupKey: 1n, rawData: new TextEncoder().encode("hi") }]);

  // Server-streaming; `break` cancels the RPC.
  for await (const record of client.readOffset(info.range.start, 10n, {
    serverTimeoutMs: 5_000,
  })) {
    console.log(record.id, Buffer.from(record.rawData).toString());
  }
} finally {
  client.close();
}
```

### Topics

A topic is a separate stream on the same server, with its own records, IDs (from 1), dedup keys and
cache. Every method takes a `topic` in its options; left out or empty, it is the default stream:

```ts
const orders = { topic: "orders" };

await client.add([{ dedupKey: 1n, rawData: new TextEncoder().encode("hi") }], orders);
const { range } = await client.getStreamInfo(orders);
const records = await client.readRange(range.start, range.end, orders);
```

- The first `add` to a topic creates it. Every other method fails with `NOT_FOUND` on a topic that
  does not exist.
- A name is at most 127 bytes; a longer one is `INVALID_ARGUMENT`.
- The server caps the number of named topics (`max_topics`, default 64). An `add` that would create
  one more fails with `RESOURCE_EXHAUSTED`.
- Topics need stratus v1.11.0 or newer. An older server would run the call on its default stream, so
  the client sends one extra `GetStreamInfo` before its first call with a topic, and rejects the call
  without sending it if the server has no topics.

### Finding records by time

`findByTime(start, options)` returns the records written from `start` to `end`, both included, in ID
order, one page per call. Without `end` it returns every record since `start`. While `nextToken` is
set, pass it as `token` with the same `start`, `end` and `topic` to get the next page:

```ts
const start = new Date("2026-01-02T09:00:00Z");
const end = new Date("2026-01-02T10:00:00Z");
let page = await client.findByTime(start, { end });

for (;;) {
  for (const record of page.records) {
    console.log(record.id, record.writtenAt, record.rawData);
  }
  if (page.nextToken === undefined) break;
  page = await client.findByTime(start, { end, token: page.nextToken });
}
```

- The time is the server's, taken when it writes the record, not one the client supplies. The records
  of one `add` share it, and it never goes back within a topic.
- The server stores nanoseconds and a `Date` holds milliseconds. A record has both: `writtenAt` is a
  `Date`, rounded down, and `writtenAtNs` is the exact time as a `bigint` of nanoseconds since the
  Unix epoch. `start` and `end` take either form. Use `writtenAtNs` to end a search at a record:
  its `writtenAt` can be earlier than the record itself, which would leave it out.
- No records in the range is an empty page, not an error, and the call does not wait for new ones.
  Records added after the first page are not returned.
- `OUT_OF_RANGE` means the record the next page starts from was deleted; search again from the start.
- Records from before the server stored write times are never returned.
- Needs stratus v1.14.0 or newer; an older server fails with `UNIMPLEMENTED`.

### Consumer groups

A consumer group is a name under which one or more consumers read a topic together. The server gives
each record to one of them and stores what they acknowledged, so the group continues where it was
after a restart. `readGroup` joins the group, creating it if there is none, and yields the records in
batches, as the server sends them:

```ts
const options = { topic: "orders", maxUnacked: 32, ackTimeoutMs: 30_000 };

for await (const records of client.readGroup("workers", options)) {
  for (const record of records) {
    console.log(record.id, record.rawData);
  }
  await client.ackGroup("workers", records.map(({ id }) => id), { topic: "orders" });
}
```

| Method | What it does |
| --- | --- |
| `readGroup(group, { maxUnacked, ackTimeoutMs, startId })` | Joins the group and yields batches of records until the loop ends |
| `ackGroup(group, ids)` | Marks records as processed; resolves once that is stored |
| `nackGroup(group, ids, { delayMs })` | Gives records back, to be delivered again, after a delay of up to 24h if set |
| `listGroups()` | Position, lag, held, delayed and acked-ahead records, members and removed records of each group |
| `setGroupPosition(group, nextId)` | Chooses the next record the group gets |
| `deleteGroup(group)` | Deletes the group |
| `listTopics()` | The names of all topics; the default one is `""` |

All but `listTopics` take a `topic`; a group belongs to one topic.

- `maxUnacked` is the most records this consumer holds at once. `ackTimeoutMs` is how long it may hold
  one, counted from when the server hands it out, so it includes the wait behind records received with
  it. After that the read fails with `ABORTED`. The client does not join again by itself.
- Leaving the loop with `break` leaves the group. Records it had not acknowledged, on a `break` or an
  error, go to other consumers.
- Delivery is at least once, so processing a record twice must do no harm. Order is kept only with one
  consumer, and only while no record is delivered again.
- `startId` is where a new group starts, the topic's first record when left out. It is ignored for a
  group that exists.
- `setGroupPosition` and `deleteGroup` fail with `FAILED_PRECONDITION` while the group has consumers.
- These methods need stratus v1.15.0 or newer; an older server fails with `UNIMPLEMENTED`.

The [stratus README](https://github.com/barnowlsnest/stratus#consumer-groups) covers the limits and how
records are shared.

### Server behavior to expect

The client passes these through from the server unchanged:

- `deleteUpTo(n)` removes the records before `n`. Record `n` stays and becomes the first one, so it
  cannot empty a stream. An `n` outside the stream's range is `OUT_OF_RANGE`.
- `readOffset(start, max)` yields nothing for a `max` of `1`, and yields `max - 1` records when it
  catches up with the tail. To get exactly `n` while tailing, ask for `n + 1` and `break` after `n`.
- `add` rejects a record of 4 MiB or more, from gRPC's default receive limit on the server.
- `readRange(start, end)` rejects a `start` or `end` of `0`, and a range that still holds more than
  `getStreamInfo().maxRangeRecords` records (default 128) once trimmed to the stream, with
  `INVALID_ARGUMENT`. Nothing is read; split a longer range into several calls.

### Authentication and TLS

Auth and TLS are both opt-in on the stratus server, on any host. When it is
configured with `AUTH_TOKEN` it rejects every call — streaming ones included —
with `UNAUTHENTICATED` unless it carries `authorization: Bearer <token>`; with
`AUTH_TOKEN` unset it accepts every call (and ignores a token if you send one).
It serves TLS only when given `TLS_CERT_FILE` and `TLS_KEY_FILE`, and otherwise
serves plaintext. It logs a warning for each one that is off. So `token` and
`tls` have to match how that particular server is deployed. Pass the same value
the server has in `AUTH_TOKEN`:

```ts
const client = createStratusClient({
  address: "stratus.example:8000",
  token: process.env.STRATUS_AUTH_TOKEN, // the default when `token` is omitted
  tls: { caFile: "ca.pem" },             // or `tls: true` for the system roots
});
```

| Option        | Default                  | Meaning                                                              |
| ------------- | ------------------------ | -------------------------------------------------------------------- |
| `token`       | `STRATUS_AUTH_TOKEN` env | bearer token; an empty string sends no header                        |
| `tls`         | off                      | `true` or `{ caFile }`; without it the channel is plaintext          |
| `credentials` | plaintext                | custom channel credentials; cannot be combined with `tls` (unless `false`) |

Without `tls` the token travels in plaintext. That is fine against a server on
loopback, on a private container network whose port is published on `127.0.0.1`
only, or behind a gateway or mesh that already terminates TLS. Pass `tls` when
the stratus server itself serves TLS. The upstream `compose.yaml` stack is for
local/demo runs: it serves unauthenticated plaintext on `127.0.0.1:8000`, so the
default `createStratusClient()` connects to it as-is.

### uint64 and bigint

Every ID, dedup key and count in the schema is a proto `uint64`, which overflows
JavaScript's `Number` above 2^53. The client takes these off the wire as strings
and hands them to you as `bigint`, so comparisons and arithmetic need `1n`-style
literals. Methods accept either a `bigint` or a `number`, and reject a `number`
that is not a safe integer rather than silently losing precision.

### Where the schema comes from

The server does not register gRPC reflection, so the schema cannot be discovered
at runtime — `proto/stratus/v1/stratus.proto` is vendored instead. `npm run
proto:sync` re-downloads it from GitHub, pinned to a commit SHA rather than a
branch so upstream pushes cannot change the schema underneath the hand-written
types in `src/stratus/types.ts`. Bump `REF` in `scripts/sync-proto.mjs` to move
to a newer schema, and re-check those types when you do.

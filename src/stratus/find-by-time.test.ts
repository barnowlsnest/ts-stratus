import assert from "node:assert/strict";
import { join } from "node:path";
import { after, before, beforeEach, test } from "node:test";

import * as grpc from "@grpc/grpc-js";
import * as protoLoader from "@grpc/proto-loader";

import { createStratusClient } from "./client.ts";
import type { StratusClient } from "./client.ts";
import { decodeTimestamp } from "./codec.ts";
import type { WireTimestamp } from "./codec.ts";
import type { FindByTimeOptions, Time, TimedRecord } from "./types.ts";

const PROTO_PATH = join(import.meta.dirname, "..", "..", "proto", "stratus", "v1", "stratus.proto");
const DEADLINE = { deadlineMs: 2_000 };
const PAGE_SIZE = 2;

interface FakeRequest {
    start: WireTimestamp | null;
    end: WireTimestamp | null;
    token: string;
    topic: string;
}

type Unary = (call: grpc.ServerUnaryCall<FakeRequest, unknown>, callback: grpc.sendUnaryData<unknown>) => void;

// Records 2 and 3 share a write time, as the records of one Add do.
const BASE_NS = 1_767_344_400_000_000_000n; // 2026-01-02T09:00:00Z
const stored = [
    { id: "1", writtenAtNs: BASE_NS },
    { id: "2", writtenAtNs: BASE_NS + 1_000_000_005n },
    { id: "3", writtenAtNs: BASE_NS + 1_000_000_005n },
    { id: "4", writtenAtNs: BASE_NS + 2_000_000_000n },
];

const received: FakeRequest[] = [];
let server: grpc.Server;
let client: StratusClient;

// Mirrors the stratus server: both ends are included, an unset end has no
// limit, and the token says where the next page starts.
const findByTime: Unary = (call, callback) => {
    const { start, end, token } = call.request;
    received.push(call.request);

    if (start === null) {
        callback({ code: grpc.status.INVALID_ARGUMENT, details: "start must be set to a valid time" });
        return;
    }

    const startNs = decodeTimestamp(start);
    const endNs = end === null ? undefined : decodeTimestamp(end);
    const matching = stored.filter(
        ({ writtenAtNs }) => writtenAtNs >= startNs && (endNs === undefined || writtenAtNs <= endNs),
    );
    const from = token === "" ? 0 : Number(token);
    const next = from + PAGE_SIZE;

    callback(null, {
        records: matching.slice(from, next).map(({ id, writtenAtNs }) => ({
            id,
            writtenAt: {
                seconds: (writtenAtNs / 1_000_000_000n).toString(),
                nanos: Number(writtenAtNs % 1_000_000_000n),
            },
            rawData: Buffer.from(`record ${id}`),
        })),
        nextToken: next < matching.length ? String(next) : "",
    });
};

before(async () => {
    const definition = protoLoader.loadSync(PROTO_PATH, { longs: String, defaults: true });
    const descriptor = grpc.loadPackageDefinition(definition);
    const stratus = descriptor.stratus as grpc.GrpcObject;
    const v1 = stratus.v1 as grpc.GrpcObject;
    const service = (v1.StreamService as grpc.ServiceClientConstructor).service;

    server = new grpc.Server();
    server.addService(service, { FindByTime: findByTime });

    const port = await new Promise<number>((resolve, reject) => {
        server.bindAsync("127.0.0.1:0", grpc.ServerCredentials.createInsecure(), (error, bound) => {
            if (error) {
                reject(error);
                return;
            }

            resolve(bound);
        });
    });

    client = createStratusClient({ address: `127.0.0.1:${String(port)}`, token: "" });
});

beforeEach(() => {
    received.length = 0;
});

after(() => {
    client.close();
    server.forceShutdown();
});

async function findAll(start: Time, options: FindByTimeOptions = {}): Promise<TimedRecord[]> {
    const records: TimedRecord[] = [];
    let token: string | undefined;

    do {
        const page = await client.findByTime(start, { ...DEADLINE, ...options, ...(token === undefined ? {} : { token }) });
        records.push(...page.records);
        token = page.nextToken;
    } while (token !== undefined);

    return records;
}

test("findByTime returns a record with its payload and exact write time", async () => {
    const page = await client.findByTime(BASE_NS + 1n, { ...DEADLINE, end: BASE_NS + 1_000_000_005n });
    const [first] = page.records;

    assert.ok(first);
    assert.equal(first.id, 2n);
    assert.equal(Buffer.from(first.rawData).toString(), "record 2");
    assert.deepEqual(first.writtenAt, new Date("2026-01-02T09:00:01.000Z"));
    assert.equal(first.writtenAtNs, BASE_NS + 1_000_000_005n);
    assert.equal(page.nextToken, undefined);
});

test("findByTime pages through every record once with the same range", async () => {
    const records = await findAll(new Date("2026-01-02T09:00:00Z"));

    assert.deepEqual(records.map(({ id }) => id), [1n, 2n, 3n, 4n]);
    assert.deepEqual(received.map(({ token }) => token), ["", "2"]);
    assert.deepEqual(received.map(({ end }) => end), [null, null]);
});

test("a time after the last record is an empty page", async () => {
    assert.deepEqual(await client.findByTime(new Date("2026-01-02T10:00:00Z"), DEADLINE), {
        records: [],
        nextToken: undefined,
    });
});

test("a Date end leaves out records later in its millisecond, writtenAtNs does not", async () => {
    const start = new Date("2026-01-02T09:00:00Z");
    const [, second] = await findAll(start);
    assert.ok(second);

    const byDate = await findAll(start, { end: second.writtenAt });
    const byNanoseconds = await findAll(start, { end: second.writtenAtNs });

    assert.deepEqual(byDate.map(({ id }) => id), [1n]);
    assert.deepEqual(byNanoseconds.map(({ id }) => id), [1n, 2n, 3n]);
});

test("findByTime sends nothing for an invalid time", async () => {
    await assert.rejects(client.findByTime(new Date(NaN), DEADLINE), /start must be a valid Date/);
    await assert.rejects(client.findByTime(BASE_NS, { ...DEADLINE, end: new Date(0) }), /end must not be the Unix epoch/);
    assert.equal(received.length, 0);
});

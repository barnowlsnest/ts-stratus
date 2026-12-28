import assert from "node:assert/strict";
import { join } from "node:path";
import { after, afterEach, before, beforeEach, test } from "node:test";

import * as grpc from "@grpc/grpc-js";
import * as protoLoader from "@grpc/proto-loader";

import { createStratusClient } from "./client.ts";
import type { StratusClient } from "./client.ts";
import type { CallOptions, OutputRecord } from "./types.ts";

const PROTO_PATH = join(import.meta.dirname, "..", "..", "proto", "stratus", "v1", "stratus.proto");
const DEADLINE = { deadlineMs: 2_000 };

interface FakeRequest {
    topic: string;
    records: { rawData: Uint8Array }[];
}

interface FakeRecord {
    id: string;
    rawData: Uint8Array;
}

type Unary = (call: grpc.ServerUnaryCall<FakeRequest, unknown>, callback: grpc.sendUnaryData<unknown>) => void;
type ServerStreaming = (call: grpc.ServerWritableStream<FakeRequest, unknown>) => void;

// Mirrors the stratus server: each topic is its own stream with IDs from 1, the
// first Add creates it, and every other RPC on an unknown topic is NOT_FOUND.
const streams = new Map<string, FakeRecord[]>();
const receivedTopics: string[] = [];
let supportProbes = 0;
// A server from before topics: it does not know the field and serves its one stream.
let legacy = false;

const nameTooLong = { code: grpc.status.INVALID_ARGUMENT, details: "topic name is longer than 127 bytes" };
const notFound = { code: grpc.status.NOT_FOUND, details: "topic not found" };

let server: grpc.Server;
let address: string;
let client: StratusClient;

function onTopic(respond: (records: FakeRecord[]) => unknown): Unary {
    return (call, callback) => {
        if (Buffer.byteLength(call.request.topic) > 127) {
            supportProbes += 1;

            if (!legacy) {
                callback(nameTooLong);
                return;
            }
        }

        receivedTopics.push(call.request.topic);
        const records = streams.get(legacy ? "" : call.request.topic);

        if (records === undefined) {
            callback(notFound);
            return;
        }

        callback(null, respond(records));
    };
}

function rangeOf(records: FakeRecord[]): { start: string; end: string } {
    return { start: records.at(0)?.id ?? "0", end: records.at(-1)?.id ?? "0" };
}

before(async () => {
    const definition = protoLoader.loadSync(PROTO_PATH, { longs: String, defaults: true });
    const descriptor = grpc.loadPackageDefinition(definition);
    const stratus = descriptor.stratus as grpc.GrpcObject;
    const v1 = stratus.v1 as grpc.GrpcObject;
    const service = (v1.StreamService as grpc.ServiceClientConstructor).service;

    const add: Unary = (call, callback) => {
        const { topic, records } = call.request;
        receivedTopics.push(topic);
        const stream = streams.get(topic) ?? [];
        const added = records.map(({ rawData }, index) => ({ id: String(stream.length + index + 1), rawData }));
        stream.push(...added);
        streams.set(topic, stream);
        callback(null, { addedRecords: rangeOf(added), streamRecords: rangeOf(stream), duplicateRecords: "0" });
    };

    const readOffset: ServerStreaming = (call) => {
        receivedTopics.push(call.request.topic);
        const records = streams.get(call.request.topic);

        if (records === undefined) {
            call.emit("error", notFound);
            return;
        }

        call.write({ records });
        call.end();
    };

    server = new grpc.Server();
    server.addService(service, {
        Add: add,
        ReadOffset: readOffset,
        ReadGroup: readOffset,
        AckGroup: onTopic(() => ({})),
        NackGroup: onTopic(() => ({})),
        ListGroups: onTopic(() => ({ groups: [] })),
        SetGroupPosition: onTopic(() => ({})),
        DeleteGroup: onTopic(() => ({})),
        FindByTime: onTopic(() => ({ records: [] })),
        ReadRange: onTopic((records) => ({ records })),
        Delete: onTopic((records) => ({ deletedRecords: rangeOf(records), streamRecords: rangeOf([]) })),
        GetStreamInfo: onTopic((records) => ({ info: { range: rangeOf(records) } })),
        ReconcileCache: onTopic((records) => ({ range: rangeOf(records) })),
    });

    const port = await new Promise<number>((resolve, reject) => {
        server.bindAsync("127.0.0.1:0", grpc.ServerCredentials.createInsecure(), (error, bound) => {
            if (error) {
                reject(error);
                return;
            }

            resolve(bound);
        });
    });

    address = `127.0.0.1:${String(port)}`;
});

beforeEach(() => {
    client = createStratusClient({ address, token: "" });
    supportProbes = 0;
    legacy = false;
    streams.clear();
    streams.set("", []);
    receivedTopics.length = 0;
});

afterEach(() => {
    client.close();
});

after(() => {
    server.forceShutdown();
});

function record(text: string): { dedupKey: bigint; rawData: Uint8Array } {
    return { dedupKey: 1n, rawData: new TextEncoder().encode(text) };
}

function texts(records: OutputRecord[]): [bigint, string][] {
    return records.map(({ id, rawData }) => [id, Buffer.from(rawData).toString()]);
}

async function tail(options: CallOptions): Promise<OutputRecord[]> {
    const records: OutputRecord[] = [];
    for await (const item of client.readOffset(1n, 10n, options)) {
        records.push(item);
    }

    return records;
}

async function readGroup(options: CallOptions): Promise<OutputRecord[]> {
    const records: OutputRecord[] = [];
    for await (const batch of client.readGroup("workers", { ...options, maxUnacked: 1n, ackTimeoutMs: 1_000 })) {
        records.push(...batch);
    }

    return records;
}

const calls: { name: string; call: (options: CallOptions) => Promise<unknown> }[] = [
    { name: "getStreamInfo", call: (options) => client.getStreamInfo(options) },
    { name: "reconcileCache", call: (options) => client.reconcileCache(options) },
    { name: "add", call: (options) => client.add([record("x")], options) },
    { name: "readRange", call: (options) => client.readRange(1n, 1n, options) },
    { name: "findByTime", call: (options) => client.findByTime(1n, options) },
    { name: "readOffset", call: tail },
    { name: "deleteUpTo", call: (options) => client.deleteUpTo(1n, options) },
    { name: "readGroup", call: readGroup },
    { name: "ackGroup", call: (options) => client.ackGroup("workers", [1n], options) },
    { name: "nackGroup", call: (options) => client.nackGroup("workers", [1n], options) },
    { name: "listGroups", call: (options) => client.listGroups(options) },
    { name: "setGroupPosition", call: (options) => client.setGroupPosition("workers", 1n, options) },
    { name: "deleteGroup", call: (options) => client.deleteGroup("workers", options) },
];

for (const { name, call } of calls) {
    test(`${name} sends its topic, and the default one when left out`, async () => {
        streams.set("orders", []);

        await call({ ...DEADLINE, topic: "orders" });
        await call({ ...DEADLINE, topic: "" });
        await call(DEADLINE);

        assert.deepEqual(receivedTopics, ["orders", "", ""]);
    });

    test(`${name} with a topic is refused, not sent, on a server without topics`, async () => {
        legacy = true;

        await assert.rejects(call({ ...DEADLINE, topic: "orders" }), /does not support topics/);
        assert.equal(receivedTopics.includes("orders"), false);
        await call({ ...DEADLINE, topic: "" });
        await call(DEADLINE);
        assert.deepEqual(receivedTopics.slice(-2), ["", ""]);
    });

    if (name !== "add") {
        test(`${name} on an unknown topic rejects with NOT_FOUND`, async () => {
            await assert.rejects(call({ ...DEADLINE, topic: "missing" }), { code: grpc.status.NOT_FOUND });
        });
    }
}

test("records round trip within their own topic", async () => {
    const orders = { ...DEADLINE, topic: "orders" };

    await client.add([record("default")], DEADLINE);
    const added = await client.add([record("order")], orders);

    assert.deepEqual(added.addedRecords, { start: 1n, end: 1n });
    assert.deepEqual(texts(await client.readRange(1n, 1n, orders)), [[1n, "order"]]);
    assert.deepEqual(texts(await tail(orders)), [[1n, "order"]]);
    assert.deepEqual(texts(await client.readRange(1n, 1n, DEADLINE)), [[1n, "default"]]);
    assert.deepEqual(texts(await tail(DEADLINE)), [[1n, "default"]]);
});

test("topic support is checked once per client, and only when a topic is used", async () => {
    streams.set("orders", []);

    await client.getStreamInfo(DEADLINE);
    assert.equal(supportProbes, 0);

    await client.getStreamInfo({ ...DEADLINE, topic: "orders" });
    await client.deleteUpTo(1n, { ...DEADLINE, topic: "orders" });
    assert.equal(supportProbes, 1);
});

test("a server upgraded after a refused call is checked again", async () => {
    streams.set("orders", []);
    legacy = true;
    await assert.rejects(client.getStreamInfo({ ...DEADLINE, topic: "orders" }), /does not support topics/);

    legacy = false;
    await client.getStreamInfo({ ...DEADLINE, topic: "orders" });
    assert.deepEqual(receivedTopics.at(-1), "orders");
});

test("a failed support check rejects with its own error and sends nothing", async () => {
    const unreachable = createStratusClient({ address: "127.0.0.1:1", token: "" });

    try {
        await assert.rejects(unreachable.deleteUpTo(1n, { ...DEADLINE, topic: "orders" }), {
            code: grpc.status.UNAVAILABLE,
        });
    } finally {
        unreachable.close();
    }
});

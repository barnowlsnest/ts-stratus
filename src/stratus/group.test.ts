import assert from "node:assert/strict";
import { join } from "node:path";
import { after, before, beforeEach, test } from "node:test";

import * as grpc from "@grpc/grpc-js";
import * as protoLoader from "@grpc/proto-loader";

import { createStratusClient } from "./client.ts";
import type { StratusClient } from "./client.ts";
import type { ReadGroupOptions } from "./types.ts";

const PROTO_PATH = join(import.meta.dirname, "..", "..", "proto", "stratus", "v1", "stratus.proto");
const DEADLINE = { deadlineMs: 2_000 };
const READ: ReadGroupOptions = { ...DEADLINE, maxUnacked: 32, ackTimeoutMs: 30_000 };
const MAX_UINT64 = 2n ** 64n - 1n;

type Request = Record<string, unknown>;
type Unary = (call: grpc.ServerUnaryCall<Request, unknown>, callback: grpc.sendUnaryData<unknown>) => void;
type ReadCall = grpc.ServerWritableStream<Request, unknown>;

let requests: { rpc: string; request: Request }[] = [];
let failure: { code: grpc.status; details: string } | undefined;
let serveRead: (call: ReadCall) => void;
let server: grpc.Server;
let client: StratusClient;

function respond(rpc: string, response: unknown): Unary {
    return (call, callback) => {
        requests.push({ rpc, request: call.request });

        if (failure !== undefined) {
            callback(failure);
            return;
        }

        callback(null, response);
    };
}

function batch(...ids: string[]): unknown {
    return { records: ids.map((id) => ({ id, rawData: Buffer.from(`record ${id}`) })) };
}

before(async () => {
    const definition = protoLoader.loadSync(PROTO_PATH, { longs: String, defaults: true });
    const descriptor = grpc.loadPackageDefinition(definition);
    const stratus = descriptor.stratus as grpc.GrpcObject;
    const v1 = stratus.v1 as grpc.GrpcObject;
    const service = (v1.StreamService as grpc.ServiceClientConstructor).service;

    server = new grpc.Server();
    server.addService(service, {
        ListTopics: respond("ListTopics", { topics: ["", "orders"] }),
        ReadGroup: (call: ReadCall) => {
            requests.push({ rpc: "ReadGroup", request: call.request });
            serveRead(call);
        },
        AckGroup: respond("AckGroup", {}),
        NackGroup: respond("NackGroup", {}),
        ListGroups: respond("ListGroups", {
            groups: [
                {
                    name: "workers",
                    position: MAX_UINT64.toString(),
                    lag: "7",
                    held: "3",
                    delayed: "2",
                    ackedAhead: "1",
                    members: "4",
                    removedRecords: "6",
                },
            ],
        }),
        SetGroupPosition: respond("SetGroupPosition", {}),
        DeleteGroup: respond("DeleteGroup", {}),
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

    client = createStratusClient({ address: `127.0.0.1:${String(port)}`, token: "" });
});

beforeEach(() => {
    requests = [];
    failure = undefined;
    serveRead = (call) => {
        call.end();
    };
});

after(() => {
    client.close();
    server.forceShutdown();
});

async function readIds(options: ReadGroupOptions): Promise<bigint[][]> {
    const batches: bigint[][] = [];
    for await (const records of client.readGroup("workers", options)) {
        batches.push(records.map(({ id }) => id));
    }

    return batches;
}

test("readGroup yields each batch as the server sent it", async () => {
    serveRead = (call) => {
        call.write(batch("1", "2", "3"));
        call.write(batch(MAX_UINT64.toString()));
        call.end();
    };

    assert.deepEqual(await readIds(READ), [[1n, 2n, 3n], [MAX_UINT64]]);
});

test("readGroup sends its group, limits and start", async () => {
    await readIds({ ...DEADLINE, maxUnacked: 5n, ackTimeoutMs: 1_500, startId: MAX_UINT64 });
    await readIds(READ);

    assert.deepEqual(requests.map(({ request }) => request), [
        {
            topic: "",
            group: "workers",
            startId: MAX_UINT64.toString(),
            maxUnacked: "5",
            ackTimeout: { seconds: "1", nanos: 500_000_000 },
        },
        {
            topic: "",
            group: "workers",
            startId: "0",
            maxUnacked: "32",
            ackTimeout: { seconds: "30", nanos: 0 },
        },
    ]);
});

test("a member can ack while it reads, and break leaves the group", async () => {
    const left = new Promise<void>((resolve) => {
        serveRead = (call) => {
            call.on("cancelled", resolve);
            // Left open, as the server does: only the client ends this read.
            call.write(batch("1", "2"));
        };
    });

    for await (const records of client.readGroup("workers", READ)) {
        assert.equal(Buffer.from(records[0]?.rawData ?? []).toString(), "record 1");
        await client.ackGroup("workers", records.map(({ id }) => id), DEADLINE);
        break;
    }

    await left;
    assert.deepEqual(requests.at(-1), {
        rpc: "AckGroup",
        request: { topic: "", group: "workers", ids: ["1", "2"] },
    });
});

test("readGroup rejects with ABORTED after an ack timeout", async () => {
    serveRead = (call) => {
        call.write(batch("1"));
        call.emit("error", { code: grpc.status.ABORTED, details: "ack timeout" });
    };

    await assert.rejects(readIds(READ), { code: grpc.status.ABORTED });
});

test("nackGroup sends its delay, and none when left out", async () => {
    await client.nackGroup("workers", [1n, 2], { ...DEADLINE, delayMs: 60_000 });
    await client.nackGroup("workers", [3n], DEADLINE);

    assert.deepEqual(requests.map(({ request }) => request), [
        { topic: "", group: "workers", ids: ["1", "2"], delay: { seconds: "60", nanos: 0 } },
        { topic: "", group: "workers", ids: ["3"], delay: null },
    ]);
});

test("listGroups returns every field", async () => {
    assert.deepEqual(await client.listGroups(DEADLINE), [
        {
            name: "workers",
            position: MAX_UINT64,
            lag: 7n,
            held: 3n,
            delayed: 2n,
            ackedAhead: 1n,
            members: 4n,
            removedRecords: 6n,
        },
    ]);
});

test("setGroupPosition and deleteGroup send their group", async () => {
    await client.setGroupPosition("workers", MAX_UINT64, DEADLINE);
    await client.deleteGroup("workers", DEADLINE);

    assert.deepEqual(requests, [
        {
            rpc: "SetGroupPosition",
            request: { topic: "", group: "workers", nextId: MAX_UINT64.toString() },
        },
        { rpc: "DeleteGroup", request: { topic: "", group: "workers" } },
    ]);
});

test("listTopics returns the default topic too", async () => {
    assert.deepEqual(await client.listTopics(DEADLINE), ["", "orders"]);
});

test("the server's errors reach the caller unchanged", async () => {
    failure = { code: grpc.status.FAILED_PRECONDITION, details: "group has members" };
    const calls = [
        client.listTopics(DEADLINE),
        client.ackGroup("workers", [], DEADLINE),
        client.nackGroup("workers", [], DEADLINE),
        client.listGroups(DEADLINE),
        client.setGroupPosition("workers", 1n, DEADLINE),
        client.deleteGroup("workers", DEADLINE),
    ];

    for (const result of await Promise.allSettled(calls)) {
        assert.equal(result.status, "rejected");
        assert.equal((result.reason as grpc.ServiceError).code, failure.code);
        assert.equal((result.reason as grpc.ServiceError).details, failure.details);
    }

    assert.equal(requests.length, calls.length);
});

test("nothing is sent for a value the wire cannot carry", async () => {
    await assert.rejects(readIds({ ...READ, ackTimeoutMs: -1 }), /ackTimeoutMs must be/);
    await assert.rejects(readIds({ ...READ, maxUnacked: 1.5 }), /maxUnacked must be/);
    await assert.rejects(client.ackGroup("workers", [2 ** 53], DEADLINE), /ids must be/);
    await assert.rejects(client.nackGroup("workers", [1n], { ...DEADLINE, delayMs: NaN }), /delayMs must be/);
    await assert.rejects(client.setGroupPosition("workers", -1n, DEADLINE), /nextId must/);
    assert.equal(requests.length, 0);
});

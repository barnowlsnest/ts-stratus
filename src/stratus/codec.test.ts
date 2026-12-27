import assert from "node:assert/strict";
import { test } from "node:test";

import {
    decodeAddResult,
    decodeRange,
    decodeRecords,
    decodeStreamInfo,
    decodeTimePage,
    decodeTimestamp,
    decodeUint64,
    encodeDuration,
    encodeEndTimestamp,
    encodeInputRecord,
    encodeTimestamp,
    encodeUint64,
} from "./codec.ts";

test("encodeUint64 accepts bigint and number", () => {
    assert.equal(encodeUint64(42n, "id"), "42");
    assert.equal(encodeUint64(42, "id"), "42");
    assert.equal(encodeUint64(0n, "id"), "0");
});

test("encodeUint64 round-trips values beyond Number.MAX_SAFE_INTEGER", () => {
    const beyondDouble = 18446744073709551615n;

    assert.equal(encodeUint64(beyondDouble, "id"), "18446744073709551615");
    assert.equal(decodeUint64(encodeUint64(beyondDouble, "id")), beyondDouble);
});

test("encodeUint64 rejects out-of-range and unsafe values", () => {
    assert.throws(() => encodeUint64(-1n, "id"), RangeError);
    assert.throws(() => encodeUint64(2n ** 64n, "id"), RangeError);
    assert.throws(() => encodeUint64(1.5, "id"), RangeError);
    assert.throws(() => encodeUint64(Number.MAX_SAFE_INTEGER + 2, "id"), RangeError);
});

test("decodeUint64 treats a missing field as zero", () => {
    assert.equal(decodeUint64(undefined), 0n);
    assert.equal(decodeUint64("7"), 7n);
});

test("decodeUint64 rejects non-decimal and out-of-range values", () => {
    assert.throws(() => decodeUint64("-1"), SyntaxError);
    assert.throws(() => decodeUint64("0x10"), SyntaxError);
    assert.throws(() => decodeUint64("1.5"), SyntaxError);
    assert.throws(() => decodeUint64("18446744073709551616"), RangeError);
});

test("encodeDuration splits milliseconds into seconds and nanos", () => {
    assert.deepEqual(encodeDuration(0), { seconds: "0", nanos: 0 });
    assert.deepEqual(encodeDuration(1500), { seconds: "1", nanos: 500_000_000 });
    assert.deepEqual(encodeDuration(999), { seconds: "0", nanos: 999_000_000 });
    assert.deepEqual(encodeDuration(61_000), { seconds: "61", nanos: 0 });
});

test("encodeDuration rejects negative timeouts", () => {
    assert.throws(() => encodeDuration(-1), RangeError);
});

test("decodeRange defaults an absent message to a zero range", () => {
    assert.deepEqual(decodeRange(null), { start: 0n, end: 0n });
    assert.deepEqual(decodeRange({ start: "3", end: "9" }), { start: 3n, end: 9n });
});

test("decodeStreamInfo mirrors a live GetStreamInfo payload", () => {
    const info = decodeStreamInfo({
        range: { start: "0", end: "0" },
        cachedRecords: "0",
        fsRecords: "1",
        maxRangeRecords: "128",
    });

    assert.deepEqual(info, {
        range: { start: 0n, end: 0n },
        cachedRecords: 0n,
        fsRecords: 1n,
        maxRangeRecords: 128n,
    });
});

test("decodeRecords preserves payload bytes", () => {
    const [withPayload, withoutPayload] = decodeRecords([
        { id: "1", rawData: new Uint8Array([104, 105]) },
        { id: "2" },
    ]);

    assert.ok(withPayload);
    assert.ok(withoutPayload);
    assert.equal(withPayload.id, 1n);
    assert.equal(Buffer.from(withPayload.rawData).toString(), "hi");
    assert.equal(withoutPayload.id, 2n);
    assert.equal(withoutPayload.rawData.length, 0);
});

test("decodeAddResult surfaces the duplicate count", () => {
    const result = decodeAddResult({
        addedRecords: { start: "1", end: "3" },
        streamRecords: { start: "1", end: "3" },
        duplicateRecords: "2",
    });

    assert.deepEqual(result.addedRecords, { start: 1n, end: 3n });
    assert.equal(result.duplicateRecords, 2n);
});

test("encodeInputRecord converts the dedup key to a wire string", () => {
    const encoded = encodeInputRecord({
        dedupKey: 99,
        rawData: new Uint8Array([1, 2, 3]),
    });

    assert.deepEqual(encoded, { dedupKey: "99", rawData: new Uint8Array([1, 2, 3]) });
});

const timestamps: { name: string; ns: bigint; wire: { seconds: string; nanos: number } }[] = [
    { name: "epoch", ns: 0n, wire: { seconds: "0", nanos: 0 } },
    { name: "nanoseconds", ns: 1_767_344_400_123_456_789n, wire: { seconds: "1767344400", nanos: 123_456_789 } },
    { name: "just before 1970", ns: -1n, wire: { seconds: "-1", nanos: 999_999_999 } },
    { name: "whole second before 1970", ns: -2_000_000_000n, wire: { seconds: "-2", nanos: 0 } },
];

for (const { name, ns, wire } of timestamps) {
    test(`timestamp conversion in both directions: ${name}`, () => {
        assert.deepEqual(encodeTimestamp(ns, "start"), wire);
        assert.equal(decodeTimestamp(wire), ns);
    });
}

test("encodeTimestamp accepts a Date", () => {
    assert.deepEqual(encodeTimestamp(new Date("2026-01-02T09:00:00.123Z"), "start"), {
        seconds: "1767344400",
        nanos: 123_000_000,
    });
    assert.deepEqual(encodeTimestamp(new Date(-1), "start"), { seconds: "-1", nanos: 999_000_000 });
});

test("encodeTimestamp rejects times a Timestamp cannot hold", () => {
    assert.throws(() => encodeTimestamp(new Date(NaN), "start"), /start must be a valid Date/);
    assert.throws(() => encodeTimestamp(new Date("+010000-01-01T00:00:00Z"), "start"), RangeError);
    assert.throws(() => encodeTimestamp(new Date("0000-12-31T23:59:59Z"), "start"), RangeError);
});

test("encodeEndTimestamp rejects the epoch, which the server reads as no end", () => {
    assert.throws(() => encodeEndTimestamp(new Date(0)), RangeError);
    assert.throws(() => encodeEndTimestamp(0n), RangeError);
    assert.deepEqual(encodeEndTimestamp(1n), { seconds: "0", nanos: 1 });
});

test("decodeTimePage keeps the exact write time and rounds the Date down", () => {
    const page = decodeTimePage({
        records: [{ id: "7", rawData: new Uint8Array([1]), writtenAt: { seconds: "1767344400", nanos: 123_999_999 } }],
        nextToken: "next",
    });

    assert.deepEqual(page, {
        records: [
            {
                id: 7n,
                rawData: new Uint8Array([1]),
                writtenAt: new Date("2026-01-02T09:00:00.123Z"),
                writtenAtNs: 1_767_344_400_123_999_999n,
            },
        ],
        nextToken: "next",
    });
});

test("decodeTimePage has no nextToken on the last page", () => {
    assert.deepEqual(decodeTimePage({ records: [], nextToken: "" }), { records: [], nextToken: undefined });
});

test("decodeTimePage rejects a record without a write time", () => {
    assert.throws(() => decodeTimePage({ records: [{ id: "7", writtenAt: null }] }), /record 7 came without its write time/);
});

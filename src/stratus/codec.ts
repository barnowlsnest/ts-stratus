import type {
    AddResult,
    DeleteResult,
    GroupInfo,
    InputRecord,
    OutputRecord,
    Range,
    StreamInfo,
    Time,
    TimedRecord,
    TimePage,
    Uint64,
} from "./types.ts";

// The loader is configured with `longs: String`, so every uint64 arrives as a
// decimal string and has to be widened to bigint before the caller sees it.
export interface WireDuration {
    seconds: string;
    nanos: number;
}

export interface WireTimestamp {
    seconds?: string;
    nanos?: number;
}

export interface WireRange {
    start?: string;
    end?: string;
}

export interface WireStreamInfo {
    range?: WireRange | null;
    cachedRecords?: string;
    fsRecords?: string;
    maxRangeRecords?: string;
}

export interface WireOutputRecord {
    id?: string;
    rawData?: Uint8Array;
}

export interface WireTimedRecord extends WireOutputRecord {
    writtenAt?: WireTimestamp | null;
}

export interface WireInputRecord {
    dedupKey: string;
    rawData: Uint8Array;
}

export interface WireGetStreamInfoResponse {
    info?: WireStreamInfo | null;
}

export interface WireReconcileCacheResponse {
    range?: WireRange | null;
}

export interface WireReadResponse {
    records?: WireOutputRecord[];
}

export interface WireFindByTimeResponse {
    records?: WireTimedRecord[];
    nextToken?: string;
}

export interface WireAddResponse {
    addedRecords?: WireRange | null;
    streamRecords?: WireRange | null;
    duplicateRecords?: string;
}

export interface WireDeleteResponse {
    deletedRecords?: WireRange | null;
    streamRecords?: WireRange | null;
}

export interface WireListTopicsResponse {
    topics?: string[];
}

export interface WireGroupInfo {
    name?: string;
    position?: string;
    lag?: string;
    held?: string;
    delayed?: string;
    ackedAhead?: string;
    members?: string;
    removedRecords?: string;
}

export interface WireListGroupsResponse {
    groups?: WireGroupInfo[];
}

const MAX_UINT64 = 2n ** 64n - 1n;
const NANOS_PER_MS = 1_000_000n;
const MS_PER_SECOND = 1000n;
const NANOS_PER_SECOND = NANOS_PER_MS * MS_PER_SECOND;
// The times a google.protobuf.Timestamp can hold: years 1 to 9999.
const MIN_TIMESTAMP_SECONDS = -62_135_596_800n;
const MAX_TIMESTAMP_SECONDS = 253_402_300_799n;

export function encodeUint64(value: Uint64, field: string): string {
    const asBigInt = typeof value === "bigint" ? value : safeInteger(value, field);

    if (asBigInt < 0n || asBigInt > MAX_UINT64) {
        throw new RangeError(`${field} must fit in uint64, got ${asBigInt.toString()}`);
    }

    return asBigInt.toString();
}

function safeInteger(value: number, field: string): bigint {
    if (!Number.isSafeInteger(value)) {
        throw new RangeError(
            `${field} must be a safe integer or bigint, got ${String(value)}`,
        );
    }

    return BigInt(value);
}

export function decodeUint64(value: string | undefined): bigint {
    if (value === undefined) {
        return 0n;
    }

    if (!/^\d+$/.test(value)) {
        throw new SyntaxError(`uint64 field must be a decimal string, got ${JSON.stringify(value)}`);
    }

    const asBigInt = BigInt(value);

    if (asBigInt > MAX_UINT64) {
        throw new RangeError(`uint64 field must fit in uint64, got ${asBigInt.toString()}`);
    }

    return asBigInt;
}

export function encodeDuration(milliseconds: number, field = "timeout"): WireDuration {
    if (!Number.isFinite(milliseconds) || milliseconds < 0) {
        throw new RangeError(
            `${field} must be a non-negative number of milliseconds, got ${String(milliseconds)}`,
        );
    }

    const total = BigInt(Math.round(milliseconds));

    return {
        seconds: (total / MS_PER_SECOND).toString(),
        nanos: Number((total % MS_PER_SECOND) * NANOS_PER_MS),
    };
}

// bigint division truncates toward zero. A Timestamp's nanos count forward from
// its seconds even before 1970, so those times have to round down instead.
function floorDivide(value: bigint, divisor: bigint): bigint {
    const quotient = value / divisor;

    return value % divisor < 0n ? quotient - 1n : quotient;
}

export function encodeTimestamp(time: Time, field: string): Required<WireTimestamp> {
    if (time instanceof Date && Number.isNaN(time.getTime())) {
        throw new RangeError(`${field} must be a valid Date`);
    }

    const total = time instanceof Date ? BigInt(time.getTime()) * NANOS_PER_MS : time;
    const seconds = floorDivide(total, NANOS_PER_SECOND);

    if (seconds < MIN_TIMESTAMP_SECONDS || seconds > MAX_TIMESTAMP_SECONDS) {
        throw new RangeError(`${field} must be between the years 1 and 9999`);
    }

    return {
        seconds: seconds.toString(),
        nanos: Number(total - seconds * NANOS_PER_SECOND),
    };
}

// The server reads a zero end as no end, which would return every record since
// the start instead of the ones up to 1970.
export function encodeEndTimestamp(time: Time): Required<WireTimestamp> {
    const wire = encodeTimestamp(time, "end");

    if (wire.seconds === "0" && wire.nanos === 0) {
        throw new RangeError("end must not be the Unix epoch; leave it out for no end");
    }

    return wire;
}

/** Returns nanoseconds since the Unix epoch. */
export function decodeTimestamp(wire: WireTimestamp): bigint {
    return BigInt(wire.seconds ?? "0") * NANOS_PER_SECOND + BigInt(wire.nanos ?? 0);
}

export function decodeRange(wire: WireRange | null | undefined): Range {
    return {
        start: decodeUint64(wire?.start),
        end: decodeUint64(wire?.end),
    };
}

export function decodeStreamInfo(wire: WireStreamInfo | null | undefined): StreamInfo {
    return {
        range: decodeRange(wire?.range),
        cachedRecords: decodeUint64(wire?.cachedRecords),
        fsRecords: decodeUint64(wire?.fsRecords),
        maxRangeRecords: decodeUint64(wire?.maxRangeRecords),
    };
}

export function decodeRecords(wire: WireOutputRecord[] | undefined): OutputRecord[] {
    return (wire ?? []).map(decodeRecord);
}

function decodeRecord(wire: WireOutputRecord): OutputRecord {
    return {
        id: decodeUint64(wire.id),
        rawData: wire.rawData ?? new Uint8Array(0),
    };
}

function decodeTimedRecord(wire: WireTimedRecord): TimedRecord {
    if (wire.writtenAt === undefined || wire.writtenAt === null) {
        throw new Error(`stratus: record ${String(wire.id)} came without its write time`);
    }

    const writtenAtNs = decodeTimestamp(wire.writtenAt);

    return {
        ...decodeRecord(wire),
        writtenAt: new Date(Number(floorDivide(writtenAtNs, NANOS_PER_MS))),
        writtenAtNs,
    };
}

export function decodeTimePage(wire: WireFindByTimeResponse): TimePage {
    return {
        records: (wire.records ?? []).map(decodeTimedRecord),
        nextToken: wire.nextToken === "" ? undefined : wire.nextToken,
    };
}

export function decodeAddResult(wire: WireAddResponse): AddResult {
    return {
        addedRecords: decodeRange(wire.addedRecords),
        streamRecords: decodeRange(wire.streamRecords),
        duplicateRecords: decodeUint64(wire.duplicateRecords),
    };
}

export function decodeDeleteResult(wire: WireDeleteResponse): DeleteResult {
    return {
        deletedRecords: decodeRange(wire.deletedRecords),
        streamRecords: decodeRange(wire.streamRecords),
    };
}

export function decodeGroups(wire: WireGroupInfo[] | undefined): GroupInfo[] {
    return (wire ?? []).map((group) => ({
        name: group.name ?? "",
        position: decodeUint64(group.position),
        lag: decodeUint64(group.lag),
        held: decodeUint64(group.held),
        delayed: decodeUint64(group.delayed),
        ackedAhead: decodeUint64(group.ackedAhead),
        members: decodeUint64(group.members),
        removedRecords: decodeUint64(group.removedRecords),
    }));
}

export function encodeInputRecord(record: InputRecord): WireInputRecord {
    return {
        dedupKey: encodeUint64(record.dedupKey, "dedupKey"),
        rawData: record.rawData,
    };
}

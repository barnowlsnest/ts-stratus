export interface Range {
    start: bigint;
    end: bigint;
}

export interface StreamInfo {
    range: Range;
    cachedRecords: bigint;
    fsRecords: bigint;
    /** The most records one `readRange` may return; a longer range is refused with `INVALID_ARGUMENT`. */
    maxRangeRecords: bigint;
}

export interface InputRecord {
    dedupKey: Uint64;
    rawData: Uint8Array;
}

export interface OutputRecord {
    id: bigint;
    rawData: Uint8Array;
}

export interface AddResult {
    addedRecords: Range;
    streamRecords: Range;
    duplicateRecords: bigint;
}

export interface DeleteResult {
    deletedRecords: Range;
    streamRecords: Range;
}

export interface CallOptions {
    deadlineMs?: number;
    /**
     * The stream to call: each topic has its own records, IDs and dedup keys.
     * Left out or empty is the default stream. The first `add` to a topic
     * creates it; any other call on an unknown topic fails with `NOT_FOUND`.
     * Needs stratus v1.11.0; on an older server the call is refused, not sent.
     */
    topic?: string;
}

export interface ServerCallOptions extends CallOptions {
    serverTimeoutMs?: number;
}

export type ReadRangeOptions = ServerCallOptions;
export type ReadOffsetOptions = ServerCallOptions;

export type Uint64 = bigint | number;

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

/**
 * A point in time: a `Date`, or nanoseconds since the Unix epoch as a `bigint`.
 * The server stores nanoseconds and a `Date` holds only milliseconds.
 */
export type Time = Date | bigint;

export interface TimedRecord extends OutputRecord {
    /** The server's time when it wrote the record, rounded down to the millisecond. */
    writtenAt: Date;
    /** The same time in full: nanoseconds since the Unix epoch. */
    writtenAtNs: bigint;
}

export interface TimePage {
    records: TimedRecord[];
    /** Pass as `token` to get the next page; `undefined` on the last one. */
    nextToken: string | undefined;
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

export interface GroupInfo {
    name: string;
    /** The last ID the group is done with, all before it included. */
    position: bigint;
    /** Records after `position` that are not acked, held ones included. */
    lag: bigint;
    /** Records the members hold. */
    held: bigint;
    /** Records waiting out the delay of a nack. */
    delayed: bigint;
    /** Acked records after `position`, which waits for an earlier one. */
    ackedAhead: bigint;
    members: bigint;
    /** Records removed from the topic before the group acked them. */
    removedRecords: bigint;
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

export interface FindByTimeOptions extends CallOptions {
    /**
     * The latest write time to return, itself included. Left out, every record
     * since the start is returned. A `Date` is the start of its millisecond, so
     * records written later within that millisecond are not included.
     */
    end?: Time;
    /** `nextToken` of the previous page, sent with the same start, `end` and `topic`. */
    token?: string;
}

/** Listing topics is the one call that is not made on a topic. */
export type ListTopicsOptions = Omit<CallOptions, "topic">;

export interface ReadGroupOptions extends CallOptions {
    /** The most records this member holds at once. */
    maxUnacked: Uint64;
    /**
     * How long this member may hold a record, counted from when the server hands
     * it out. After that the read fails with `ABORTED` and all it holds goes to
     * other members.
     */
    ackTimeoutMs: number;
    /**
     * The first record a new group gets; left out or 0 is the first in the
     * topic. The server ignores it when the group exists.
     */
    startId?: Uint64;
}

export interface NackGroupOptions extends CallOptions {
    /** How long to wait before the records are delivered again, at most 24h. Left out is no delay. */
    delayMs?: number;
}

export type ReadRangeOptions = ServerCallOptions;
export type ReadOffsetOptions = ServerCallOptions;

export type Uint64 = bigint | number;

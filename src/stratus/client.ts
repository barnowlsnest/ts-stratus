import { readFileSync } from "node:fs";
import { join } from "node:path";

import * as grpc from "@grpc/grpc-js";
import * as protoLoader from "@grpc/proto-loader";

import {
    decodeAddResult,
    decodeDeleteResult,
    decodeRange,
    decodeRecords,
    decodeStreamInfo,
    decodeTimePage,
    encodeDuration,
    encodeEndTimestamp,
    encodeInputRecord,
    encodeTimestamp,
    encodeUint64,
} from "./codec.ts";
import type {
    WireAddResponse,
    WireDeleteResponse,
    WireDuration,
    WireFindByTimeResponse,
    WireGetStreamInfoResponse,
    WireInputRecord,
    WireReadResponse,
    WireReconcileCacheResponse,
    WireTimestamp,
} from "./codec.ts";
import type {
    AddResult,
    CallOptions,
    DeleteResult,
    FindByTimeOptions,
    InputRecord,
    OutputRecord,
    Range,
    ReadOffsetOptions,
    ReadRangeOptions,
    StreamInfo,
    Time,
    TimePage,
    Uint64,
} from "./types.ts";

const PROTO_PATH = join(
    import.meta.dirname,
    "..",
    "..",
    "proto",
    "stratus",
    "v1",
    "stratus.proto",
);

const LOADER_OPTIONS: protoLoader.Options = {
    keepCase: false,
    // uint64 exceeds Number's safe range, so take the strings and widen to bigint
    // in the codec rather than letting the loader lose precision.
    longs: String,
    enums: String,
    defaults: true,
    oneofs: true,
};

export const DEFAULT_ADDRESS = process.env.STRATUS_ADDR ?? "localhost:8000";

/** Every request names its stream; an empty topic is the default one. */
interface WireTopicRequest {
    topic: string;
}

type UnaryCallback<Response> = (
    error: grpc.ServiceError | null,
    response?: Response,
) => void;

interface WireAddRequest extends WireTopicRequest {
    records: WireInputRecord[];
}

interface WireReadRangeRequest extends WireTopicRequest {
    startId: string;
    endId: string;
    timeout?: WireDuration;
}

interface WireReadOffsetRequest extends WireTopicRequest {
    startId: string;
    maxRecords: string;
    timeout?: WireDuration;
}

interface WireFindByTimeRequest extends WireTopicRequest {
    start: WireTimestamp;
    end?: WireTimestamp;
    token: string;
}

interface WireDeleteRequest extends WireTopicRequest {
    endId: string;
}

interface StreamServiceClient extends grpc.Client {
    GetStreamInfo(
        request: WireTopicRequest,
        options: grpc.CallOptions,
        callback: UnaryCallback<WireGetStreamInfoResponse>,
    ): grpc.ClientUnaryCall;
    ReconcileCache(
        request: WireTopicRequest,
        options: grpc.CallOptions,
        callback: UnaryCallback<WireReconcileCacheResponse>,
    ): grpc.ClientUnaryCall;
    Add(
        request: WireAddRequest,
        options: grpc.CallOptions,
        callback: UnaryCallback<WireAddResponse>,
    ): grpc.ClientUnaryCall;
    ReadRange(
        request: WireReadRangeRequest,
        options: grpc.CallOptions,
        callback: UnaryCallback<WireReadResponse>,
    ): grpc.ClientUnaryCall;
    FindByTime(
        request: WireFindByTimeRequest,
        options: grpc.CallOptions,
        callback: UnaryCallback<WireFindByTimeResponse>,
    ): grpc.ClientUnaryCall;
    Delete(
        request: WireDeleteRequest,
        options: grpc.CallOptions,
        callback: UnaryCallback<WireDeleteResponse>,
    ): grpc.ClientUnaryCall;
    ReadOffset(
        request: WireReadOffsetRequest,
        options: grpc.CallOptions,
    ): grpc.ClientReadableStream<WireReadResponse>;
}

type StreamServiceConstructor = new (
    address: string,
    credentials: grpc.ChannelCredentials,
    options?: Partial<grpc.ClientOptions>,
) => StreamServiceClient;

let cachedConstructor: StreamServiceConstructor | undefined;

function loadStreamService(): StreamServiceConstructor {
    cachedConstructor ??= (() => {
        const packageDefinition = protoLoader.loadSync(PROTO_PATH, LOADER_OPTIONS);
        const descriptor = grpc.loadPackageDefinition(packageDefinition);
        const stratus = descriptor.stratus as grpc.GrpcObject;
        const v1 = stratus.v1 as grpc.GrpcObject;

        return v1.StreamService as unknown as StreamServiceConstructor;
    })();

    return cachedConstructor;
}

export interface TlsOptions {
    /** PEM CA file to verify the server. Omit to verify against the system roots. */
    caFile?: string;
}

export interface StratusClientOptions {
    address?: string;
    /**
     * Bearer token sent as `authorization: Bearer <token>` on every call. A
     * server configured with `AUTH_TOKEN` rejects calls without it; one without
     * `AUTH_TOKEN` accepts every call and ignores the header.
     * Defaults to `STRATUS_AUTH_TOKEN`; an empty string sends no header.
     */
    token?: string;
    /**
     * Connect over TLS. `true` verifies against the system roots. Without it
     * the channel is plaintext, including the token. The server may serve TLS
     * on any host or on none, so this has to match its deployment. Mutually
     * exclusive with `credentials`.
     */
    tls?: boolean | TlsOptions;
    /** Custom channel credentials; overrides the plaintext default. */
    credentials?: grpc.ChannelCredentials;
    /** Passed through to the gRPC client; `interceptors` run before the bearer token one. */
    channelOptions?: Partial<grpc.ClientOptions>;
}

export interface StratusClient {
    getStreamInfo(options?: CallOptions): Promise<StreamInfo>;
    reconcileCache(options?: CallOptions): Promise<Range>;
    add(records: InputRecord[], options?: CallOptions): Promise<AddResult>;
    readRange(
        startId: Uint64,
        endId: Uint64,
        options?: ReadRangeOptions,
    ): Promise<OutputRecord[]>;
    /**
     * Returns the records the server wrote from `start` to `options.end`, both
     * included, one page per call. Without an `end`, every record since `start`.
     * Needs stratus v1.14.0; an older server fails with `UNIMPLEMENTED`.
     */
    findByTime(start: Time, options?: FindByTimeOptions): Promise<TimePage>;
    /** Server-streaming follow. Yields records as they land; `break` cancels the RPC. */
    readOffset(
        startId: Uint64,
        maxRecords: Uint64,
        options?: ReadOffsetOptions,
    ): AsyncGenerator<OutputRecord, void>;
    /** Deletes every record before `endId`. The record at `endId` stays, as the stream's first. */
    deleteUpTo(endId: Uint64, options?: CallOptions): Promise<DeleteResult>;
    close(): void;
}

function callUnary<Response>(
    invoke: (callback: UnaryCallback<Response>) => void,
): Promise<Response> {
    return new Promise<Response>((resolve, reject) => {
        invoke((error, response) => {
            if (error) {
                reject(error);
                return;
            }

            if (response === undefined) {
                reject(new Error("stratus: call completed without a response"));
                return;
            }

            resolve(response);
        });
    });
}

function toCallOptions(options: CallOptions | undefined): grpc.CallOptions {
    const deadlineMs = options?.deadlineMs;

    return deadlineMs === undefined ? {} : { deadline: Date.now() + deadlineMs };
}

function toTopicRequest(options: CallOptions | undefined): WireTopicRequest {
    return { topic: options?.topic ?? "" };
}

// Longer than the 127 bytes a server with topics allows, so it always refuses
// this name and creates nothing.
const UNSUPPORTED_TOPIC_NAME = "x".repeat(128);

// A server from before topics drops the unknown field and runs the call on its
// only stream, so a delete meant for a topic would delete from the default one.
// Ask it first, with a read-only call, and send nothing if it has no topics.
function createTopicGuard(
    client: StreamServiceClient,
): (request: WireTopicRequest, options: grpc.CallOptions) => Promise<void> {
    let supported = false;

    return async (request, options) => {
        if (request.topic === "" || supported) {
            return;
        }

        try {
            await callUnary<WireGetStreamInfoResponse>((callback) => {
                client.GetStreamInfo({ topic: UNSUPPORTED_TOPIC_NAME }, options, callback);
            });
        } catch (error) {
            if ((error as Partial<grpc.ServiceError>).code !== grpc.status.INVALID_ARGUMENT) {
                throw error;
            }

            supported = true;
            return;
        }

        throw new Error("stratus: the server does not support topics (needs stratus v1.11.0 or newer)");
    };
}

function resolveCredentials(options: StratusClientOptions): grpc.ChannelCredentials {
    const { tls, credentials } = options;

    if (tls !== undefined && tls !== false && credentials !== undefined) {
        throw new Error("stratus: pass either tls or credentials, not both");
    }

    if (credentials !== undefined) {
        return credentials;
    }

    if (tls === undefined || tls === false) {
        return grpc.credentials.createInsecure();
    }

    const caFile = tls === true ? undefined : tls.caFile;

    return grpc.credentials.createSsl(caFile === undefined ? null : readFileSync(caFile));
}

// gRPC metadata values must be printable ASCII; grpc-js otherwise rejects the
// call with an error that quotes the whole value. Catch it here so a token with
// a stray newline (a common secret-file artifact) never ends up in a log line.
function resolveToken(options: StratusClientOptions): string {
    const token = options.token ?? process.env.STRATUS_AUTH_TOKEN ?? "";

    if (token !== "" && !/^[!-~]+$/.test(token)) {
        throw new Error(
            "stratus: token contains characters that are not allowed in a gRPC header (check for surrounding whitespace or newlines)",
        );
    }

    return token;
}

// grpc-js only sends call credentials over a secure channel, so the token is
// attached by an interceptor instead: it then works over TLS and over plaintext
// on loopback or a private container network alike.
function bearerTokenInterceptor(token: string): grpc.Interceptor {
    return (callOptions, nextCall) =>
        new grpc.InterceptingCall(nextCall(callOptions), {
            start(metadata, listener, next) {
                metadata.set("authorization", `Bearer ${token}`);
                next(metadata, listener);
            },
        });
}

export function createStratusClient(
    options: StratusClientOptions = {},
): StratusClient {
    const StreamService = loadStreamService();
    const token = resolveToken(options);
    const userInterceptors = options.channelOptions?.interceptors ?? [];
    const client = new StreamService(
        options.address ?? DEFAULT_ADDRESS,
        resolveCredentials(options),
        {
            ...options.channelOptions,
            ...(token === ""
                ? {}
                : { interceptors: [...userInterceptors, bearerTokenInterceptor(token)] }),
        },
    );

    const requireTopics = createTopicGuard(client);

    return {
        async getStreamInfo(callOptions) {
            const request = toTopicRequest(callOptions);
            const grpcOptions = toCallOptions(callOptions);
            await requireTopics(request, grpcOptions);

            const response = await callUnary<WireGetStreamInfoResponse>((callback) => {
                client.GetStreamInfo(request, grpcOptions, callback);
            });

            return decodeStreamInfo(response.info);
        },

        async reconcileCache(callOptions) {
            const request = toTopicRequest(callOptions);
            const grpcOptions = toCallOptions(callOptions);
            await requireTopics(request, grpcOptions);

            const response = await callUnary<WireReconcileCacheResponse>((callback) => {
                client.ReconcileCache(request, grpcOptions, callback);
            });

            return decodeRange(response.range);
        },

        async add(records, callOptions) {
            if (records.length === 0) {
                throw new Error("stratus: add requires at least one record");
            }

            const request: WireAddRequest = {
                ...toTopicRequest(callOptions),
                records: records.map(encodeInputRecord),
            };
            const grpcOptions = toCallOptions(callOptions);
            await requireTopics(request, grpcOptions);

            const response = await callUnary<WireAddResponse>((callback) => {
                client.Add(request, grpcOptions, callback);
            });

            return decodeAddResult(response);
        },

        async readRange(startId, endId, callOptions) {
            const request: WireReadRangeRequest = {
                ...toTopicRequest(callOptions),
                startId: encodeUint64(startId, "startId"),
                endId: encodeUint64(endId, "endId"),
            };

            if (callOptions?.serverTimeoutMs !== undefined) {
                request.timeout = encodeDuration(callOptions.serverTimeoutMs);
            }

            const grpcOptions = toCallOptions(callOptions);
            await requireTopics(request, grpcOptions);

            const response = await callUnary<WireReadResponse>((callback) => {
                client.ReadRange(request, grpcOptions, callback);
            });

            return decodeRecords(response.records);
        },

        async findByTime(start, callOptions) {
            const request: WireFindByTimeRequest = {
                ...toTopicRequest(callOptions),
                start: encodeTimestamp(start, "start"),
                token: callOptions?.token ?? "",
            };

            if (callOptions?.end !== undefined) {
                request.end = encodeEndTimestamp(callOptions.end);
            }

            const grpcOptions = toCallOptions(callOptions);
            await requireTopics(request, grpcOptions);

            const response = await callUnary<WireFindByTimeResponse>((callback) => {
                client.FindByTime(request, grpcOptions, callback);
            });

            return decodeTimePage(response);
        },

        async *readOffset(startId, maxRecords, callOptions) {
            const request: WireReadOffsetRequest = {
                ...toTopicRequest(callOptions),
                startId: encodeUint64(startId, "startId"),
                maxRecords: encodeUint64(maxRecords, "maxRecords"),
            };

            if (callOptions?.serverTimeoutMs !== undefined) {
                request.timeout = encodeDuration(callOptions.serverTimeoutMs);
            }

            const grpcOptions = toCallOptions(callOptions);
            await requireTopics(request, grpcOptions);

            const stream = client.ReadOffset(request, grpcOptions);
            // Readable's own asyncIterator signature widens the element to `any`,
            // so re-narrow it before iterating.
            const responses: AsyncIterable<WireReadResponse> = stream;

            try {
                for await (const response of responses) {
                    yield* decodeRecords(response.records);
                }
            } finally {
                stream.cancel();
            }
        },

        async deleteUpTo(endId, callOptions) {
            const request: WireDeleteRequest = {
                ...toTopicRequest(callOptions),
                endId: encodeUint64(endId, "endId"),
            };
            const grpcOptions = toCallOptions(callOptions);
            await requireTopics(request, grpcOptions);

            const response = await callUnary<WireDeleteResponse>((callback) => {
                client.Delete(request, grpcOptions, callback);
            });

            return decodeDeleteResult(response);
        },

        close() {
            client.close();
        },
    };
}

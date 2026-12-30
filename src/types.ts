import type { ConnectionOptions, SecureContextOptions } from 'node:tls';
import type { PostgresError, PostgresErrorOptions } from './errors.js';

export type TransactionStatus = 'I' | 'T' | 'E';
export type WireFormat = 0 | 1;
export type PostgresProtocolVersion = '3.0' | '3.2';

export interface StartupRequest {
  readonly protocolMajor: number;
  readonly protocolMinor: number;
  readonly user: string;
  readonly database: string;
  readonly parameters: Readonly<Record<string, string>>;
  readonly secure: boolean;
}

export interface ScramVerifier {
  readonly salt: Buffer;
  readonly iterations: number;
  readonly storedKey: Buffer;
  readonly serverKey: Buffer;
}

export interface OAuthTokenRequest {
  readonly user: string;
  readonly discoveryUrl?: string;
  readonly scope?: string;
}

export interface GssStepResult {
  readonly token: Buffer;
  readonly complete: boolean;
}

export interface GssSecurityContext {
  readonly step: (input?: Buffer) => GssStepResult | Promise<GssStepResult>;
  readonly dispose?: () => void | Promise<void>;
}

export interface GssClientRequest {
  readonly host: string;
  readonly service: string;
  readonly mechanism: 'gss' | 'sspi';
}

export interface GssProtectedMessage {
  readonly data: Buffer;
  readonly confidential: boolean;
}

export interface GssEncryptionContext extends GssSecurityContext {
  readonly maxPlaintextBytes: number;
  readonly wrap: (data: Buffer) => GssProtectedMessage | Promise<GssProtectedMessage>;
  readonly unwrap: (data: Buffer) => GssProtectedMessage | Promise<GssProtectedMessage>;
}

export type AuthenticationConfig =
  | { readonly mode: 'trust' }
  | {
      readonly mode: 'password';
      readonly allowUnencrypted?: boolean;
      readonly verifyPassword: (password: string, request: StartupRequest) => boolean | Promise<boolean>;
    }
  | {
      readonly mode: 'md5';
      readonly getVerifier: (request: StartupRequest) => string | null | Promise<string | null>;
    }
  | {
      readonly mode: 'gss' | 'sspi';
      readonly createContext: (request: StartupRequest) => GssSecurityContext | Promise<GssSecurityContext>;
      readonly authorize: (context: GssSecurityContext, request: StartupRequest) => boolean | Promise<boolean>;
    }
  | {
      readonly mode: 'oauth';
      readonly discoveryUrl: string;
      readonly scope: string;
      readonly validateToken: (token: string, request: StartupRequest) => boolean | Promise<boolean>;
    }
  | {
      readonly mode: 'scram-sha-256';
      readonly getVerifier: (request: StartupRequest) => ScramVerifier | null | Promise<ScramVerifier | null>;
    };

export interface SessionContext {
  readonly user: string;
  readonly database: string;
  readonly startupParameters: Readonly<Record<string, string>>;
  readonly processId: number;
  readonly secretKey: number;
  transactionStatus: TransactionStatus;
  readonly clientEncoding: string;
  readonly setClientEncoding: (encoding: string) => Promise<void>;
  readonly sendNotification: (channel: string, payload?: string, processId?: number) => Promise<void>;
  readonly sendNotice: (message: string, options?: PostgresErrorOptions) => Promise<void>;
}

export interface BoundParameter {
  readonly value: Buffer | null;
  readonly format: WireFormat;
  readonly typeOid: number;
}

export interface ResultColumn {
  readonly name: string;
  readonly tableOid?: number;
  readonly attributeNumber?: number;
  readonly typeOid?: number;
  readonly typeSize?: number;
  readonly typeModifier?: number;
}

export interface FieldValue {
  readonly text: string | Buffer;
  readonly binary?: Buffer;
}

export type QueryValue = string | number | bigint | Buffer | FieldValue | null;
export type QueryRow = readonly QueryValue[];
export type QueryRows = readonly QueryRow[] | AsyncIterable<QueryRow>;

export type QueryResult =
  | {
      readonly columns: readonly ResultColumn[];
      readonly rows?: QueryRows;
      readonly commandTag: string;
      readonly transactionStatus?: TransactionStatus;
    }
  | {
      readonly columns?: undefined;
      readonly rows?: QueryRows;
      readonly commandTag?: string;
      readonly transactionStatus?: TransactionStatus;
    };

export interface CopyFormat {
  readonly overallFormat?: WireFormat;
  readonly columnFormats?: readonly WireFormat[];
  readonly transactionStatus?: TransactionStatus;
}

export interface CopyInResult extends CopyFormat {
  readonly copy: 'in';
  readonly write: (chunk: Buffer, signal: AbortSignal) => void | Promise<void>;
  readonly finish: (signal: AbortSignal) => string | Promise<string>;
  readonly abort?: (error: Error) => void | Promise<void>;
}

export interface CopyOutResult extends CopyFormat {
  readonly copy: 'out';
  readonly source: AsyncIterable<Uint8Array> | Iterable<Uint8Array>;
  readonly commandTag: string;
}

export interface CopyBothChannel {
  readonly read: () => Promise<Buffer | null>;
  readonly write: (chunk: Uint8Array) => Promise<void>;
}

export interface CopyBothResult extends CopyFormat {
  readonly copy: 'both';
  readonly run: (channel: CopyBothChannel, signal: AbortSignal) => string | Promise<string>;
}

export type ServerQueryResult = QueryResult | CopyInResult | CopyOutResult | CopyBothResult;

export interface QueryDescription {
  readonly parameterTypes: readonly number[];
  readonly columns?: readonly ResultColumn[];
}

export interface QueryInput {
  readonly mode: 'simple' | 'extended';
  readonly query: string;
  readonly parameters: readonly BoundParameter[];
}

export interface QueryExecution {
  readonly input: QueryInput;
  readonly context: SessionContext;
  readonly signal: AbortSignal;
}

export interface DescribeInput {
  readonly query: string;
  readonly parameterTypes: readonly number[];
  readonly context: SessionContext;
}

export interface FunctionCallParameter {
  readonly value: Buffer | null;
  readonly format: WireFormat;
}

export interface FunctionCallInput {
  readonly functionOid: number;
  readonly parameters: readonly FunctionCallParameter[];
  readonly resultFormat: WireFormat;
}

export interface FunctionCallExecution {
  readonly input: FunctionCallInput;
  readonly context: SessionContext;
  readonly signal: AbortSignal;
}

export interface PostgresProtocolServerOptions {
  readonly host?: string;
  readonly port?: number;
  readonly socketPath?: string;
  readonly authentication: AuthenticationConfig;
  readonly protocolVersion?: PostgresProtocolVersion;
  readonly execute: (execution: QueryExecution) => ServerQueryResult | readonly ServerQueryResult[] | Promise<ServerQueryResult | readonly ServerQueryResult[]>;
  readonly describe?: (input: DescribeInput) => QueryDescription | Promise<QueryDescription>;
  readonly executeFunction?: (execution: FunctionCallExecution) => Buffer | null | Promise<Buffer | null>;
  readonly tls?: SecureContextOptions;
  readonly gssEncryption?: {
    readonly createContext: () => GssEncryptionContext | Promise<GssEncryptionContext>;
  };
  readonly requireTls?: boolean;
  readonly maxMessageBytes?: number;
  readonly maxBufferedBytes?: number;
  readonly maxConnections?: number;
  readonly authenticationTimeoutMs?: number;
  readonly serverVersion?: string;
  readonly parameterStatus?: Readonly<Record<string, string>>;
  readonly onConnect?: (context: SessionContext) => void | Promise<void>;
  readonly onClose?: (context: SessionContext) => void | Promise<void>;
  readonly onError?: (error: Error, context?: SessionContext) => void;
}

export type PostgresProtocolSslMode = false | true | 'prefer' | ConnectionOptions;

export type ClientParameter = string | number | bigint | boolean | Date | BoundParameter | null;
export type ClientFieldValue = string | Buffer | null;

export interface PostgresProtocolClientOptions {
  readonly host?: string;
  readonly port?: number;
  readonly socketPath?: string;
  readonly user: string;
  readonly protocolVersion?: PostgresProtocolVersion;
  readonly password?: string;
  readonly oauth?: {
    readonly getToken: (request: OAuthTokenRequest) => string | null | Promise<string | null>;
  };
  readonly gss?: {
    readonly service?: string;
    readonly createContext: (request: GssClientRequest) => GssSecurityContext | Promise<GssSecurityContext>;
  };
  readonly gssEncryption?: {
    readonly mode: 'require' | 'prefer';
    readonly service?: string;
    readonly createContext: (request: GssClientRequest) => GssEncryptionContext | Promise<GssEncryptionContext>;
  };
  readonly database?: string;
  readonly applicationName?: string;
  readonly clientEncoding?: string;
  readonly ssl?: PostgresProtocolSslMode;
  readonly sslNegotiation?: 'postgres' | 'direct';
  readonly channelBinding?: 'disable' | 'prefer' | 'require';
  readonly connectionTimeoutMs?: number;
  readonly maxMessageBytes?: number;
  readonly maxBufferedBytes?: number;
  readonly maxScramIterations?: number;
  readonly allowCleartextPassword?: boolean;
  readonly replication?: 'database' | 'physical';
  readonly startupParameters?: Readonly<Record<string, string>>;
  readonly onNotification?: (notification: PostgresNotification) => void;
  readonly onNotice?: (notice: PostgresError) => void;
}

export interface PostgresPreparedStatementOptions {
  readonly name?: string;
  readonly parameterTypes?: readonly number[];
  /** Bind result formats. Use one code for every column or one per column. */
  readonly resultFormats?: readonly WireFormat[];
}

export interface PostgresProtocolPoolOptions extends PostgresProtocolClientOptions {
  readonly max?: number;
  readonly idleTimeoutMs?: number;
  readonly acquireTimeoutMs?: number;
}

export interface PostgresNotification {
  readonly processId: number;
  readonly channel: string;
  readonly payload: string;
}

export interface ClientResultColumn extends ResultColumn {
  readonly format: WireFormat;
}

export interface ClientQueryResult {
  readonly columns: readonly ClientResultColumn[];
  readonly rows: readonly (readonly ClientFieldValue[])[];
  readonly commandTag?: string;
  readonly rowCount?: number;
}

export interface ClientQuerySummary {
  readonly columns: readonly ClientResultColumn[];
  readonly commandTag?: string;
  readonly rowCount?: number;
}

export interface ClientQueryStreamRow {
  readonly resultIndex: number;
  readonly columns: readonly ClientResultColumn[];
  readonly row: readonly ClientFieldValue[];
}

export type ClientCopyChunk = string | Uint8Array;
export type ClientCopySource = ClientCopyChunk | Iterable<ClientCopyChunk> | AsyncIterable<ClientCopyChunk>;

export interface ClientCopyResponse {
  readonly overallFormat: WireFormat;
  readonly columnFormats: readonly WireFormat[];
}

export interface ClientCopyResult {
  readonly response: ClientCopyResponse;
  readonly commandTag: string;
  readonly rowCount?: number;
}

export type PostgresLsn = string | bigint;

export interface StartLogicalReplicationOptions {
  readonly slotName: string;
  readonly startLsn: PostgresLsn;
  readonly publicationNames: readonly string[];
  readonly protocolVersion?: 1 | 2 | 3 | 4;
  readonly binary?: boolean;
  readonly messages?: boolean;
  readonly streaming?: boolean | 'parallel';
  readonly twoPhase?: boolean;
  readonly origin?: 'none' | 'any';
  readonly pluginOptions?: Readonly<Record<string, string | boolean>>;
}

export interface StartPhysicalReplicationOptions {
  readonly startLsn: PostgresLsn;
  readonly slotName?: string;
  readonly timeline?: number;
}

export interface StandbyStatusUpdate {
  readonly writeLsn: PostgresLsn;
  readonly flushLsn: PostgresLsn;
  readonly applyLsn: PostgresLsn;
  readonly timestamp?: bigint;
  readonly replyRequested?: boolean;
}

export interface HotStandbyFeedback {
  readonly globalXmin: number;
  readonly globalXminEpoch: number;
  readonly catalogXmin: number;
  readonly catalogXminEpoch: number;
  readonly timestamp?: bigint;
}

export type ReplicationMessage =
  | { readonly kind: 'xlogData'; readonly walStart: bigint; readonly walEnd: bigint; readonly serverTime: bigint; readonly data: Buffer }
  | { readonly kind: 'keepalive'; readonly walEnd: bigint; readonly serverTime: bigint; readonly replyRequested: boolean }
  | { readonly kind: 'primaryStatus'; readonly walEnd: bigint; readonly oldestXid: bigint; readonly newestXid: bigint; readonly serverTime: bigint }
  | { readonly kind: 'unknown'; readonly type: number; readonly data: Buffer };

export interface PgOutputColumn {
  readonly flags: 0 | 1;
  readonly name: string;
  readonly typeOid: number;
  readonly typeModifier: number;
}

export interface PgOutputRelation {
  readonly id: number;
  readonly namespace: string;
  readonly name: string;
  readonly replicaIdentity: 'd' | 'n' | 'f' | 'i';
  readonly columns: readonly PgOutputColumn[];
}

export interface PgOutputType {
  readonly oid: number;
  readonly namespace: string;
  readonly name: string;
}

export type PgOutputTupleValue =
  | { readonly kind: 'null' }
  | { readonly kind: 'unchangedToast' }
  | { readonly kind: 'text' | 'binary'; readonly value: Buffer };

export type PgOutputNamedTuple = Readonly<Record<string, PgOutputTupleValue>>;

export type PgOutputMessage =
  | { readonly kind: 'begin'; readonly finalLsn: bigint; readonly commitTime: bigint; readonly xid: number }
  | { readonly kind: 'commit'; readonly flags: number; readonly commitLsn: bigint; readonly endLsn: bigint; readonly commitTime: bigint }
  | { readonly kind: 'origin'; readonly lsn: bigint; readonly name: string }
  | { readonly kind: 'relation'; readonly xid?: number; readonly relation: PgOutputRelation }
  | { readonly kind: 'type'; readonly xid?: number; readonly type: PgOutputType }
  | { readonly kind: 'insert'; readonly xid?: number; readonly relation: PgOutputRelation; readonly newTuple: readonly PgOutputTupleValue[] }
  | { readonly kind: 'update'; readonly xid?: number; readonly relation: PgOutputRelation; readonly oldTupleKind?: 'key' | 'old'; readonly oldTuple?: readonly PgOutputTupleValue[]; readonly newTuple: readonly PgOutputTupleValue[] }
  | { readonly kind: 'delete'; readonly xid?: number; readonly relation: PgOutputRelation; readonly oldTupleKind: 'key' | 'old'; readonly oldTuple: readonly PgOutputTupleValue[] }
  | { readonly kind: 'truncate'; readonly xid?: number; readonly relations: readonly PgOutputRelation[]; readonly cascade: boolean; readonly restartIdentity: boolean }
  | { readonly kind: 'logicalMessage'; readonly xid?: number; readonly flags: number; readonly lsn: bigint; readonly transactional: boolean; readonly prefix: string; readonly content: Buffer }
  | { readonly kind: 'streamStart'; readonly xid: number; readonly firstSegment: boolean }
  | { readonly kind: 'streamStop' }
  | { readonly kind: 'streamCommit'; readonly xid: number; readonly flags: number; readonly commitLsn: bigint; readonly endLsn: bigint; readonly commitTime: bigint }
  | { readonly kind: 'streamAbort'; readonly xid: number; readonly subXid: number; readonly abortLsn?: bigint; readonly abortTime?: bigint }
  | { readonly kind: 'beginPrepare'; readonly prepareLsn: bigint; readonly endLsn: bigint; readonly prepareTime: bigint; readonly xid: number; readonly gid: string }
  | { readonly kind: 'prepare'; readonly flags: number; readonly prepareLsn: bigint; readonly endLsn: bigint; readonly prepareTime: bigint; readonly xid: number; readonly gid: string }
  | { readonly kind: 'commitPrepared'; readonly flags: number; readonly commitLsn: bigint; readonly endLsn: bigint; readonly commitTime: bigint; readonly xid: number; readonly gid: string }
  | { readonly kind: 'rollbackPrepared'; readonly flags: number; readonly prepareEndLsn: bigint; readonly rollbackEndLsn: bigint; readonly prepareTime: bigint; readonly rollbackTime: bigint; readonly xid: number; readonly gid: string }
  | { readonly kind: 'streamPrepare'; readonly flags: number; readonly prepareLsn: bigint; readonly endLsn: bigint; readonly prepareTime: bigint; readonly xid: number; readonly gid: string };

export type PgOutputReplicationEvent =
  | { readonly kind: 'pgoutput'; readonly walStart: bigint; readonly walEnd: bigint; readonly serverTime: bigint; readonly message: PgOutputMessage }
  | Exclude<ReplicationMessage, { readonly kind: 'xlogData' }>;

export interface PgOutputDecoderOptions {
  readonly encoding?: string;
  readonly protocolVersion?: 1 | 2 | 3 | 4;
  readonly streaming?: boolean | 'parallel';
  readonly twoPhase?: boolean;
}

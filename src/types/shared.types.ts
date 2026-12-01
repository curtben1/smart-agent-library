import { VerifiableCredential } from "verifiable-credential-toolkit";

/**
 * JSONata expressions the host evaluates against a task's parsed output before a `synapse_write_path`
 * write, making the destination per record and optionally reshaping what is written.
 *
 * `key_jsonata` is concatenated onto `path` verbatim, so the expression or the `path` has to supply the
 * separator; the bracketed double-quoted form (`'["' & vessel & '"]'`) is the safe one. Only two shapes
 * are accepted: `key_jsonata` alone, or all three fields — the host refuses a body without a schema and
 * a schema without a body. `new_schema` describes the transformed body only, which is a different shape
 * from the agent's own packaged output schema.
 */
export type SynapseWriteAdditionalParseOptions =
    | { key_jsonata: string; body_jsonata?: never; new_schema?: never }
    | { key_jsonata: string; body_jsonata: string; new_schema: object };

/**
 * A destination on the synapse for a copy of a task's output, written by the host in addition to the
 * default output pump. With `additional_parse_options` the write becomes a keyed collection under
 * `path` rather than a single overwritten key.
 */
export interface SynapseWriteObject {
    synapse_id: string;
    document_id: string;
    path: string;
    additional_parse_options?: SynapseWriteAdditionalParseOptions;
}

/** A file in the task's drive that the host places at `$AFW_TASK_FILES/<name>` before the run starts. */
export interface SuppliedTaskFile {
    drivePath: string;
    name: string;
}

/** The Volt Drive files of one run: files to supply, task-folder globs to copy live, and the post-mortem copy. */
export interface TaskFiles {
    drive: string;
    supply?: SuppliedTaskFile[];
    watch?: string[];
    postmortem?: boolean;
}

export interface TrustGrantCredential extends VerifiableCredential {
    credentialSubject: {
        "issuer-did": string;
        "public-key": string;
        actions?: string[];
    };
}

export interface TrustGrantRequest {
    issuerDid: string;
    publicKey: string;
    actions?: string[];
    validUntil?: string;
}

export interface SignedTaskCredential extends VerifiableCredential {
    credentialSubject: {
        "task-id": string;
        action: "new-task" | "run-task" | "task-version" | "stop-task" | "uninstall-task" | "task-status";
        name?: string;
        location?: string;
        source?: string;
        "task_finished-indicator"?: string;
        cli_args?: string;
        std_in?: object
        [key: string]: any;
        translation_schema?: object;
        continuous?: boolean;
        outer_output_pump_location?: string;
        output_pump_root?: string;
        synapse_write_path?: SynapseWriteObject;
        execute_after_timestamp_ms?: number;
        target_host?: string;
        traceparent?: string;
        datapointTraces?: boolean;
        input_field_mappings?: FieldMappings;
        output_field_mappings?: FieldMappings;
        files?: TaskFiles;
    };
}

export type FieldMappings = Record<string, string>;

/**
 * The outcome of checking a `target_host` against the `hostList` before publishing a targeted task.
 * Only `"usable"` means the named host is live and able to run the task; every other status names a
 * condition that would leave a targeted task queued forever, because no other host will take it.
 */
export type TargetHostValidation =
    | { status: "usable"; targetHost: string }
    | { status: "host-list-unavailable"; targetHost: string }
    | { status: "unknown-host"; targetHost: string }
    | { status: "stale-host"; targetHost: string; lastSeen?: string; millisecondsSinceLastSeen?: number }
    | {
        status: "runtime-unsupported";
        targetHost: string;
        requiredRuntimes: string[];
        hostRuntimes: string[];
    };

export interface SignedTaskCredentialWrapper {
    credential: SignedTaskCredential;
    assigned?: string;
}

export interface HostInfo {
    runtimes?: string[];
    lastSeen?: string;
    assignedTasks?: string[];
}

declare module "yjs" {
    interface Doc {
        _syncWaitPromise?: Promise<void>;
    }
}
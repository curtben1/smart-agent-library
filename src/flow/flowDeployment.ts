import type { FieldMappings, SynapseWriteObject } from "../types/shared.types.js";
import type {
    AdditionalParseOptions,
    Agent,
    AuthoredJsonSchema,
    DeployedFlowAgent,
    FlowDeploymentConnection,
    FlowDeploymentEvent,
    FlowDeploymentOptions,
    FlowDeploymentPlan,
    FlowDeploymentResult,
    FlowDocument,
    FlowTaskList,
    InputSource,
    OutputLocation,
    RootType,
    SemanticFlowExport,
    SynapseDocumentRoot,
    TranslationSchema
} from "../types/flow.types.js";
import { waitWithDeadline } from "../delivery/deadline.js";
import type { PublishedTaskEntry } from "../delivery/taskDelivery.js";
import { taskCredentialPublishers } from "./taskCredentialPublishers.js";
import { watchForTaskListEntry, type ObservedTaskListEntry, type PublishedTaskAction } from "./taskListEntryWatching.js";

const DEFAULT_PUBLISH_TIMEOUT_SECONDS = 60;
const DEFAULT_INSTALL_SOURCE = "http";

const SHARED_TYPE_BY_ROOT_TYPE: Record<RootType, SynapseDocumentRoot["type"]> = {
    "Y.Map": "map",
    "Y.Array": "array",
    "Y.Text": "text"
};

const PERMISSIVE_MAP_SCHEMA = { type: "object", additionalProperties: true };

export class TaskIdInUseError extends Error {
    problems: string[];

    constructor(problems: string[]) {
        super(`the flow names task ids that are in use:\n${problems.map(problem => `  ${problem}`).join("\n")}`);
        this.name = "TaskIdInUseError";
        this.problems = problems;
    }
}

/**
 * Returns what {@link deploySemanticFlow} would do with the same flow and options, and writes
 * nothing. The agents keep the order of `flow.agents`.
 */
export function planSemanticFlowDeployment(
    flow: SemanticFlowExport,
    options: FlowDeploymentOptions = {}
): FlowDeploymentPlan {
    return {
        flow,
        documentsToCreate: documentsToCreate(flow, options),
        agents: flow.agents.map(agent => ({
            name: agent.name,
            taskId: agent.id,
            runtime: agent.runtime,
            executionMode: agent.executionMode
        }))
    };
}

/**
 * Creates the documents of a flow, then installs every agent, then starts every agent. Each agent goes
 * to the task list of its own runtime, under the task id the flow gives it. Each step is reported
 * through `onProgress` once it is on the synapse.
 *
 * Rejects with a {@link TaskIdInUseError}, and writes nothing, when two agents share a task id or when
 * a task id already has an entry on the task list of its agent's runtime. Otherwise rejects at the
 * first step that fails, with a message that names the step, the document or agent, and the cause.
 * The steps that succeeded before it stay in place.
 */
export async function deploySemanticFlow(
    connection: FlowDeploymentConnection,
    flow: SemanticFlowExport,
    options: FlowDeploymentOptions = {}
): Promise<FlowDeploymentResult> {
    const taskIdProblems = findTaskIdsInUse(connection, flow);
    if (taskIdProblems.length > 0) throw new TaskIdInUseError(taskIdProblems);

    const reportProgress = options.onProgress ?? (() => undefined);
    const createdDocumentIds: string[] = [];
    const publishedEntries: PublishedTaskEntry[] = [];

    for (const flowDocument of documentsToCreate(flow, options)) {
        await createFlowDocument(connection, flowDocument, options);
        createdDocumentIds.push(flowDocument.id);
        reportProgress(documentCreatedEvent(flowDocument));
    }
    for (const agent of flow.agents) {
        publishedEntries.push(await installAgent(connection, agent, options));
        reportProgress(agentEvent("agentInstalled", agent));
    }
    for (const agent of flow.agents) {
        publishedEntries.push(await startAgent(connection, agent, options));
        reportProgress(agentEvent("agentStarted", agent));
    }

    return { agents: flow.agents.map(deployedAgent), createdDocumentIds, publishedEntries };
}

function findTaskIdsInUse(connection: FlowDeploymentConnection, flow: SemanticFlowExport): string[] {
    const sharedTaskIdProblems = findSharedTaskIds(flow.agents)
        .map(taskId => `task id ${taskId} is given to more than one agent`);
    const listedTaskIdProblems = flow.agents
        .filter(agent => isOnTaskList(connection.taskListFor(agent.runtime), agent.id))
        .map(agent => `task id ${agent.id} of ${agent.name} is already on the ${agent.runtime} task list`);
    return [...sharedTaskIdProblems, ...listedTaskIdProblems];
}

function findSharedTaskIds(agents: Agent[]): string[] {
    const seenTaskIds = new Set<string>();
    const sharedTaskIds = new Set<string>();
    for (const agent of agents) {
        if (seenTaskIds.has(agent.id)) sharedTaskIds.add(agent.id);
        seenTaskIds.add(agent.id);
    }
    return Array.from(sharedTaskIds);
}

function isOnTaskList(taskList: FlowTaskList, taskId: string): boolean {
    for (const entry of taskList.entries.values()) {
        if (entry?.credential?.credentialSubject?.["task-id"] === taskId) return true;
    }
    return false;
}

function documentsToCreate(flow: SemanticFlowExport, options: FlowDeploymentOptions): FlowDocument[] {
    return flow.documents.filter(flowDocument => options.createsEveryDocument || flowDocument.requiresInitialisation);
}

async function createFlowDocument(
    connection: FlowDeploymentConnection,
    flowDocument: FlowDocument,
    options: FlowDeploymentOptions
): Promise<void> {
    await describeFailureAs(`could not create document ${flowDocument.id} on ${flowDocument.synapseId}`, () =>
        connection.registerDocumentRoots(flowDocument.synapseId, flowDocument.id, [
            documentRoot(flowDocument, options.enforcesContentSchema ?? false)
        ]));
}

function documentRoot(flowDocument: FlowDocument, enforcesContentSchema: boolean): SynapseDocumentRoot {
    return {
        name: flowDocument.rootTypeName,
        type: SHARED_TYPE_BY_ROOT_TYPE[flowDocument.rootType],
        jsonSchema: JSON.stringify(rootSchema(flowDocument, enforcesContentSchema))
    };
}

/**
 * Returns the JSON schema to register against the root of a document. A permissive root accepts any
 * entry. Enforcement of the content schema makes the volt refuse an entry that the schema refuses.
 */
function rootSchema(flowDocument: FlowDocument, enforcesContentSchema: boolean): object {
    if (flowDocument.rootType === "Y.Text") return { type: "string" };

    const contentSchema = specifiedContentSchema(flowDocument);
    if (!enforcesContentSchema || !contentSchema) {
        return flowDocument.rootType === "Y.Array" ? { type: "array" } : PERMISSIVE_MAP_SCHEMA;
    }

    return flowDocument.rootType === "Y.Array"
        ? { type: "array", items: contentSchema }
        : { type: "object", additionalProperties: contentSchema };
}

function specifiedContentSchema(flowDocument: FlowDocument): AuthoredJsonSchema | null {
    return flowDocument.contentSchema.state === "specified" ? flowDocument.contentSchema.schema : null;
}

async function installAgent(
    connection: FlowDeploymentConnection,
    agent: Agent,
    options: FlowDeploymentOptions
): Promise<PublishedTaskEntry> {
    return describeFailureAs(`could not install ${agent.name} as task ${agent.id} on the ${agent.runtime} task list`, () => {
        const taskList = connection.taskListFor(agent.runtime);
        return publishAndAwaitEntry(taskList, agent, "new-task", options, () =>
            taskCredentialPublishers.installTask({
                taskID: agent.id,
                taskName: agent.name,
                taskLocation: agent.marketplaceLink,
                sourceType: options.installSource ?? DEFAULT_INSTALL_SOURCE,
                taskList: taskList.document,
                ...executeAfterField(options),
                ...targetHostFields(connection, options)
            }));
    });
}

async function startAgent(
    connection: FlowDeploymentConnection,
    agent: Agent,
    options: FlowDeploymentOptions
): Promise<PublishedTaskEntry> {
    return describeFailureAs(`could not start ${agent.name} as task ${agent.id} on the ${agent.runtime} task list`, () => {
        const taskList = connection.taskListFor(agent.runtime);
        return publishAndAwaitEntry(taskList, agent, "run-task", options, () =>
            taskCredentialPublishers.startTask({
                taskID: agent.id,
                taskList: taskList.document,
                continuous: agent.executionMode === "continuous",
                ...optionalField("cli_args", options.taskCommandLineArguments),
                ...optionalField("std_in", toStandardInput(agent.inputSource)),
                ...optionalField("synapse_write_path", toSynapseWritePath(agent.outputLocation)),
                ...optionalField("output_pump_root", agent.outputLocation?.outputPumpRoot),
                ...(agent.datapointTraces ? { datapointTraces: true } : {}),
                ...optionalField("input_field_mappings", toFieldMappings(agent.inputTranslationSchema)),
                ...optionalField("output_field_mappings", toFieldMappings(agent.outputTranslationSchema)),
                ...optionalField("files", agent.files),
                ...executeAfterField(options)
            }));
    });
}

/**
 * Publishes, and resolves with the published entry once it is on the task list. The publish functions
 * return before the volt holds the write, so a caller that stops at the publish can lose it.
 */
async function publishAndAwaitEntry(
    taskList: FlowTaskList,
    agent: Agent,
    action: PublishedTaskAction["action"],
    options: FlowDeploymentOptions,
    publish: () => Promise<void>
): Promise<PublishedTaskEntry> {
    const entryHasAppeared = watchForTaskListEntry(taskList.entries, { taskId: agent.id, action });
    await publish();
    const observedEntry: ObservedTaskListEntry = await waitWithDeadline(
        entryHasAppeared,
        options.publishTimeoutSeconds ?? DEFAULT_PUBLISH_TIMEOUT_SECONDS,
        `the ${action} entry to reach the task list`
    );
    return { ...observedEntry, taskId: agent.id, action, runtime: agent.runtime };
}

async function describeFailureAs<Result>(failedStep: string, work: () => Promise<Result>): Promise<Result> {
    try {
        return await work();
    } catch (stepFailure) {
        const cause = stepFailure instanceof Error ? stepFailure.message : String(stepFailure);
        throw new Error(`${failedStep}: ${cause}`);
    }
}

function executeAfterField(options: FlowDeploymentOptions): { execute_after_timestamp_ms?: number } {
    if (options.executeAfterSeconds === undefined) return {};
    return { execute_after_timestamp_ms: Date.now() + options.executeAfterSeconds * 1000 };
}

function targetHostFields(
    connection: FlowDeploymentConnection,
    options: FlowDeploymentOptions
): { target_host?: string; validate_target_host?: boolean; rootDoc?: FlowDeploymentConnection["rootDocument"] } {
    if (options.targetHostId === undefined) return {};
    return {
        target_host: options.targetHostId,
        validate_target_host: options.validatesTargetHost ?? false,
        rootDoc: connection.rootDocument
    };
}

function optionalField<FieldName extends string, FieldValue>(
    fieldName: FieldName,
    fieldValue: FieldValue | undefined
): Partial<Record<FieldName, FieldValue>> {
    if (fieldValue === undefined) return {};
    return { [fieldName]: fieldValue } as Record<FieldName, FieldValue>;
}

function toFieldMappings(translationSchema: TranslationSchema): FieldMappings | undefined {
    if (translationSchema.length === 0) return undefined;
    return Object.fromEntries(translationSchema.map(entry => [entry.producerKey, entry.consumerKey]));
}

function toStandardInput(inputSource: InputSource | InputSource[] | null): object | undefined {
    if (inputSource === null) return undefined;
    if (Array.isArray(inputSource)) return inputSource.map(toWatchAddress);
    return toWatchAddress(inputSource);
}

function toWatchAddress(inputSource: InputSource): object {
    return {
        synapse_id: inputSource.synapseId,
        document_id: inputSource.documentId,
        path: inputSource.path
    };
}

function toSynapseWritePath(outputLocation: OutputLocation | null): SynapseWriteObject | undefined {
    if (!outputLocation || outputLocation.path === undefined) return undefined;

    return {
        synapse_id: outputLocation.synapseId,
        document_id: outputLocation.documentId,
        path: outputLocation.path,
        ...toParseOptionsField(outputLocation.additionalParseOptions)
    };
}

function toParseOptionsField(
    parseOptions: AdditionalParseOptions | undefined
): Pick<SynapseWriteObject, "additional_parse_options"> {
    if (!parseOptions) return {};
    if (parseOptions.bodyJsonata === undefined) {
        return { additional_parse_options: { key_jsonata: parseOptions.keyJsonata } };
    }

    return {
        additional_parse_options: {
            key_jsonata: parseOptions.keyJsonata,
            body_jsonata: parseOptions.bodyJsonata,
            new_schema: parseOptions.newSchema
        }
    };
}

function documentCreatedEvent(flowDocument: FlowDocument): FlowDeploymentEvent {
    return {
        kind: "documentCreated",
        synapseId: flowDocument.synapseId,
        documentId: flowDocument.id,
        rootTypeName: flowDocument.rootTypeName
    };
}

function agentEvent(kind: "agentInstalled" | "agentStarted", agent: Agent): FlowDeploymentEvent {
    return { kind, agentName: agent.name, taskId: agent.id, runtime: agent.runtime };
}

function deployedAgent(agent: Agent): DeployedFlowAgent {
    return { name: agent.name, taskId: agent.id, runtime: agent.runtime };
}

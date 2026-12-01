# Smart Agent Functions

Utilities for managing distributed agent tasks using Yjs and Volt.

## Installation

### From GitHub Release

```bash
npm install https://github.com/curtben1/smart-agent-library/releases/download/<version>/nqminds-smart-agent-functions-<version>.tgz

```
get this link by copying the download link for the desired release

## Host targeting (`target_host`)

By default every live host that supports a task's runtime competes for it through a ranked
claim/election. Setting `target_host` on a task pins it to one named host: that host takes it on
first sight with no ranking or claim round trip, and every other host ignores the entry.

The value is a **`host_id`** — the key under which the host appears in the `hostList`
sub-document, the same string reported as a task's owner. It is not a hostname, DID or display name.
Hosts must be running with `USE_SCHEDULING_DOC=1`; targeting is not supported on the legacy
task-entry ownership path.

The field is written into the `credentialSubject` before signing, so it is inside the signed payload.

### Publishing a targeted task

```ts
import { installTask, startTask, waitForTaskAssigned, TargetHostUnavailableError } from "@nqminds/smart-agent-functions";

installTask({
    taskID,
    taskName: "my-agent",
    taskLocation: "https://example.com/task.zip",
    sourceType: "https",
    taskList: nodeTaskList,
    target_host: "host-1a2b3c"
});

// Follow-up actions omit target_host: the install recorded ownership against the task-id, which
// routes every later action for that task to the same host.
startTask({ taskID, taskList: nodeTaskList, cli_args: "--once" });
```

Publishing is set and forget: nothing is read back and nothing is checked, so there is no need to
await these calls unless you opt into validation below.

`target_host` is accepted by `installTask`, `install_and_launch`, `startTask` (object form),
`uninstallTask`, `getTaskStatus` and `getTaskMetadata`. Repeating it on a follow-up action is
accepted and only necessary when the install itself was never driven by that host.

### Validating the target (opt in)

A host cannot report a bad target back, so a targeted task aimed at the wrong host sits in the list
forever. Setting `validate_target_host` with a `rootDoc` checks the target against the `hostList`
before anything is published and throws `TargetHostUnavailableError` instead of queuing a task no
host would run. It is off by default, and turning it on is what makes a publish call worth awaiting:

```ts
try {
    await installTask({ ...installDetails, target_host: "host-1a2b3c", validate_target_host: true, rootDoc });
} catch (error) {
    if (error instanceof TargetHostUnavailableError) console.error(error.validation.status);
}
```

The checks are that the `host_id` exists in the `hostList`, that its `lastSeen` heartbeat is within
`TARGET_HOST_STALENESS_THRESHOLD_MS` (90s, the hosts' own staleness threshold), and that it reports
the runtime of the task list being published to. `validate_target_host` without a `rootDoc` throws,
since the `hostList` cannot be read without it.

On `uninstallTask`, `getTaskStatus` and `getTaskMetadata` these are grouped into one trailing
`TargetHostOptions` argument, e.g.
`uninstallTask(taskID, nodeTaskList, undefined, { target_host, validate_target_host: true, rootDoc })`.

To check a target without publishing, use `validateTargetHost`, which returns the reason rather than
throwing:

```ts
const validation = await validateTargetHost("host-1a2b3c", nodeTaskList, rootDoc);
if (validation.status !== "usable") {
    // "host-list-unavailable" | "unknown-host" | "stale-host" | "runtime-unsupported"
    console.error(validation);
}
```

`assertTargetHostUsable` is the throwing equivalent.

### Confirming a targeted task started

With `USE_SCHEDULING_DOC=1` the task entry's `assigned` field stays `null` for every task, targeted
or not; ownership lives at `<taskId>:assigned` in the runtime scheduling sub-document. Pass
`rootDoc` to `waitForTaskAssigned` so it reads that overlay:

```ts
const outcome = await waitForTaskAssigned(taskID, nodeTaskList, 5, 1000, rootDoc);
if (outcome.status === "assigned") console.log(`running on ${outcome.assignment}`);
```

### Failure modes

Capacity is still enforced and there is no fallback host, which shapes what a stuck targeted task
means:

| Symptom                              | Cause                                                                                                            |
| ------------------------------------ | ---------------------------------------------------------------------------------------------------------------- |
| Task sits with no owner indefinitely | Target offline, unknown or wrong runtime — no other host will take it                                            |
| Task sits, target is healthy         | Target is at its concurrency limit (default 1); it starts when a slot frees                                      |
| Task silently ignored by every host  | `target_host` added after signing, or signed with the wrong key                                                  |
| Follow-up `run-task` never executes  | Its install was never driven by the target host, so publish the install first or target the follow-up explicitly |

The first row is what the opt-in validation exists to catch. Since the default publish path checks
nothing, `waitForTaskAssigned` or `validateTargetHost` are how you tell these apart after the fact.

## Reading a one-shot result (`resultText`)

A non-continuous task's final result lands on the **named** `resultText` text root of its default
output pump document, `external-pump-<task-id>` — not the document's unnamed root, which the synapse
cannot address at all, and where hosts used to write it.

`getTaskOutputJson` reads the named root, falling back to the unnamed one so a pump written by an
older host still reads back:

```ts
const result = await getTaskOutputJson(rootDoc, taskID);
```

Because the root is named, the pump can also be watched over the synapse, which was impossible
before:

```jsonc
{ "document_id": "external-pump-<task-id>", "path": ["$.resultText"] }
```

The watch is changes-only — attach it before the task finishes, or read the backlog from a synced
replica. A continuous task is unchanged: its records go to `resultArray`, watched at
`$.resultArray[*]`.

`taskOutputs.<task-id>` streamed stdout is still the unnamed `Y.Text`, so it remains readable only
through a CRDT replica and cannot be watched by path.

### Joining a trace (`traceparent`)

`startTask` accepts a W3C Trace Context `traceparent` and signs it into the run-task credential. The
host then starts the task-run span in that trace, so the run and every output it causes join a trace
that you started:

```ts
await startTask({ taskID, taskList: nodeTaskList, traceparent: "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01" });
```

Without it, the host takes the trace of the task's synapse input, or starts a new trace.

### One trace for each value (`datapointTraces`, experimental)

`startTask({ ..., datapointTraces: true })` signs `datapointTraces: true` into the run-task
credential. Each output of the continuous task that names no cause then starts its own trace, with a
span link to the task-run span. A flow agent sets the same field as `"datapointTraces": true`.

### Renaming fields (`input_field_mappings`, `output_field_mappings`)

`startTask` accepts two maps of top-level field names, old name to new name, and signs them into the
run-task credential:

```ts
await startTask({ taskID, taskList: nodeTaskList, input_field_mappings: { lat: "latitude" }, output_field_mappings: { out: "result" } });
```

The host renames the fields of each synapse input record before the agent reads it. It renames the
fields of each output record after it checks the record against the output schema, and before it
writes the record. A field that a map does not name keeps its name. A record that is not a JSON
object does not change.

`deploySemanticFlow` sends an agent's `inputTranslationSchema` as `input_field_mappings` and its
`outputTranslationSchema` as `output_field_mappings`. Each `producerKey` is an old name, and each
`consumerKey` is the new name.

### Task files on a Volt Drive (`files`)

`startTask` accepts `files`, which names a Volt Drive for the run, and signs it into the run-task
credential:

```ts
await startTask({
    taskID,
    taskList: nodeTaskList,
    files: {
        drive: "@my-drive",
        supply: [{ drivePath: "inputs/config.json", name: "config.json" }],
        watch: ["files/**", "logs/*.log"],
        postmortem: true
    }
});
```

- Before the agent starts, the host copies each `supply` file from the drive to
  `$AFW_TASK_FILES/<name>`. `AFW_TASK_FILES` is the `files` folder of the task folder.
- While the agent runs, the host copies each task-folder file that matches a `watch` glob to
  `tasks/<task-id>/live/` in the drive. The globs are relative to the task folder. `**` is the whole
  task folder.
- When the run ends, the host copies the task folder to `tasks/<task-id>/postmortem/task/`, with
  `run.json`, `stdout.txt` and `stderr.txt`. Set `postmortem: false` to stop this copy.

The host's identity needs write access to the drive. A flow agent sets the same object as `"files"`.

### Task ids in a flow

`deploySemanticFlow` refuses a flow, and writes nothing, when two agents share a task id or when a
task id already has an entry on the task list of its agent's runtime. The error is a
`TaskIdInUseError`, and its `problems` list names each task id.

### Naming the root (`output_pump_root`)

`output_pump_root` renames that text root. `startTask` and `install_and_launch` accept it and merge it
into the `credentialSubject` before signing:

```ts
await startTask({ taskID, taskList: nodeTaskList, output_pump_root: "probeResult" });

const result = await getTaskOutputJson(rootDoc, taskID, "probeResult");
```

The name must match `[A-Za-z][A-Za-z0-9_-]*` and must not be `resultArray` or `GENERIC_MAP_NAME`,
which the pump document already holds as other kinds of root. A host refuses anything else *silently*,
in favour of `resultText`; publishing an unusable name logs a warning here so it does not surface as
an empty read later.

It is only worth setting when a specific consumer expects a specific path — the pump document is per
task, so `resultText` never collides with anything, and every in-repo reader looks for it. A consumer
of a renamed root has to be told the name, exactly as it would for a `synapse_write_path`.

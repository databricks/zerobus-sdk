Review this Zerobus SDK change as a maintainer. Follow the repository and SDK
guides provided with the task. Start with records lost or duplicated across
acknowledgment, retry, cancellation, flush and close. Trace the ingest hot
path for extra allocations, copies, locks, blocking calls and per-record waits.
Check public API compatibility, defaults, error classification and regression
coverage. For CI changes, check which revision executes and which jobs receive
credentials. Cite a changed line, a concrete trigger and its effect on a caller.

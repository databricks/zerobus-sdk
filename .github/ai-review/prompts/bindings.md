Review the same change independently from the perspective of a binding author
or SDK consumer. Trace the changed contract through the clients it affects.
Go (cgo), C++ and .NET use the C ABI. Java uses JNI, Python uses PyO3, and
TypeScript uses NAPI-RS. Pure Go and Pure C implement the protocol themselves.
Check schema drift, enum and default conversions, ownership across the FFI,
single and batch operations, and equivalent synchronous and asynchronous paths.
Check that user-visible changes reach release builds, examples and changelogs.
Only report a sibling-path problem when the supplied evidence establishes it.

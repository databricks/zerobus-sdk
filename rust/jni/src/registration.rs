//! Register JNI entry points against the package that loaded this library.

use jni::objects::{JObject, JObjectArray, JString, JValue};
use jni::{JNIEnv, NativeMethod};
use std::ffi::c_void;
use std::sync::OnceLock;

struct NativeRegistration {
    class_name: &'static str,
    rust_function: &'static str,
    function_pointer: usize,
}

macro_rules! class_methods {
    ($class_name:literal => [$($function:path),+ $(,)?]) => {
        vec![$(NativeRegistration {
            class_name: $class_name,
            rust_function: stringify!($function),
            function_pointer: $function as *const () as usize,
        }),+]
    };
}

fn native_registrations() -> Vec<NativeRegistration> {
    let mut registrations = class_methods!("NativeLoader" => [
        crate::Java_com_databricks_zerobus_NativeLoader_nativeAbiVersion,
    ]);
    registrations.extend(class_methods!("ZerobusSdk" => [
        crate::Java_com_databricks_zerobus_ZerobusSdk_nativeCreate,
        crate::Java_com_databricks_zerobus_ZerobusSdk_nativeCreateWithConnectionPerStream,
        crate::Java_com_databricks_zerobus_ZerobusSdk_nativeCreateWithOptions,
        crate::Java_com_databricks_zerobus_ZerobusSdk_nativeCreateNoTls,
        crate::Java_com_databricks_zerobus_ZerobusSdk_nativeDestroy,
        crate::Java_com_databricks_zerobus_ZerobusSdk_nativeGetToken,
        crate::Java_com_databricks_zerobus_ZerobusSdk_nativeCreateStream,
        crate::Java_com_databricks_zerobus_ZerobusSdk_nativeCreateStreamWithHeadersProvider,
        crate::Java_com_databricks_zerobus_ZerobusSdk_nativeCreateStreamWithFederatedAuth,
        crate::Java_com_databricks_zerobus_ZerobusSdk_nativeCreateStreamWithPat,
        crate::Java_com_databricks_zerobus_ZerobusSdk_nativeCreatePersistentStream,
        crate::Java_com_databricks_zerobus_ZerobusSdk_nativeCreateArrowStream,
        crate::Java_com_databricks_zerobus_ZerobusSdk_nativeCreateArrowStreamWithHeadersProvider,
        crate::Java_com_databricks_zerobus_ZerobusSdk_nativeCreateArrowStreamWithFederatedAuth,
    ]));
    registrations.extend(class_methods!("BaseZerobusStream" => [
        crate::Java_com_databricks_zerobus_BaseZerobusStream_nativeDestroy,
        crate::Java_com_databricks_zerobus_BaseZerobusStream_nativeIngestRecord,
        crate::Java_com_databricks_zerobus_BaseZerobusStream_nativeIngestRecordOffset,
        crate::Java_com_databricks_zerobus_BaseZerobusStream_nativeIngestRecordsOffset,
        crate::Java_com_databricks_zerobus_BaseZerobusStream_nativeWaitForOffset,
        crate::Java_com_databricks_zerobus_BaseZerobusStream_nativeFlush,
        crate::Java_com_databricks_zerobus_BaseZerobusStream_nativeClose,
        crate::Java_com_databricks_zerobus_BaseZerobusStream_nativeIsClosed,
        crate::Java_com_databricks_zerobus_BaseZerobusStream_nativeGetUnackedRecords,
        crate::Java_com_databricks_zerobus_BaseZerobusStream_nativeGetUnackedBatches,
    ]));
    registrations.extend(class_methods!("BasePersistentStream" => [
        crate::Java_com_databricks_zerobus_BasePersistentStream_nativeDestroy,
        crate::Java_com_databricks_zerobus_BasePersistentStream_nativeStreamId,
        crate::Java_com_databricks_zerobus_BasePersistentStream_nativeResumeWatermark,
        crate::Java_com_databricks_zerobus_BasePersistentStream_nativeIngestRecordOffset,
        crate::Java_com_databricks_zerobus_BasePersistentStream_nativeIngestRecordsOffset,
        crate::Java_com_databricks_zerobus_BasePersistentStream_nativeWaitForOffset,
        crate::Java_com_databricks_zerobus_BasePersistentStream_nativeFlush,
        crate::Java_com_databricks_zerobus_BasePersistentStream_nativeClose,
        crate::Java_com_databricks_zerobus_BasePersistentStream_nativeIsClosed,
    ]));
    registrations.extend(class_methods!("ZerobusArrowStream" => [
        crate::Java_com_databricks_zerobus_ZerobusArrowStream_nativeDestroy,
        crate::Java_com_databricks_zerobus_ZerobusArrowStream_nativeIngestBatch,
        crate::Java_com_databricks_zerobus_ZerobusArrowStream_nativeWaitForOffset,
        crate::Java_com_databricks_zerobus_ZerobusArrowStream_nativeFlush,
        crate::Java_com_databricks_zerobus_ZerobusArrowStream_nativeClose,
        crate::Java_com_databricks_zerobus_ZerobusArrowStream_nativeIsClosed,
        crate::Java_com_databricks_zerobus_ZerobusArrowStream_nativeGetTableName,
        crate::Java_com_databricks_zerobus_ZerobusArrowStream_nativeGetUnackedBatches,
    ]));

    #[cfg(feature = "test-helpers")]
    registrations.extend(class_methods!("NativeTestHelper" => [
        crate::test_helper::Java_com_databricks_zerobus_NativeTestHelper_nativeTestFindClassFromDaemonThread,
        crate::test_helper::Java_com_databricks_zerobus_NativeTestHelper_nativeTestFindClassFromDaemonThreadCached,
        crate::test_helper::Java_com_databricks_zerobus_NativeTestHelper_nativeTestHeadersProviderCallbacks,
        crate::test_helper::Java_com_databricks_zerobus_NativeTestHelper_nativeTestHeadersProviderSerialization,
        crate::test_helper::Java_com_databricks_zerobus_NativeTestHelper_nativeTestPanic,
        crate::test_helper::Java_com_databricks_zerobus_NativeTestHelper_nativeTestBlockOn,
        crate::test_helper::Java_com_databricks_zerobus_NativeTestHelper_nativeTestRunOnRuntimeWorker,
        crate::test_helper::Java_com_databricks_zerobus_NativeTestHelper_nativeTestAckCallbackExceptions,
        crate::test_helper::Java_com_databricks_zerobus_NativeTestHelper_nativeTestAckCallbackOnRuntimeWorker,
        crate::test_helper::Java_com_databricks_zerobus_NativeTestHelper_nativeTestIdpTokenSupplierCallbacks,
        crate::test_helper::Java_com_databricks_zerobus_NativeTestHelper_nativeTestFederatedProviderSupplierError,
        crate::test_helper::Java_com_databricks_zerobus_NativeTestHelper_nativeTestRegisteredMethods,
    ]));

    registrations
}

fn export_symbol(registration: &NativeRegistration) -> &str {
    registration
        .rust_function
        .rsplit("::")
        .next()
        .unwrap()
        .trim()
}

fn java_method_name(registration: &NativeRegistration) -> Result<String, String> {
    let prefix = format!("Java_com_databricks_zerobus_{}_", registration.class_name);
    export_symbol(registration)
        .strip_prefix(&prefix)
        .map(|name| name.replace("_1", "_"))
        .ok_or_else(|| {
            format!(
                "JNI registration function {} does not match class {}",
                export_symbol(registration),
                registration.class_name
            )
        })
}

/// Register all native methods and remember their runtime descriptors for the test helper.
pub(crate) fn register_native_methods(env: &mut JNIEnv, package_name: &str) -> Result<(), String> {
    let registrations = native_registrations();
    let mut class_names = Vec::new();
    for registration in &registrations {
        if !class_names.contains(&registration.class_name) {
            class_names.push(registration.class_name);
        }
    }

    let mut registered_methods = Vec::new();
    for class_name in class_names {
        let class_path = format!("{}/{}", package_name, class_name);
        let class = env
            .find_class(&class_path)
            .map_err(|e| format!("Failed to find native class {}: {}", class_path, e))?;
        let methods = env
            .call_method(
                &class,
                "getDeclaredMethods",
                "()[Ljava/lang/reflect/Method;",
                &[],
            )
            .and_then(|value| value.l())
            .map_err(|e| format!("Failed to inspect native class {}: {}", class_path, e))?;
        let methods = JObjectArray::from(methods);
        let method_count = env
            .get_array_length(&methods)
            .map_err(|e| format!("Failed to list methods on {}: {}", class_path, e))?;
        let class_registrations: Vec<&NativeRegistration> = registrations
            .iter()
            .filter(|registration| registration.class_name == class_name)
            .collect();
        let mut native_methods = Vec::new();
        let mut registered_names = Vec::new();

        for index in 0..method_count {
            let method = env
                .get_object_array_element(&methods, index)
                .map_err(|e| format!("Failed to inspect methods on {}: {}", class_path, e))?;
            let modifiers = env
                .call_method(&method, "getModifiers", "()I", &[])
                .and_then(|value| value.i())
                .map_err(|e| {
                    format!(
                        "Failed to inspect method modifiers on {}: {}",
                        class_path, e
                    )
                })?;
            if modifiers & 0x0100 == 0 {
                continue;
            }

            let name_object = env
                .call_method(&method, "getName", "()Ljava/lang/String;", &[])
                .and_then(|value| value.l())
                .map_err(|e| {
                    format!("Failed to read native method name on {}: {}", class_path, e)
                })?;
            let name_string = JString::from(name_object);
            let method_name: String = env
                .get_string(&name_string)
                .map_err(|e| format!("Failed to read native method name on {}: {}", class_path, e))?
                .into();
            if registered_names.iter().any(|name| name == &method_name) {
                return Err(format!(
                    "Overloaded native method {}.{} needs an explicit registration",
                    class_path, method_name
                ));
            }

            let matching_registration = class_registrations.iter().find(|registration| {
                java_method_name(registration).ok().as_deref() == Some(method_name.as_str())
            });
            let registration = matching_registration.ok_or_else(|| {
                format!(
                    "No JNI registration for native method {}.{}",
                    class_path, method_name
                )
            })?;
            let descriptor = method_descriptor(env, &method).map_err(|e| {
                format!(
                    "Failed to determine JNI descriptor for {}.{}: {}",
                    class_path, method_name, e
                )
            })?;
            native_methods.push(NativeMethod {
                name: method_name.clone().into(),
                sig: descriptor.clone().into(),
                fn_ptr: registration.function_pointer as *mut c_void,
            });
            registered_methods.push(format!("{}#{}{}", class_path, method_name, descriptor));
            registered_names.push(method_name);
        }

        if native_methods.len() != class_registrations.len() {
            let missing = class_registrations
                .iter()
                .filter_map(|registration| {
                    java_method_name(registration)
                        .ok()
                        .filter(|name| !registered_names.contains(name))
                })
                .collect::<Vec<_>>();
            return Err(format!(
                "JNI registration table has methods missing from {}: {}",
                class_path,
                missing.join(", ")
            ));
        }

        env.register_native_methods(&class, &native_methods)
            .map_err(|e| {
                format!(
                    "Failed to register native methods for {}: {}",
                    class_path, e
                )
            })?;
    }

    REGISTERED_METHODS
        .set(registered_methods)
        .map_err(|_| "Native methods already registered".to_string())
}

fn method_descriptor(env: &mut JNIEnv, method: &JObject) -> Result<String, String> {
    let return_type = env
        .call_method(method, "getReturnType", "()Ljava/lang/Class;", &[])
        .and_then(|value| value.l())
        .map_err(|e| e.to_string())?;
    let parameter_types = env
        .call_method(method, "getParameterTypes", "()[Ljava/lang/Class;", &[])
        .and_then(|value| value.l())
        .map_err(|e| e.to_string())?;
    let method_type = env
        .call_static_method(
            "java/lang/invoke/MethodType",
            "methodType",
            "(Ljava/lang/Class;[Ljava/lang/Class;)Ljava/lang/invoke/MethodType;",
            &[
                JValue::Object(&return_type),
                JValue::Object(&parameter_types),
            ],
        )
        .and_then(|value| value.l())
        .map_err(|e| e.to_string())?;
    let descriptor = env
        .call_method(
            &method_type,
            "toMethodDescriptorString",
            "()Ljava/lang/String;",
            &[],
        )
        .and_then(|value| value.l())
        .map_err(|e| e.to_string())?;
    let descriptor = JString::from(descriptor);
    env.get_string(&descriptor)
        .map(|value| value.into())
        .map_err(|e| e.to_string())
}

static REGISTERED_METHODS: OnceLock<Vec<String>> = OnceLock::new();

pub(crate) fn registered_native_methods() -> &'static [String] {
    REGISTERED_METHODS
        .get()
        .map(Vec::as_slice)
        .unwrap_or_default()
}

#[cfg(test)]
pub(crate) fn contains_export(symbol: &str) -> bool {
    native_registrations()
        .iter()
        .any(|registration| export_symbol(registration) == symbol)
}

#[cfg(test)]
pub(crate) fn java_declares_native_export(symbol: &str) -> bool {
    let Some(symbol) = symbol.strip_prefix("Java_com_databricks_zerobus_") else {
        return false;
    };
    let Some((class_name, method_name)) = symbol.split_once('_') else {
        return false;
    };
    let source_path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../java/src/main/java/com/databricks/zerobus")
        .join(format!("{}.java", class_name));
    let Ok(source) = std::fs::read_to_string(source_path) else {
        return false;
    };
    let method_declaration = format!("{}(", method_name.replace("_1", "_"));
    source.lines().any(|line| {
        let line = line.trim();
        !line.starts_with("//") && line.contains("native") && line.contains(&method_declaration)
    })
}

#[cfg(test)]
mod tests {
    use super::{
        export_symbol, java_declares_native_export, java_method_name, native_registrations,
    };

    #[test]
    fn registration_names_match_java_native_methods() {
        for registration in native_registrations() {
            let method_name = java_method_name(&registration).unwrap();
            assert!(!method_name.is_empty());
            assert!(
                java_declares_native_export(export_symbol(&registration)),
                "{} has no matching Java native method",
                export_symbol(&registration)
            );
        }
    }
}

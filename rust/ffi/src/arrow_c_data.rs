//! C-specific Arrow C Data ABI marker types and boundary tests.

/// Opaque C ABI view of a canonical Arrow C Data Interface ArrowArray.
#[repr(C)]
pub struct CArrowArray {
    _private: [u8; 0],
}

/// Opaque C ABI view of a canonical Arrow C Data Interface ArrowSchema.
#[repr(C)]
pub struct CArrowSchema {
    _private: [u8; 0],
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    use arrow_array::{Array, ArrayRef, Int32Array, StructArray};
    use arrow_schema::{Field, Schema};
    use databricks_zerobus_ingest_sdk::internal::arrow_c_data::{FFI_ArrowArray, FFI_ArrowSchema};

    use crate::{
        zerobus_arrow_stream_ingest_c_data, zerobus_arrow_stream_ingest_c_data_async, CArrowArray,
        CArrowSchema, CResult, ZEROBUS_ERROR_INVALID_ARGUMENT, ZEROBUS_ERROR_INVALID_POINTER,
    };

    struct CountingRelease {
        inner_release: Option<unsafe extern "C" fn(*mut FFI_ArrowArray)>,
        inner_private_data: *mut std::ffi::c_void,
        releases: Arc<AtomicUsize>,
    }

    unsafe extern "C" fn counting_release(array: *mut FFI_ArrowArray) {
        let array = unsafe { &mut *array };
        let state = unsafe { Box::from_raw(array.private_data().cast::<CountingRelease>()) };
        unsafe {
            array.set_release(state.inner_release);
            array.set_private_data(state.inner_private_data);
        }
        state.releases.fetch_add(1, Ordering::SeqCst);
        if let Some(release) = state.inner_release {
            unsafe { release(array) };
        }
    }

    fn count_releases(array: &mut FFI_ArrowArray, releases: Arc<AtomicUsize>) {
        let state = Box::new(CountingRelease {
            inner_release: array.release(),
            inner_private_data: array.private_data(),
            releases,
        });
        unsafe {
            array.set_release(Some(counting_release));
            array.set_private_data(Box::into_raw(state).cast());
        }
    }

    fn export_batch(
        schema: &Schema,
        columns: Vec<ArrayRef>,
        releases: Arc<AtomicUsize>,
    ) -> (FFI_ArrowArray, FFI_ArrowSchema) {
        let struct_array = StructArray::new(schema.fields().clone(), columns, None);
        let mut array = FFI_ArrowArray::new(&struct_array.to_data());
        count_releases(&mut array, releases);
        let schema = FFI_ArrowSchema::try_from(schema).unwrap();
        (array, schema)
    }

    #[test]
    fn ffi_consumes_array_and_schema_before_stream_validation() {
        use std::ptr;

        let schema = Schema::new(vec![Field::new("id", arrow_schema::DataType::Int32, false)]);
        let releases = Arc::new(AtomicUsize::new(0));
        let (mut array, mut schema_ffi) = export_batch(
            &schema,
            vec![Arc::new(Int32Array::from(vec![1]))],
            Arc::clone(&releases),
        );
        let mut result = CResult::success();

        let offset = zerobus_arrow_stream_ingest_c_data(
            ptr::null_mut(),
            (&mut array as *mut FFI_ArrowArray).cast::<CArrowArray>(),
            (&mut schema_ffi as *mut FFI_ArrowSchema).cast::<CArrowSchema>(),
            &mut result,
        );

        assert_eq!(offset, -1);
        assert!(!result.success);
        assert!(array.release().is_none());
        assert!(schema_ffi.release().is_none());
        assert_eq!(releases.load(Ordering::SeqCst), 1);
        crate::zerobus_free_error_message(result.error_message);
    }

    #[test]
    fn ffi_bad_result_size_still_consumes_inputs() {
        let schema = Schema::new(vec![Field::new("id", arrow_schema::DataType::Int32, false)]);
        let releases = Arc::new(AtomicUsize::new(0));
        let (mut array, mut schema_ffi) = export_batch(
            &schema,
            vec![Arc::new(Int32Array::from(vec![1]))],
            Arc::clone(&releases),
        );
        let mut result = CResult::success();
        result.struct_size = 0;
        let offset = zerobus_arrow_stream_ingest_c_data(
            std::ptr::null_mut(),
            (&mut array as *mut FFI_ArrowArray).cast::<CArrowArray>(),
            (&mut schema_ffi as *mut FFI_ArrowSchema).cast::<CArrowSchema>(),
            &mut result,
        );
        assert_eq!(offset, -1);
        assert!(array.release().is_none());
        assert!(schema_ffi.release().is_none());
        assert_eq!(releases.load(Ordering::SeqCst), 1);
        assert_eq!(result.struct_size, 0);
    }

    #[test]
    fn ffi_null_input_does_not_transfer_the_other_input() {
        use std::ptr;

        let schema = Schema::new(vec![Field::new("id", arrow_schema::DataType::Int32, false)]);
        let releases = Arc::new(AtomicUsize::new(0));
        let (mut array, schema_ffi) = export_batch(
            &schema,
            vec![Arc::new(Int32Array::from(vec![1]))],
            Arc::clone(&releases),
        );
        let mut result = CResult::success();

        let offset = zerobus_arrow_stream_ingest_c_data(
            ptr::null_mut(),
            (&mut array as *mut FFI_ArrowArray).cast::<CArrowArray>(),
            ptr::null_mut(),
            &mut result,
        );

        assert_eq!(offset, -1);
        assert!(!result.success);
        assert!(array.release().is_some());
        assert_eq!(releases.load(Ordering::SeqCst), 0);
        drop(array);
        drop(schema_ffi);
        assert_eq!(releases.load(Ordering::SeqCst), 1);
        crate::zerobus_free_error_message(result.error_message);
    }

    // Counts schema releases the way `count_releases` counts array releases.
    struct CountingSchemaRelease {
        inner_release: Option<unsafe extern "C" fn(*mut FFI_ArrowSchema)>,
        inner_private_data: *mut std::ffi::c_void,
        releases: Arc<AtomicUsize>,
    }

    unsafe extern "C" fn counting_schema_release(schema: *mut FFI_ArrowSchema) {
        let schema = unsafe { &mut *schema };
        let state = unsafe { Box::from_raw(schema.private_data().cast::<CountingSchemaRelease>()) };
        unsafe {
            schema.set_release(state.inner_release);
            schema.set_private_data(state.inner_private_data);
        }
        state.releases.fetch_add(1, Ordering::SeqCst);
        if let Some(release) = state.inner_release {
            unsafe { release(schema) };
        }
    }

    fn count_schema_releases(schema: &mut FFI_ArrowSchema, releases: Arc<AtomicUsize>) {
        let state = Box::new(CountingSchemaRelease {
            inner_release: schema.release(),
            inner_private_data: schema.private_data(),
            releases,
        });
        unsafe {
            schema.set_release(Some(counting_schema_release));
            schema.set_private_data(Box::into_raw(state).cast());
        }
    }

    fn export_counting_batch(
        schema: &Schema,
        columns: Vec<ArrayRef>,
        array_releases: Arc<AtomicUsize>,
        schema_releases: Arc<AtomicUsize>,
    ) -> (FFI_ArrowArray, FFI_ArrowSchema) {
        let (array, mut schema) = export_batch(schema, columns, array_releases);
        count_schema_releases(&mut schema, schema_releases);
        (array, schema)
    }

    // The async C Data calls below all fail before they can schedule a task,
    // so the callbacks never run and the counters must stay at zero.
    static ASYNC_CALLBACK_CALLS: AtomicUsize = AtomicUsize::new(0);

    extern "C" fn unused_offset_callback(
        _offset: i64,
        _result: *const CResult,
        _user_data: *mut std::ffi::c_void,
    ) {
        ASYNC_CALLBACK_CALLS.fetch_add(1, Ordering::SeqCst);
    }

    #[test]
    fn ffi_async_bad_result_size_still_consumes_inputs() {
        let schema = Schema::new(vec![Field::new("id", arrow_schema::DataType::Int32, false)]);
        let array_releases = Arc::new(AtomicUsize::new(0));
        let schema_releases = Arc::new(AtomicUsize::new(0));
        let (mut array, mut schema_ffi) = export_counting_batch(
            &schema,
            vec![Arc::new(Int32Array::from(vec![1]))],
            Arc::clone(&array_releases),
            Arc::clone(&schema_releases),
        );
        let mut result = CResult::success();
        result.struct_size = 0;

        let scheduled = zerobus_arrow_stream_ingest_c_data_async(
            std::ptr::null_mut(),
            (&mut array as *mut FFI_ArrowArray).cast::<CArrowArray>(),
            (&mut schema_ffi as *mut FFI_ArrowSchema).cast::<CArrowSchema>(),
            unused_offset_callback,
            std::ptr::null_mut(),
            &mut result,
        );

        assert!(!scheduled);
        assert!(array.release().is_none());
        assert!(schema_ffi.release().is_none());
        assert_eq!(array_releases.load(Ordering::SeqCst), 1);
        assert_eq!(schema_releases.load(Ordering::SeqCst), 1);
        assert_eq!(result.struct_size, 0);
        assert_eq!(ASYNC_CALLBACK_CALLS.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn ffi_async_null_array_leaves_schema_unconsumed() {
        let schema = Schema::new(vec![Field::new("id", arrow_schema::DataType::Int32, false)]);
        let array_releases = Arc::new(AtomicUsize::new(0));
        let schema_releases = Arc::new(AtomicUsize::new(0));
        let (array, mut schema_ffi) = export_counting_batch(
            &schema,
            vec![Arc::new(Int32Array::from(vec![1]))],
            Arc::clone(&array_releases),
            Arc::clone(&schema_releases),
        );
        let mut result = CResult::success();

        let scheduled = zerobus_arrow_stream_ingest_c_data_async(
            std::ptr::null_mut(),
            std::ptr::null_mut(),
            (&mut schema_ffi as *mut FFI_ArrowSchema).cast::<CArrowSchema>(),
            unused_offset_callback,
            std::ptr::null_mut(),
            &mut result,
        );

        assert!(!scheduled);
        assert_eq!(result.error_code, ZEROBUS_ERROR_INVALID_POINTER);
        assert!(
            schema_ffi.release().is_some(),
            "the schema must not be consumed"
        );
        assert_eq!(schema_releases.load(Ordering::SeqCst), 0);
        drop(array);
        drop(schema_ffi);
        assert_eq!(ASYNC_CALLBACK_CALLS.load(Ordering::SeqCst), 0);
        crate::zerobus_free_error_message(result.error_message);
    }

    #[test]
    fn ffi_async_null_schema_leaves_array_unconsumed() {
        let schema = Schema::new(vec![Field::new("id", arrow_schema::DataType::Int32, false)]);
        let array_releases = Arc::new(AtomicUsize::new(0));
        let schema_releases = Arc::new(AtomicUsize::new(0));
        let (mut array, schema_ffi) = export_counting_batch(
            &schema,
            vec![Arc::new(Int32Array::from(vec![1]))],
            Arc::clone(&array_releases),
            Arc::clone(&schema_releases),
        );
        let mut result = CResult::success();

        let scheduled = zerobus_arrow_stream_ingest_c_data_async(
            std::ptr::null_mut(),
            (&mut array as *mut FFI_ArrowArray).cast::<CArrowArray>(),
            std::ptr::null_mut(),
            unused_offset_callback,
            std::ptr::null_mut(),
            &mut result,
        );

        assert!(!scheduled);
        assert_eq!(result.error_code, ZEROBUS_ERROR_INVALID_POINTER);
        assert!(array.release().is_some(), "the array must not be consumed");
        assert_eq!(array_releases.load(Ordering::SeqCst), 0);
        drop(array);
        drop(schema_ffi);
        assert_eq!(ASYNC_CALLBACK_CALLS.load(Ordering::SeqCst), 0);
        crate::zerobus_free_error_message(result.error_message);
    }

    #[test]
    fn ffi_async_released_array_consumes_valid_schema_once() {
        let schema = Schema::new(vec![Field::new("id", arrow_schema::DataType::Int32, false)]);
        let array_releases = Arc::new(AtomicUsize::new(0));
        let schema_releases = Arc::new(AtomicUsize::new(0));
        let (mut array, mut schema_ffi) = export_counting_batch(
            &schema,
            vec![Arc::new(Int32Array::from(vec![1]))],
            Arc::clone(&array_releases),
            Arc::clone(&schema_releases),
        );
        // Release the array before the call, mirroring a caller-side release.
        if let Some(release) = array.release() {
            unsafe { release(&mut array) };
        }
        assert_eq!(array_releases.load(Ordering::SeqCst), 1);
        let mut result = CResult::success();

        let scheduled = zerobus_arrow_stream_ingest_c_data_async(
            std::ptr::null_mut(),
            (&mut array as *mut FFI_ArrowArray).cast::<CArrowArray>(),
            (&mut schema_ffi as *mut FFI_ArrowSchema).cast::<CArrowSchema>(),
            unused_offset_callback,
            std::ptr::null_mut(),
            &mut result,
        );

        assert!(!scheduled);
        assert_eq!(result.error_code, ZEROBUS_ERROR_INVALID_ARGUMENT);
        assert!(
            array.release().is_none(),
            "the released array must still be consumed"
        );
        assert!(
            schema_ffi.release().is_none(),
            "the valid schema must be consumed"
        );
        assert_eq!(array_releases.load(Ordering::SeqCst), 1);
        assert_eq!(schema_releases.load(Ordering::SeqCst), 1);
        assert_eq!(ASYNC_CALLBACK_CALLS.load(Ordering::SeqCst), 0);
        crate::zerobus_free_error_message(result.error_message);
    }

    #[test]
    fn ffi_async_released_schema_consumes_valid_array_once() {
        let schema = Schema::new(vec![Field::new("id", arrow_schema::DataType::Int32, false)]);
        let array_releases = Arc::new(AtomicUsize::new(0));
        let schema_releases = Arc::new(AtomicUsize::new(0));
        let (mut array, mut schema_ffi) = export_counting_batch(
            &schema,
            vec![Arc::new(Int32Array::from(vec![1]))],
            Arc::clone(&array_releases),
            Arc::clone(&schema_releases),
        );
        // Release the schema before the call, mirroring a caller-side release.
        if let Some(release) = schema_ffi.release() {
            unsafe { release(&mut schema_ffi) };
        }
        assert_eq!(schema_releases.load(Ordering::SeqCst), 1);
        let mut result = CResult::success();

        let scheduled = zerobus_arrow_stream_ingest_c_data_async(
            std::ptr::null_mut(),
            (&mut array as *mut FFI_ArrowArray).cast::<CArrowArray>(),
            (&mut schema_ffi as *mut FFI_ArrowSchema).cast::<CArrowSchema>(),
            unused_offset_callback,
            std::ptr::null_mut(),
            &mut result,
        );

        assert!(!scheduled);
        assert_eq!(result.error_code, ZEROBUS_ERROR_INVALID_ARGUMENT);
        assert!(
            array.release().is_none(),
            "the valid array must be consumed"
        );
        assert_eq!(array_releases.load(Ordering::SeqCst), 1);
        assert_eq!(schema_releases.load(Ordering::SeqCst), 1);
        assert_eq!(ASYNC_CALLBACK_CALLS.load(Ordering::SeqCst), 0);
        crate::zerobus_free_error_message(result.error_message);
    }

    #[test]
    fn ffi_async_valid_pair_with_null_stream_consumes_both_once() {
        let schema = Schema::new(vec![Field::new("id", arrow_schema::DataType::Int32, false)]);
        let array_releases = Arc::new(AtomicUsize::new(0));
        let schema_releases = Arc::new(AtomicUsize::new(0));
        let (mut array, mut schema_ffi) = export_counting_batch(
            &schema,
            vec![Arc::new(Int32Array::from(vec![1]))],
            Arc::clone(&array_releases),
            Arc::clone(&schema_releases),
        );
        let mut result = CResult::success();

        let scheduled = zerobus_arrow_stream_ingest_c_data_async(
            std::ptr::null_mut(),
            (&mut array as *mut FFI_ArrowArray).cast::<CArrowArray>(),
            (&mut schema_ffi as *mut FFI_ArrowSchema).cast::<CArrowSchema>(),
            unused_offset_callback,
            std::ptr::null_mut(),
            &mut result,
        );

        assert!(!scheduled);
        assert_eq!(result.error_code, ZEROBUS_ERROR_INVALID_POINTER);
        assert!(array.release().is_none());
        assert!(schema_ffi.release().is_none());
        assert_eq!(array_releases.load(Ordering::SeqCst), 1);
        assert_eq!(schema_releases.load(Ordering::SeqCst), 1);
        assert_eq!(ASYNC_CALLBACK_CALLS.load(Ordering::SeqCst), 0);
        crate::zerobus_free_error_message(result.error_message);
    }
}

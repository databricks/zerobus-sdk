# Builds the Zerobus C FFI static library from the local Rust source and exposes
# it as an imported target `zerobus::ffi`.
#
# Override the prebuilt library and header instead of building from source by
# setting -DZEROBUS_FFI_LIBRARY=<path-to-.a> and -DZEROBUS_FFI_HEADER_DIR=<dir>.
# A prebuilt library must be built with the FFI features below, as the C++
# release bundle's is and the FFI release libraries are from the next FFI
# release on; configure stops with the fix when it can tell the library lacks
# them.

set(ZEROBUS_REPO_ROOT "${CMAKE_CURRENT_SOURCE_DIR}/.." CACHE PATH
    "Path to the zerobus-sdk monorepo root")
set(ZEROBUS_RUST_NIGHTLY_TOOLCHAIN "nightly" CACHE STRING
    "Rust nightly toolchain used for sanitizer builds")
set(ZEROBUS_FFI_CRATE_DIR "${ZEROBUS_REPO_ROOT}/rust/ffi")
set(ZEROBUS_RUST_TARGET_DIR "${ZEROBUS_REPO_ROOT}/rust/target")

# Cargo features of rust/ffi the C++ SDK always needs: pat-auth exports the
# zerobus_sdk_create_stream_with_pat entry point behind the PersonalAccessToken
# create_stream overload (CMakeLists.txt defines ZEROBUS_PAT_AUTH to match).
# Keep in sync with FFI_FEATURES in cpp/Makefile and in
# .github/workflows/release-cpp.yml and release-ffi.yml.
set(_zb_ffi_features "pat-auth")

if(WIN32)
  set(_zb_ffi_lib_name "zerobus_ffi.lib")
else()
  set(_zb_ffi_lib_name "libzerobus_ffi.a")
endif()

# The SDK always calls zerobus_sdk_create_stream_with_pat, so a prebuilt library
# without pat-auth cannot link even for OAuth-only consumers. Stop at configure
# time with the fix rather than an undefined reference at link time. Only stop
# when nm reads the library and finds the FFI's other exports but not this one;
# a library nm cannot inspect (no nm, MSVC, stripped) is left to the linker.
function(_zerobus_check_prebuilt_ffi library)
  if(NOT EXISTS "${library}")
    message(WARNING "Zerobus: prebuilt FFI library ${library} does not exist "
        "yet, so it was not checked for the pat-auth feature the C++ SDK needs.")
    return()
  endif()
  # Re-run this check when the library is replaced.
  set_property(DIRECTORY APPEND PROPERTY CMAKE_CONFIGURE_DEPENDS "${library}")
  if(NOT CMAKE_NM)
    message(STATUS "Zerobus: no nm available, not checking ${library} for pat-auth")
    return()
  endif()
  execute_process(
      COMMAND "${CMAKE_NM}" -g "${library}"
      RESULT_VARIABLE _nm_result
      OUTPUT_VARIABLE _symbols
      ERROR_VARIABLE _nm_error)
  # Defined text symbols; Mach-O prefixes C names with an underscore.
  set(_defined "[ \t][Tt][ \t]+_?")
  set(_eol "\r?(\n|$)")
  if(NOT _nm_result EQUAL 0
     OR NOT _symbols MATCHES "${_defined}zerobus_sdk_create_stream${_eol}")
    if(_nm_result EQUAL 0)
      set(_why "${CMAKE_NM} lists no zerobus_sdk_create_stream")
    else()
      string(STRIP "${_nm_error}" _nm_error)
      set(_why "${CMAKE_NM} exited ${_nm_result}: ${_nm_error}")
    endif()
    message(WARNING "Zerobus: could not read the FFI exports of ${library} "
        "(${_why}), so it was not checked for the pat-auth feature the C++ SDK "
        "needs.")
    return()
  endif()
  if(NOT _symbols MATCHES "${_defined}zerobus_sdk_create_stream_with_pat${_eol}")
    message(FATAL_ERROR "Zerobus: the prebuilt FFI library ${library} was built "
        "without the pat-auth Cargo feature, so it lacks "
        "zerobus_sdk_create_stream_with_pat, which the C++ SDK always links. "
        "Use the FFI archive from the matching C++ release bundle, rebuild it "
        "with `cargo build --release -p zerobus-ffi --features pat-auth`, or "
        "leave ZEROBUS_FFI_LIBRARY unset to build the FFI from source.")
  endif()
endfunction()

add_library(zerobus_ffi STATIC IMPORTED GLOBAL)
add_library(zerobus::ffi ALIAS zerobus_ffi)

if(DEFINED ZEROBUS_FFI_LIBRARY)
  # Use a prebuilt/vendored static library.
  if(NOT DEFINED ZEROBUS_FFI_HEADER_DIR)
    set(ZEROBUS_FFI_HEADER_DIR "${ZEROBUS_FFI_CRATE_DIR}")
  endif()
  set_target_properties(zerobus_ffi PROPERTIES
      IMPORTED_LOCATION "${ZEROBUS_FFI_LIBRARY}"
      INTERFACE_INCLUDE_DIRECTORIES "${ZEROBUS_FFI_HEADER_DIR}")
  message(STATUS "Zerobus: using prebuilt FFI library ${ZEROBUS_FFI_LIBRARY}")
  _zerobus_check_prebuilt_ffi("${ZEROBUS_FFI_LIBRARY}")
else()
  # Build from local Rust source via cargo.
  find_program(CARGO_EXECUTABLE cargo REQUIRED
      DOC "Path to the cargo build tool")

  # asan/tsan instrument the Rust core too (see below); other values (e.g.
  # undefined) fall back to a plain release build.
  if(ZEROBUS_SANITIZE STREQUAL "thread" OR ZEROBUS_SANITIZE STREQUAL "address")
    set(_zb_ffi_instrumented TRUE)
  else()
    set(_zb_ffi_instrumented FALSE)
  endif()

  set(_zb_cargo "${CARGO_EXECUTABLE}")
  set(_zb_cargo_flags "")
  set(_zb_target_dir "${ZEROBUS_RUST_TARGET_DIR}")
  set(_zb_ffi_lib "${ZEROBUS_RUST_TARGET_DIR}/release/${_zb_ffi_lib_name}")
  if(_zb_ffi_instrumented)
    # Instrument the Rust core — otherwise TSan/ASan only watch the thin C++
    # wrapper and miss races/UAF inside the FFI, where the real work runs.
    # -Zsanitizer + -Zbuild-std are nightly-only and need a --target (which
    # relocates the archive under target/<triple>/). The +toolchain argument
    # requires cargo to be the rustup proxy; fail clearly if it is unavailable.
    set(_zb_nightly_arg "+${ZEROBUS_RUST_NIGHTLY_TOOLCHAIN}")
    execute_process(COMMAND "${CARGO_EXECUTABLE}" "${_zb_nightly_arg}" --version
        RESULT_VARIABLE _zb_nightly_rc OUTPUT_QUIET ERROR_QUIET)
    if(NOT _zb_nightly_rc EQUAL 0)
      message(FATAL_ERROR
          "ZEROBUS_SANITIZE=${ZEROBUS_SANITIZE} needs a nightly toolchain with "
          "rust-src via rustup (cargo ${_zb_nightly_arg}). Install: rustup toolchain "
          "install ${ZEROBUS_RUST_NIGHTLY_TOOLCHAIN} --component rust-src")
    endif()
    execute_process(COMMAND "${CARGO_EXECUTABLE}" "${_zb_nightly_arg}" -vV
        OUTPUT_VARIABLE _zb_rustc_v OUTPUT_STRIP_TRAILING_WHITESPACE)
    string(REGEX MATCH "host: ([^\n]+)" _zb_host_match "${_zb_rustc_v}")
    set(_zb_host "${CMAKE_MATCH_1}")
    # Per-sanitizer target dir: the --target output path is the same for asan and
    # tsan, and changing only RUSTFLAGS does not invalidate cargo's cache, so a
    # shared dir would link a stale archive built for the other sanitizer.
    set(_zb_target_dir "${ZEROBUS_RUST_TARGET_DIR}/sanitize-${ZEROBUS_SANITIZE}")
    set(_zb_cargo "${CARGO_EXECUTABLE}" "${_zb_nightly_arg}")
    set(_zb_cargo_flags -Z build-std --target "${_zb_host}"
        --target-dir "${_zb_target_dir}")
    set(_zb_ffi_lib
        "${_zb_target_dir}/${_zb_host}/release/${_zb_ffi_lib_name}")
    message(STATUS
        "Zerobus: building FFI with -Zsanitizer=${ZEROBUS_SANITIZE} "
        "(${ZEROBUS_RUST_NIGHTLY_TOOLCHAIN}, build-std)")
  endif()

  # Instrumented builds pass RUSTFLAGS via the environment so they don't leak
  # into unrelated cargo invocations. MAKEFLAGS/MFLAGS are dropped so cargo
  # uses its own job limit: make before 4.4 does not hand this recipe its
  # jobserver, and cargo would warn on every build that it cannot connect.
  set(_zb_build_env --unset=MAKEFLAGS --unset=MFLAGS)
  if(_zb_ffi_instrumented)
    list(APPEND _zb_build_env "RUSTFLAGS=-Zsanitizer=${ZEROBUS_SANITIZE}")
  endif()
  set(_zb_build_cmd ${CMAKE_COMMAND} -E env ${_zb_build_env}
      ${_zb_cargo} build ${_zb_cargo_flags} --release
      --features ${_zb_ffi_features})

  # Run cargo on every build and let its fingerprints (sources, Cargo.lock,
  # feature set) decide what is stale; when nothing changed it is a ~1 s no-op
  # that leaves the archive untouched, so nothing relinks. Timestamps can't
  # decide this: rust/target/release is shared with other FFI builds (go/,
  # rust/Makefile, a plain cargo build), which leave out pat-auth, so a newer
  # archive there can still lack the symbols this SDK calls. BYPRODUCTS
  # tells Ninja that this target produces the archive.
  add_custom_target(zerobus_ffi_build
      COMMAND ${_zb_build_cmd}
      BYPRODUCTS "${_zb_ffi_lib}"
      WORKING_DIRECTORY "${ZEROBUS_FFI_CRATE_DIR}"
      COMMENT "Building Zerobus C FFI"
      VERBATIM)

  set_target_properties(zerobus_ffi PROPERTIES
      IMPORTED_LOCATION "${_zb_ffi_lib}"
      INTERFACE_INCLUDE_DIRECTORIES "${ZEROBUS_FFI_CRATE_DIR}")
  # Consumers must build the cargo target first; the imported target itself
  # cannot carry the dependency, so callers add it to their own targets.
  set(ZEROBUS_FFI_BUILD_TARGET zerobus_ffi_build CACHE INTERNAL "")
endif()

# System libraries the Rust static library needs at link time. These mirror the
# CGO LDFLAGS in go/ffi.go.
if(APPLE)
  target_link_libraries(zerobus_ffi INTERFACE
      "-framework CoreFoundation" "-framework Security" iconv)
elseif(WIN32)
  target_link_libraries(zerobus_ffi INTERFACE
      ws2_32 userenv bcrypt ntdll)
else()  # Linux / other Unix
  find_package(Threads REQUIRED)
  target_link_libraries(zerobus_ffi INTERFACE
      Threads::Threads ${CMAKE_DL_LIBS} m resolv)
endif()

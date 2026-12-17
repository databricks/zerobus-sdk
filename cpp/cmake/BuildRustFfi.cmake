# Builds the Zerobus C FFI static library from the local Rust source and exposes
# it as an imported target `zerobus::ffi`.
#
# Override the prebuilt library and header instead of building from source by
# setting -DZEROBUS_FFI_LIBRARY=<path-to-.a> and -DZEROBUS_FFI_HEADER_DIR=<dir>.
# With -DZEROBUS_PAT_AUTH=ON that library must be built with the FFI's pat-auth
# Cargo feature, as the C++ release bundle's archive is.

set(ZEROBUS_REPO_ROOT "${CMAKE_CURRENT_SOURCE_DIR}/.." CACHE PATH
    "Path to the zerobus-sdk monorepo root")
set(ZEROBUS_RUST_NIGHTLY_TOOLCHAIN "nightly" CACHE STRING
    "Rust nightly toolchain used for sanitizer builds")
set(ZEROBUS_FFI_CRATE_DIR "${ZEROBUS_REPO_ROOT}/rust/ffi")
set(ZEROBUS_RUST_TARGET_DIR "${ZEROBUS_REPO_ROOT}/rust/target")

if(WIN32)
  set(_zb_ffi_lib_name "zerobus_ffi.lib")
else()
  set(_zb_ffi_lib_name "libzerobus_ffi.a")
endif()

# With ZEROBUS_PAT_AUTH the SDK calls zerobus_sdk_create_stream_with_pat, which
# the FFI exports only with its pat-auth feature. Stop at configure time with
# the fix rather than an undefined reference at link time. Only stop when nm
# reads the library and finds the FFI's other exports but not this one; a
# library nm cannot inspect (no nm, MSVC, stripped) is left to the linker.
function(_zerobus_check_prebuilt_ffi library)
  if(NOT EXISTS "${library}")
    message(WARNING "Zerobus: prebuilt FFI library ${library} does not exist "
        "yet, so it was not checked for the pat-auth feature that "
        "ZEROBUS_PAT_AUTH needs.")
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
        "(${_why}), so it was not checked for the pat-auth feature that "
        "ZEROBUS_PAT_AUTH needs.")
    return()
  endif()
  if(NOT _symbols MATCHES "${_defined}zerobus_sdk_create_stream_with_pat${_eol}")
    message(FATAL_ERROR "Zerobus: the prebuilt FFI library ${library} was built "
        "without the pat-auth Cargo feature, so it lacks "
        "zerobus_sdk_create_stream_with_pat, which -DZEROBUS_PAT_AUTH=ON needs. "
        "Use the FFI archive from the matching C++ release bundle, rebuild it "
        "with `cargo build --release -p zerobus-ffi --features pat-auth`, leave "
        "ZEROBUS_FFI_LIBRARY unset to build the FFI from source, or configure "
        "with -DZEROBUS_PAT_AUTH=OFF if you do not use personal access tokens.")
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
  if(ZEROBUS_PAT_AUTH)
    _zerobus_check_prebuilt_ffi("${ZEROBUS_FFI_LIBRARY}")
  endif()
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
  set(_zb_target_dir_suffix "")
  if(ZEROBUS_PAT_AUTH)
    # Own target dir (and a suffix on the sanitizer dirs below):
    # rust/target/release is shared with FFI builds that leave out pat-auth
    # (go/, rust/Makefile, a plain cargo build), so the archive there can be
    # newer than the sources and still lack the PAT entry points. Only this
    # rule and `make build-ffi PAT_AUTH=ON` write this one.
    set(_zb_target_dir_suffix "-pat-auth")
    set(_zb_target_dir "${ZEROBUS_RUST_TARGET_DIR}/pat-auth")
    set(_zb_cargo_flags --target-dir "${_zb_target_dir}")
    set(_zb_ffi_lib "${_zb_target_dir}/release/${_zb_ffi_lib_name}")
  endif()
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
    set(_zb_target_dir
        "${ZEROBUS_RUST_TARGET_DIR}/sanitize-${ZEROBUS_SANITIZE}${_zb_target_dir_suffix}")
    set(_zb_cargo "${CARGO_EXECUTABLE}" "${_zb_nightly_arg}")
    set(_zb_cargo_flags -Z build-std --target "${_zb_host}"
        --target-dir "${_zb_target_dir}")
    set(_zb_ffi_lib
        "${_zb_target_dir}/${_zb_host}/release/${_zb_ffi_lib_name}")
    message(STATUS
        "Zerobus: building FFI with -Zsanitizer=${ZEROBUS_SANITIZE} "
        "(${ZEROBUS_RUST_NIGHTLY_TOOLCHAIN}, build-std)")
  endif()

  # Track the Rust sources the archive is built from so editing rust/ffi or
  # rust/sdk re-invokes cargo. Without DEPENDS, CMake treats the archive as
  # up-to-date once it exists and links stale Rust. CONFIGURE_DEPENDS re-globs
  # at build time so newly added .rs files are picked up too. (cargo itself is
  # incremental, so the rebuild is cheap when nothing changed.)
  file(GLOB_RECURSE _zb_ffi_rust_sources CONFIGURE_DEPENDS
      "${ZEROBUS_FFI_CRATE_DIR}/src/*.rs"
      "${ZEROBUS_REPO_ROOT}/rust/sdk/src/*.rs")
  list(APPEND _zb_ffi_rust_sources
      "${ZEROBUS_FFI_CRATE_DIR}/Cargo.toml"
      "${ZEROBUS_REPO_ROOT}/rust/sdk/Cargo.toml"
      "${ZEROBUS_REPO_ROOT}/rust/Cargo.toml")

  # Instrumented builds pass RUSTFLAGS via the environment so they don't leak
  # into unrelated cargo invocations.
  if(_zb_ffi_instrumented)
    set(_zb_build_cmd ${CMAKE_COMMAND} -E env
        "RUSTFLAGS=-Zsanitizer=${ZEROBUS_SANITIZE}"
        ${_zb_cargo} build ${_zb_cargo_flags} --release)
  else()
    set(_zb_build_cmd ${_zb_cargo} build ${_zb_cargo_flags} --release)
  endif()
  if(ZEROBUS_PAT_AUTH)
    list(APPEND _zb_build_cmd --features pat-auth)
  endif()

  add_custom_command(
      OUTPUT "${_zb_ffi_lib}"
      COMMAND ${_zb_build_cmd}
      DEPENDS ${_zb_ffi_rust_sources}
      WORKING_DIRECTORY "${ZEROBUS_FFI_CRATE_DIR}"
      COMMENT "Building Zerobus C FFI"
      VERBATIM)
  add_custom_target(zerobus_ffi_build DEPENDS "${_zb_ffi_lib}")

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

cmake_minimum_required(VERSION 3.20)
project(native_mongo
    VERSION 0.1.0
    DESCRIPTION "C wrapper over libmongoc with Dart Native Ports for async I/O"
    LANGUAGES C
)

# This tree builds ONE library and links ONE client library. That is the whole
# point of having one package per database: the MongoDB driver configures
# with libmongoc alone. There is deliberately no find_package(PostgreSQL), no
# mysql_config and no find_package(SQLite3) here; adding one is a regression.
#
# ABI:      versioned contract in include/native_mongo.h

set(CMAKE_C_STANDARD 11)
set(CMAKE_C_STANDARD_REQUIRED ON)
set(CMAKE_C_EXTENSIONS OFF)
set(CMAKE_POSITION_INDEPENDENT_CODE ON)

find_package(Threads REQUIRED)
find_package(PkgConfig REQUIRED)

# Homebrew's mongo-c-driver ships its .pc under its own opt prefix and is not
# symlinked onto the default pkg-config search path; hint it (plus openssl, a
# transitive dep). On Linux the distro package is on PATH.
if(APPLE)
    foreach(_pc "/opt/homebrew/opt/mongo-c-driver/lib/pkgconfig"
                "/usr/local/opt/mongo-c-driver/lib/pkgconfig"
                "/opt/homebrew/opt/openssl@3/lib/pkgconfig"
                "/usr/local/opt/openssl@3/lib/pkgconfig")
        if(EXISTS "${_pc}")
            set(ENV{PKG_CONFIG_PATH} "${_pc}:$ENV{PKG_CONFIG_PATH}")
        endif()
    endforeach()
endif()

# mongo-c-driver 2.x exposes the `mongoc2` package (1.x used `libmongoc-1.0`);
# accept either so the build works on both series.
pkg_check_modules(MONGOC QUIET mongoc2)
if(NOT MONGOC_FOUND)
    pkg_check_modules(MONGOC REQUIRED libmongoc-1.0)
endif()
message(STATUS "libmongoc via pkg-config: ${MONGOC_VERSION} (include=${MONGOC_INCLUDE_DIRS})")

add_library(native_mongo SHARED
    src/native_mongo.c
    src/mongo_pool.c
    src/mongo_pool_worker.c
    src/dart_api_dl.c
)

target_include_directories(native_mongo
    PRIVATE
        ${CMAKE_CURRENT_SOURCE_DIR}/include
        # dart_api_dl.c (vendored, do not modify) does `#include "dart_api_dl.h"`
        # without the dart/ prefix; expose include/dart/ directly:
        ${CMAKE_CURRENT_SOURCE_DIR}/include/dart
        ${MONGOC_INCLUDE_DIRS}
)

target_link_directories(native_mongo PRIVATE ${MONGOC_LIBRARY_DIRS})

target_link_libraries(native_mongo
    PRIVATE
        ${MONGOC_LIBRARIES}
        Threads::Threads
)

target_compile_options(native_mongo PRIVATE
    -Wall -Wextra -Wpedantic ${MONGOC_CFLAGS_OTHER}
)

# Expose POSIX `clock_gettime` / `CLOCK_REALTIME` on Linux glibc (visible by
# default on macOS, but glibc gates them behind a feature-test macro).
target_compile_definitions(native_mongo PRIVATE
    _POSIX_C_SOURCE=200809L
)

# Export only the public ABI listed in exports.txt; everything else, including
# the vendored Dart_*_DL copy and the pool internals, stays local to this
# library. On Linux the version script also binds internal calls inside the
# library, so a same-named symbol elsewhere in the process cannot win.
# The linker files are written at configure time, so editing exports.txt
# must re-run the configure step, not just the link.
set_property(DIRECTORY APPEND PROPERTY CMAKE_CONFIGURE_DEPENDS
    ${CMAKE_CURRENT_SOURCE_DIR}/exports.txt)
file(STRINGS ${CMAKE_CURRENT_SOURCE_DIR}/exports.txt _exports REGEX "^[A-Za-z_]")
if(APPLE)
    list(TRANSFORM _exports PREPEND "_" OUTPUT_VARIABLE _darwin_exports)
    list(JOIN _darwin_exports "\n" _body)
    set(_export_file ${CMAKE_CURRENT_BINARY_DIR}/exports.darwin)
    file(WRITE ${_export_file} "${_body}\n")
    target_link_options(native_mongo PRIVATE
        "LINKER:-exported_symbols_list,${_export_file}"
    )
elseif(UNIX)
    list(JOIN _exports ";\n    " _body)
    set(_export_file ${CMAKE_CURRENT_BINARY_DIR}/exports.map)
    file(WRITE ${_export_file}
        "{\n  global:\n    ${_body};\n  local: *;\n};\n")
    target_link_options(native_mongo PRIVATE
        "LINKER:--version-script=${_export_file}"
    )
endif()
if(DEFINED _export_file)
    set_target_properties(native_mongo PROPERTIES LINK_DEPENDS ${_export_file})
endif()

# Produces:
#   - libnative_mongo.dylib (macOS)
#   - libnative_mongo.so    (Linux)
# Loaded at runtime by lib/src/native/mongo_lib_loader.dart.

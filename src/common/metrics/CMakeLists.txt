# Copyright (c) 2025 dingodb.com, Inc. All Rights Reserved
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

find_program(METRICS_PROTOC protoc REQUIRED)

set(PROM_HTTP_PROTO "${CMAKE_CURRENT_SOURCE_DIR}/prom_http.proto")
set(PROM_HTTP_PB_SRC "${CMAKE_CURRENT_BINARY_DIR}/prom_http.pb.cc")
set(PROM_HTTP_PB_HDR "${CMAKE_CURRENT_BINARY_DIR}/prom_http.pb.h")

add_custom_command(
    OUTPUT "${PROM_HTTP_PB_SRC}" "${PROM_HTTP_PB_HDR}"
    COMMAND "${METRICS_PROTOC}"
    ARGS --cpp_out "${CMAKE_CURRENT_BINARY_DIR}"
         --proto_path "${CMAKE_CURRENT_SOURCE_DIR}"
         "${PROM_HTTP_PROTO}"
    DEPENDS "${PROM_HTTP_PROTO}"
    COMMENT "Generating C++ protobuf for prom_http.proto"
    VERBATIM
)

file(GLOB DINGOFS_METRICS_LIB_SRCS
    "blockaccess/*.h"
    "client/*.h"
    "metaserver/*.h"
    "prom_registry.cc"
    "client_detail.cc"
    "obs_metrics.cc"
    "prom_http_service.cc"
)

add_library(dingofs_metrics
    ${DINGOFS_METRICS_LIB_SRCS}
    "${PROM_HTTP_PB_SRC}"
    "${PROM_HTTP_PB_HDR}"
)

target_include_directories(dingofs_metrics PUBLIC
    "${CMAKE_CURRENT_BINARY_DIR}"
)

target_link_libraries(dingofs_metrics
    dingofs_utils
    gflags::gflags
    brpc::brpc
    protobuf::libprotobuf
)

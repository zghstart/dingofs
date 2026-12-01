// Copyright (c) 2026 dingodb.com, Inc. All Rights Reserved
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#include "common/metrics/prom_http_service.h"

#include <brpc/closure_guard.h>
#include <brpc/controller.h>

#include "common/metrics/client_detail.h"
#include "common/metrics/prom_registry.h"

namespace dingofs {
namespace metrics {

void PromHttpServiceImpl::Metrics(google::protobuf::RpcController* controller,
                                  const pb::PromHttpRequest* /*request*/,
                                  pb::PromHttpResponse* /*response*/,
                                  google::protobuf::Closure* done) {
  brpc::ClosureGuard done_guard(done);
  auto* cntl = static_cast<brpc::Controller*>(controller);
  cntl->http_response().set_content_type(
      "text/plain; version=0.0.4; charset=utf-8");
  cntl->response_attachment().append(PromRegistry::Instance().RenderText());
}

void PromHttpServiceImpl::ClientDetail(
    google::protobuf::RpcController* controller,
    const pb::PromHttpRequest* /*request*/,
    pb::PromHttpResponse* /*response*/, google::protobuf::Closure* done) {
  brpc::ClosureGuard done_guard(done);
  auto* cntl = static_cast<brpc::Controller*>(controller);
  cntl->http_response().set_content_type("application/json; charset=utf-8");
  cntl->response_attachment().append(
      ClientDetailTracker::Instance().RenderJson());
}

}  // namespace metrics
}  // namespace dingofs

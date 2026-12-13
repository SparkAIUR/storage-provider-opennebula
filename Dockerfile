# Copyright 2025, OpenNebula Project, OpenNebula Systems.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#    http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

##
# Builder
##
ARG BUILDPLATFORM
# Build the manager binary
FROM --platform=${BUILDPLATFORM} golang:1.27.4@sha256:5e8afd493a7124a8586e134d9b532731161d4b9becf9dee5a5956b107426f93d AS builder
ARG TARGETOS
ARG TARGETARCH
ARG VERSION=dev
ARG COMMIT=unknown
ARG BUILD_DATE=unknown

WORKDIR /workspace
# Copy the Go Modules manifests
COPY go.mod go.mod
COPY go.sum go.sum
# cache deps before building and copying source so that we don't need to re-download as much
# and so that source changes don't invalidate our downloaded layer
RUN go mod download

# Copy the go source
COPY cmd/ cmd/
COPY pkg/ pkg/


# Build
# the GOARCH has not a default value to allow the binary be built according to the host where the command
# was called. For example, if we call make docker-build in a local env which has the Apple Silicon M1 SO
# the docker BUILDPLATFORM arg will be linux/arm64 when for Apple x86 it will be linux/amd64. Therefore,
# by leaving it empty we can ensure that the container and binary shipped on it will have the same platform.
RUN CGO_ENABLED=0 GOOS=${TARGETOS:-linux} GOARCH=${TARGETARCH} \
    go build -a \
    -ldflags "-X github.com/SparkAIUR/storage-provider-opennebula/pkg/csi/driver.driverVersion=${VERSION} -X github.com/SparkAIUR/storage-provider-opennebula/pkg/csi/driver.driverCommit=${COMMIT} -X github.com/SparkAIUR/storage-provider-opennebula/pkg/csi/driver.driverBuildDate=${BUILD_DATE}" \
    -o opennebula-csi cmd/opennebula-csi/main.go

###
# TARGET IMAGES
###

##
# CSI Plugin image
##
FROM alpine:3.22@sha256:49340b346798875b5592e5d420241f2f9cfba5f47e62ebb1446a1b34734e898f AS opennebula-csi
WORKDIR /app

RUN apk add --no-cache coreutils ceph-common ceph-fuse e2fsprogs e2fsprogs-extra xfsprogs xfsprogs-extra util-linux udev \
    && command -v resize2fs \
    && mount -i --help | grep -q -- '--internal-only' \
    && addgroup -g 65532 -S nonroot \
    && adduser -u 65532 -S nonroot -G nonroot

COPY --from=builder /workspace/opennebula-csi .

USER 65532:65532

ENTRYPOINT ["/app/opennebula-csi"]

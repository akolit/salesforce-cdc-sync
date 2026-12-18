#!/usr/bin/env sh
# Regenerate the gRPC stubs from proto/pubsub_api.proto (only needed after upgrading grpcio/protobuf).
set -e
cd "$(dirname "$0")/.."
python -m grpc_tools.protoc -Iproto --python_out=sfsync/_proto --grpc_python_out=sfsync/_proto proto/pubsub_api.proto
sed -i.bak 's/^import pubsub_api_pb2 as/from . import pubsub_api_pb2 as/' sfsync/_proto/pubsub_api_pb2_grpc.py
rm -f sfsync/_proto/pubsub_api_pb2_grpc.py.bak

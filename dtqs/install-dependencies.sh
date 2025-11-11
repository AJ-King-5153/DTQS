#!/bin/bash

echo "Installing Go dependencies..."

# Core dependencies
go get go.mongodb.org/mongo-driver/mongo@latest
go get go.mongodb.org/mongo-driver/bson@latest

# gRPC
go get google.golang.org/grpc@latest
go get google.golang.org/protobuf@latest

# REST API
go get github.com/gin-gonic/gin@latest

# Utilities
go get github.com/google/uuid@latest

# Install protoc plugins
echo "Installing protoc plugins..."
go install google.golang.org/protobuf/cmd/protoc-gen-go@latest
go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@latest

echo "All dependencies installed!"
echo "Make sure protoc is installed on your system:"
echo "  - macOS: brew install protobuf"
echo "  - Ubuntu: apt-get install -y protobuf-compiler"
echo "  - Windows: Download from https://github.com/protocolbuffers/protobuf/releases"
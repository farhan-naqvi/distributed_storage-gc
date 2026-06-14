# Distributed Storage with Garbage Collection

A small distributed storage prototype built in Go with a gRPC metadata service, chunked object uploads/downloads, and PostgreSQL-backed garbage collection.

## Project overview

This repository implements a service-oriented architecture for storing objects in chunks, tracking metadata in PostgreSQL, and cleaning up orphaned chunks automatically.

Key features:
- gRPC metadata service for object upload, download, and deletion
- Chunk deduplication with reference counting
- PostgreSQL-backed metadata and chunk tracking
- Asynchronous garbage collection that removes orphan chunks and deleted objects
- Simple Go client for upload / download / delete workflows
- Docker Compose file for easy PostgreSQL setup

## Architecture

- `metadata-service/`
  - `cmd/main.go` — gRPC server entrypoint
  - `internal/api/server.go` — service handlers for CreateObject, GetObject, DeleteObject, UploadObject, DownloadObject
  - `internal/store/` — database access logic and garbage collection helpers
  - `internal/gc/` — background worker for cleaning up orphan chunks and deleted objects
  - `internal/models/` — object metadata model
  - `proto/` — generated protocol buffers and gRPC service definitions

- `client/`
  - `main.go` — command-line client for uploading, downloading, and deleting objects
  - `proto/` — generated protocol buffers matching the service API

## Prerequisites

- Go 1.24+ installed
- Docker and Docker Compose installed
- PostgreSQL credentials configured in `docker-compose.yaml`

## Setup

1. Start PostgreSQL:

```bash
cd "d:\distributed systems project\distributed_storage-gc"
docker-compose up -d
```

2. Confirm PostgreSQL is running on `localhost:5432` with:

- user: `admin`
- password: `admin`
- database: `storage`

## Build

### Metadata service

```bash
cd "d:\distributed systems project\distributed_storage-gc\metadata-service"
go build ./...
```

### Client

```bash
cd "d:\distributed systems project\distributed_storage-gc\client"
go build ./...
```

## Run

### Start the metadata service

```bash
cd "d:\distributed systems project\distributed_storage-gc\metadata-service"
.
\metadata-service.exe
```

The service listens on `localhost:50051`.

### Use the client

```bash
cd "d:\distributed systems project\distributed_storage-gc\client"
.
\client.exe upload <file_path>
.
\client.exe download <object_id> <output_file>
.
\client.exe delete <object_id>
```

## Example workflow

1. Upload a file:

```bash
client.exe upload sample.txt
```

2. Download the object:

```bash
client.exe download <object_id> downloaded.txt
```

3. Delete the object:

```bash
client.exe delete <object_id>
```

## Notes for recruiters and reviewers

- The project is structured for maintainability and separation of concerns.
- The service uses chunk-level storage with deduplication and a background garbage collector.
- Database access and business logic are separated from the gRPC API layer.
- No tests are currently included in this repository, but the codebase builds successfully with Go tooling.

## Recommended next steps

- Add automated unit tests for `internal/store` and `internal/api`
- Add schema migration or initialization scripts for PostgreSQL
- Improve client error handling and CLI usability
- Add a health-check endpoint for service readiness

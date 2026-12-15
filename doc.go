// Package chunkupload is a Go port of pion/laravel-chunk-upload: resumable
// chunked file uploads for multiple JavaScript upload libraries (RFC 7233
// Content-Range / Blueimp, Plupload, Flow.js, Resumable.js, Dropzone,
// simple-uploader, ng-file-upload, and single-file fallback).
//
// This root package uses only the Go standard library and has no framework
// dependency. For Laravel for Go integration (request extraction, framework
// storage disks, CHUNK_UPLOAD_* configuration, the uploads:clear command, and
// scheduler wiring), see the laravelchunkupload subpackage.
//
// Community package, not affiliated with Laravel.
package chunkupload

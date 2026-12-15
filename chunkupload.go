package chunkupload

// Storage layout constants matching Pion\Laravel\ChunkUpload\Storage\ChunkStorage.
const (
	// ChunkExtension is the file extension used for stored chunk and merged part files.
	// PHP equivalent: ChunkStorage::CHUNK_EXTENSION.
	ChunkExtension = "part"

	// UploadShardLength is the length of the first sharding directory segment.
	// PHP equivalent: ChunkStorage::UPLOAD_SHARD_LENGTH.
	UploadShardLength = 4

	// UploadSegmentLength is the maximum length of subsequent sharding directory segments.
	// PHP equivalent: ChunkStorage::UPLOAD_SEGMENT_LENGTH.
	UploadSegmentLength = 32
)

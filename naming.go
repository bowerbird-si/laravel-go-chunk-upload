package chunkupload

import (
	"crypto/md5"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"unicode"
)

const maxAdditionalNameBytes = 40

// SanitizeAdditionalName strips Unicode control and format characters (\p{C})
// and directory separators ('/' and '\\') from client-supplied identifier data
// and truncates to 40 bytes, matching PHP AbstractHandler::createChunkFileName.
//
// The returned string is used only for the logical PHP-compatible chunk file
// name. On-disk storage paths are always derived from a SHA-256 hash via
// [DeriveStorageKey] and never embed client strings directly.
func SanitizeAdditionalName(raw string) string {
	var b strings.Builder
	b.Grow(min(len(raw), maxAdditionalNameBytes))
	for _, r := range raw {
		if r == '/' || r == '\\' || unicode.Is(unicode.C, r) {
			continue
		}
		b.WriteRune(r)
	}
	cleaned := b.String()
	if len(cleaned) > maxAdditionalNameBytes {
		cleaned = cleaned[:maxAdditionalNameBytes]
	}
	return cleaned
}

// CreateChunkFileName builds the logical PHP-compatible chunk file name for a
// handler, matching Pion\Laravel\ChunkUpload\Handler\AbstractHandler::createChunkFileName.
//
// Format:
//
//	<handlerId>-<md5(clientOriginalName)>[-<sessionId>][-<md5(ip+userAgent)>][-<sanitizedAdditionalName>][.<chunkIndex>].part
//
// When cfg.UseSessionForName is true and req.SessionID is empty (no active
// session), naming falls back to browser info (md5(ip + userAgent)), matching PHP.
//
// Note: never pass the returned logical name directly as a filesystem path;
// storage paths use [DeriveStorageKey] and [StorageLayout].
func CreateChunkFileName(
	handlerID string,
	clientOriginalName string,
	req *Request,
	cfg Config,
	additionalName *string,
	currentChunkIndex *int,
) string {
	nameSum := md5Hex(clientOriginalName)
	parts := []string{handlerID, nameSum}

	useSession := cfg.UseSessionForName
	useBrowser := cfg.UseBrowserInfoForName
	if useSession && (req == nil || req.SessionID == "") {
		useBrowser = true
		useSession = false
	}

	if useSession && req != nil {
		parts = append(parts, SanitizeAdditionalName(req.SessionID))
	}
	if useBrowser {
		var ip, ua string
		if req != nil {
			ip = req.ClientIP
			ua = req.effectiveUserAgent()
		} else {
			ua = "no-browser"
		}
		parts = append(parts, md5Hex(ip+ua))
	}

	if additionalName != nil {
		parts = append(parts, SanitizeAdditionalName(*additionalName))
	}

	dotParts := []string{strings.Join(parts, "-")}
	if currentChunkIndex != nil {
		dotParts = append(dotParts, strconv.Itoa(*currentChunkIndex))
	}
	dotParts = append(dotParts, ChunkExtension)
	return strings.Join(dotParts, ".")
}

// DeriveStorageKey computes a fixed-length, lowercase hexadecimal SHA-256 key
// (64 characters matching [0-9a-f]) from length-prefixed upload scope components
// (concrete protocol identifier, original filename, optional authenticated
// OwnerID, session/browser scope, and upload token).
//
// Because only hex digits leave this function, client-supplied filenames,
// identifiers, headers, and session IDs can never introduce path separators,
// "..", NUL bytes, control characters, or OS-reserved filenames into storage paths.
func DeriveStorageKey(protocolID, clientOriginalName string, req *Request, cfg Config, uploadToken string) string {
	h := sha256.New()
	writeLenPrefixed(h, "chunkupload-v2")
	writeLenPrefixed(h, protocolID)
	writeLenPrefixed(h, clientOriginalName)

	if req != nil && req.OwnerID != "" {
		writeLenPrefixed(h, "owner")
		writeLenPrefixed(h, req.OwnerID)
	} else {
		writeLenPrefixed(h, "no-owner")
	}

	useSession := cfg.UseSessionForName
	useBrowser := cfg.UseBrowserInfoForName
	if useSession && (req == nil || req.SessionID == "") {
		useBrowser = true
		useSession = false
	}

	if useSession && req != nil {
		writeLenPrefixed(h, "session")
		writeLenPrefixed(h, req.SessionID)
	} else {
		writeLenPrefixed(h, "no-session")
	}

	if useBrowser {
		var ip, ua string
		if req != nil {
			ip = req.ClientIP
			ua = req.effectiveUserAgent()
		} else {
			ua = "no-browser"
		}
		writeLenPrefixed(h, "browser")
		writeLenPrefixed(h, ip)
		writeLenPrefixed(h, ua)
	} else {
		writeLenPrefixed(h, "no-browser")
	}

	writeLenPrefixed(h, uploadToken)
	return hex.EncodeToString(h.Sum(nil))
}

// ValidateStorageKey verifies that key is a 64-character lowercase hex digest
// produced by [DeriveStorageKey].
func ValidateStorageKey(key string) error {
	if len(key) != 64 {
		return newError(ErrInvalidPath, "storage-key", "storage key must be 64 lowercase hex characters", http.StatusBadRequest, nil)
	}
	for i := range len(key) {
		c := key[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return newError(ErrInvalidPath, "storage-key", "storage key contains non-hex characters", http.StatusBadRequest, nil)
		}
	}
	return nil
}

// StorageLayout computes sharded relative paths inside the configured chunks
// directory for a validated 64-hex [DeriveStorageKey] upload key.
//
// Segments mirror PHP ChunkStorage's 4-character shard + 32-character chunking:
//
//	DirectoryForKey(key)              -> <chunksDir>/<key[0:4]>/<key[4:36]>/<key[36:64]>
//	PartPathForKey(key, idx)          -> <chunksDir>/<key[0:4]>/<key[4:36]>/<key[36:64]>/<idx>.part
//	MergedPathForKey(key)             -> <chunksDir>/<key[0:4]>/<key[4:36]>/<key[36:64]>.part
//	MergedGenerationPathForKey(k, g)  -> <chunksDir>/<key[0:4]>/<key[4:36]>/<key[36:64]>-<g>.part
type StorageLayout struct {
	chunksDir string
}

// NewStorageLayout constructs a [StorageLayout] for chunksDir after validating
// that chunksDir is a clean relative path.
func NewStorageLayout(chunksDir string) (StorageLayout, error) {
	clean, err := SanitizeChunksDir(chunksDir)
	if err != nil {
		return StorageLayout{}, err
	}
	return StorageLayout{chunksDir: clean}, nil
}

// ChunksDir returns the sanitized relative chunks root directory without a trailing slash.
func (l StorageLayout) ChunksDir() string {
	return l.chunksDir
}

// SegmentsForKey splits a validated 64-hex storage key into sharded path
// segments (4 hex chars, 32 hex chars, 28 hex chars).
func (l StorageLayout) SegmentsForKey(key string) ([]string, error) {
	if err := ValidateStorageKey(key); err != nil {
		return nil, err
	}
	return []string{
		key[0:UploadShardLength],
		key[UploadShardLength : UploadShardLength+UploadSegmentLength],
		key[UploadShardLength+UploadSegmentLength:],
	}, nil
}

// DirectoryForKey returns the relative directory holding chunk parts for key
// (relative to the chunks root, without leading chunksDir prefix).
func (l StorageLayout) DirectoryForKey(key string) (string, error) {
	segs, err := l.SegmentsForKey(key)
	if err != nil {
		return "", err
	}
	return strings.Join(segs, "/"), nil
}

// PartPathForKey returns the path of chunk part index (1-based) relative to the
// chunks root.
func (l StorageLayout) PartPathForKey(key string, chunkIndex int) (string, error) {
	if chunkIndex < 1 || chunkIndex > HardMaxChunks {
		return "", newError(ErrInvalidChunkParams, "part-path", "chunk index out of allowed range", http.StatusBadRequest, nil)
	}
	dir, err := l.DirectoryForKey(key)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("%s/%d.%s", dir, chunkIndex, ChunkExtension), nil
}

// MergedPathForKey returns the canonical merged `.part` path relative to the
// chunks root.
func (l StorageLayout) MergedPathForKey(key string) (string, error) {
	segs, err := l.SegmentsForKey(key)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("%s/%s/%s.%s", segs[0], segs[1], segs[2], ChunkExtension), nil
}

// MergedGenerationPathForKey returns an immutable per-generation merged `.part`
// path relative to the chunks root so a later upload generation cannot overwrite
// a file still held by an earlier consumer.
func (l StorageLayout) MergedGenerationPathForKey(key, generation string) (string, error) {
	segs, err := l.SegmentsForKey(key)
	if err != nil {
		return "", err
	}
	if !isLowerHex(generation) || len(generation) < 8 || len(generation) > 32 {
		return "", newError(ErrInvalidPath, "generation", "generation token must be lowercase hex", http.StatusBadRequest, nil)
	}
	return fmt.Sprintf("%s/%s/%s-%s.%s", segs[0], segs[1], segs[2], generation, ChunkExtension), nil
}

// MetaPathForKey returns the upload manifest `.state` path relative to the
// chunks root.
func (l StorageLayout) MetaPathForKey(key string) (string, error) {
	dir, err := l.DirectoryForKey(key)
	if err != nil {
		return "", err
	}
	return dir + "/.state", nil
}

// FullPath prefixes a chunks-root-relative path with ChunksDir (for display or
// disk-relative addressing).
func (l StorageLayout) FullPath(rel string) string {
	trimmed := strings.TrimLeft(rel, "/")
	if trimmed == "" {
		return l.chunksDir
	}
	return l.chunksDir + "/" + trimmed
}

// extractUploadKeyFromRelPath parses a 64-hex upload key from a chunks-root-relative
// path if it matches one of the sharded layouts (`<4>/<32>/<28>/...` or `<4>/<32>/<28>[-<gen>].part`).
func extractUploadKeyFromRelPath(rel string) (string, bool) {
	segs := strings.Split(rel, "/")
	if len(segs) == 4 && len(segs[0]) == UploadShardLength && len(segs[1]) == UploadSegmentLength && len(segs[2]) == 28 {
		candidate := segs[0] + segs[1] + segs[2]
		if ValidateStorageKey(candidate) == nil {
			return candidate, true
		}
	}
	if len(segs) == 3 && len(segs[0]) == UploadShardLength && len(segs[1]) == UploadSegmentLength {
		base := segs[2]
		if strings.HasSuffix(base, "."+ChunkExtension) {
			stem := strings.TrimSuffix(base, "."+ChunkExtension)
			prefix, _, _ := strings.Cut(stem, "-")
			if len(prefix) == 28 {
				candidate := segs[0] + segs[1] + prefix
				if ValidateStorageKey(candidate) == nil {
					return candidate, true
				}
			}
		}
	}
	return "", false
}

// isRecognizedUploadDir reports whether relDir is a 64-hex sharded upload directory
// (`<4hex>/<32hex>/<28hex>`).
func isRecognizedUploadDir(relDir string) bool {
	segs := strings.Split(relDir, "/")
	if len(segs) != 3 || len(segs[0]) != UploadShardLength || len(segs[1]) != UploadSegmentLength || len(segs[2]) != 28 {
		return false
	}
	return ValidateStorageKey(segs[0]+segs[1]+segs[2]) == nil
}

func isLowerHex(s string) bool {
	if s == "" {
		return false
	}
	for i := range len(s) {
		c := s[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return false
		}
	}
	return true
}

func md5Hex(s string) string {
	sum := md5.Sum([]byte(s))
	return hex.EncodeToString(sum[:])
}

func writeLenPrefixed(w interface{ Write([]byte) (int, error) }, s string) {
	_, _ = fmt.Fprintf(w, "%d:%s|", len(s), s)
}

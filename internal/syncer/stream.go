package syncer

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"remote-compute-mcp/internal/auth"
	"remote-compute-mcp/internal/protocol"
)

type streamFrame struct {
	Op             string `json:"op"` // "put" | "del" | "end"
	Path           string `json:"path,omitempty"`
	Size           int64  `json:"size,omitempty"`
	Compressed     bool   `json:"compressed,omitempty"`
	CompressedSize int64  `json:"compressed_size,omitempty"`
	MTime          int64  `json:"mtime,omitempty"`
	Mode           uint32 `json:"mode,omitempty"`
}

// WriteSyncStream streams files and optional deletions as newline-JSON frames + payloads.
// Small or already-compressed payloads bypass compression; larger text files use gzip level 1.
func WriteSyncStream(w io.Writer, localRoot string, files []protocol.ManifestFile, deletes []string) (int64, error) {
	var totalBytes int64
	buf := GetBuffer()
	defer PutBuffer(buf)

	for _, f := range files {
		fullPath, err := auth.SafeJoin(localRoot, f.Path)
		if err != nil {
			return totalBytes, err
		}
		info, err := os.Stat(fullPath)
		if err != nil {
			return totalBytes, err
		}
		size := info.Size()
		compressed := ShouldCompress(f.Path, size)

		if !compressed {
			hdr := streamFrame{
				Op:         "put",
				Path:       f.Path,
				Size:       size,
				Compressed: false,
				MTime:      info.ModTime().Unix(),
				Mode:       uint32(info.Mode().Perm()),
			}
			n, err := writeFrameHeader(w, hdr)
			totalBytes += n
			if err != nil {
				return totalBytes, err
			}

			src, err := os.Open(fullPath)
			if err != nil {
				return totalBytes, err
			}
			copied, copyErr := io.CopyBuffer(w, io.LimitReader(src, size), *buf)
			_ = src.Close()
			totalBytes += copied
			if copyErr != nil {
				return totalBytes, copyErr
			}
			if copied != size {
				return totalBytes, fmt.Errorf("short read on %s: got %d, want %d", f.Path, copied, size)
			}
			continue
		}

		// Compress into a temporary file on disk or small buffer to know exact frame payload length
		// without inflating worker/MCP heap on large text files.
		compReader, compSize, cleanup, err := compressFileToTemp(fullPath, size, *buf)
		if err != nil {
			return totalBytes, err
		}

		hdr := streamFrame{
			Op:             "put",
			Path:           f.Path,
			Size:           size,
			Compressed:     true,
			CompressedSize: compSize,
			MTime:          info.ModTime().Unix(),
			Mode:           uint32(info.Mode().Perm()),
		}
		n, err := writeFrameHeader(w, hdr)
		totalBytes += n
		if err != nil {
			cleanup()
			return totalBytes, err
		}

		copied, copyErr := io.CopyBuffer(w, compReader, *buf)
		cleanup()
		totalBytes += copied
		if copyErr != nil {
			return totalBytes, copyErr
		}
		if copied != compSize {
			return totalBytes, fmt.Errorf("short write of compressed %s", f.Path)
		}
	}

	for _, delPath := range deletes {
		n, err := writeFrameHeader(w, streamFrame{
			Op:   "del",
			Path: filepath.ToSlash(delPath),
		})
		totalBytes += n
		if err != nil {
			return totalBytes, err
		}
	}

	n, err := writeFrameHeader(w, streamFrame{Op: "end"})
	totalBytes += n
	return totalBytes, err
}

func compressFileToTemp(srcPath string, rawSize int64, copyBuf []byte) (io.Reader, int64, func(), error) {
	src, err := os.Open(srcPath)
	if err != nil {
		return nil, 0, func() {}, err
	}
	defer src.Close()

	// For moderate files (<= 512 KB), compress into an in-memory buffer to avoid extra temp-file syscalls.
	if rawSize <= 512*1024 {
		var mem bytes.Buffer
		gz := gzipWriterPool.Get().(*gzip.Writer)
		gz.Reset(&mem)
		_, copyErr := io.CopyBuffer(gz, io.LimitReader(src, rawSize), copyBuf)
		closeErr := gz.Close()
		gz.Reset(io.Discard)
		gzipWriterPool.Put(gz)
		if copyErr != nil {
			return nil, 0, func() {}, copyErr
		}
		if closeErr != nil {
			return nil, 0, func() {}, closeErr
		}
		return bytes.NewReader(mem.Bytes()), int64(mem.Len()), func() {}, nil
	}

	tmp, err := os.CreateTemp("", "rc-gz-*")
	if err != nil {
		return nil, 0, func() {}, err
	}
	cleanup := func() {
		name := tmp.Name()
		_ = tmp.Close()
		_ = os.Remove(name)
	}

	gz := gzipWriterPool.Get().(*gzip.Writer)
	gz.Reset(tmp)
	_, copyErr := io.CopyBuffer(gz, io.LimitReader(src, rawSize), copyBuf)
	closeErr := gz.Close()
	gz.Reset(io.Discard)
	gzipWriterPool.Put(gz)
	if copyErr != nil {
		cleanup()
		return nil, 0, func() {}, copyErr
	}
	if closeErr != nil {
		cleanup()
		return nil, 0, func() {}, closeErr
	}
	info, err := tmp.Stat()
	if err != nil {
		cleanup()
		return nil, 0, func() {}, err
	}
	if _, err := tmp.Seek(0, io.SeekStart); err != nil {
		cleanup()
		return nil, 0, func() {}, err
	}
	return tmp, info.Size(), cleanup, nil
}

func writeFrameHeader(w io.Writer, frame streamFrame) (int64, error) {
	b, err := json.Marshal(frame)
	if err != nil {
		return 0, err
	}
	b = append(b, '\n')
	n, err := w.Write(b)
	return int64(n), err
}

// ApplySyncStream decodes framed updates from r and atomically applies them into workspaceRoot.
func ApplySyncStream(r io.Reader, workspaceRoot, cachePath string, maxBytes int64) (filesWritten, filesDeleted int, bytesReceived, bytesWritten int64, err error) {
	if err := os.MkdirAll(workspaceRoot, 0o755); err != nil {
		return 0, 0, 0, 0, err
	}

	var limited io.Reader = r
	if maxBytes > 0 {
		limited = io.LimitReader(r, maxBytes+1)
	}
	br := bufio.NewReaderSize(limited, bufferSize)
	buf := GetBuffer()
	defer PutBuffer(buf)

	var touchedPaths []string

	for {
		line, readErr := br.ReadBytes('\n')
		bytesReceived += int64(len(line))
		if maxBytes > 0 && bytesReceived > maxBytes {
			return filesWritten, filesDeleted, bytesReceived, bytesWritten, errors.New("sync stream exceeds max allowed bytes")
		}
		if readErr != nil && !errors.Is(readErr, io.EOF) {
			return filesWritten, filesDeleted, bytesReceived, bytesWritten, readErr
		}
		trimmed := strings.TrimSpace(string(line))
		if trimmed == "" {
			if errors.Is(readErr, io.EOF) {
				break
			}
			continue
		}

		var frame streamFrame
		if err := json.Unmarshal([]byte(trimmed), &frame); err != nil {
			return filesWritten, filesDeleted, bytesReceived, bytesWritten, fmt.Errorf("invalid sync frame header: %w", err)
		}

		switch frame.Op {
		case "end":
			UpdateHashCache(cachePath, workspaceRoot, touchedPaths)
			return filesWritten, filesDeleted, bytesReceived, bytesWritten, nil

		case "del":
			target, err := auth.SafeJoin(workspaceRoot, frame.Path)
			if err != nil {
				return filesWritten, filesDeleted, bytesReceived, bytesWritten, err
			}
			if rmErr := os.Remove(target); rmErr == nil {
				filesDeleted++
				touchedPaths = append(touchedPaths, frame.Path)
			} else if !errors.Is(rmErr, os.ErrNotExist) {
				return filesWritten, filesDeleted, bytesReceived, bytesWritten, rmErr
			}

		case "put":
			target, err := auth.SafeJoin(workspaceRoot, frame.Path)
			if err != nil {
				return filesWritten, filesDeleted, bytesReceived, bytesWritten, err
			}
			payloadLen := frame.Size
			if frame.Compressed {
				payloadLen = frame.CompressedSize
			}
			if payloadLen < 0 || frame.Size < 0 {
				return filesWritten, filesDeleted, bytesReceived, bytesWritten, errors.New("negative file size in sync stream")
			}
			if maxBytes > 0 && bytesReceived+payloadLen > maxBytes {
				return filesWritten, filesDeleted, bytesReceived, bytesWritten, errors.New("sync payload exceeds max allowed bytes")
			}

			written, recvd, err := writeSyncedFile(br, target, frame, *buf)
			bytesReceived += recvd
			bytesWritten += written
			if err != nil {
				return filesWritten, filesDeleted, bytesReceived, bytesWritten, err
			}
			filesWritten++
			touchedPaths = append(touchedPaths, frame.Path)

		default:
			return filesWritten, filesDeleted, bytesReceived, bytesWritten, fmt.Errorf("unknown sync frame op %q", frame.Op)
		}

		if errors.Is(readErr, io.EOF) {
			break
		}
	}

	UpdateHashCache(cachePath, workspaceRoot, touchedPaths)
	return filesWritten, filesDeleted, bytesReceived, bytesWritten, nil
}

func writeSyncedFile(br *bufio.Reader, target string, frame streamFrame, buf []byte) (written int64, received int64, err error) {
	parent := filepath.Dir(target)
	if err := os.MkdirAll(parent, 0o755); err != nil {
		return 0, 0, err
	}

	tmp, err := os.CreateTemp(parent, ".sync-tmp-*")
	if err != nil {
		return 0, 0, err
	}
	tmpName := tmp.Name()
	cleanup := func() {
		_ = tmp.Close()
		_ = os.Remove(tmpName)
	}

	payloadLen := frame.Size
	if frame.Compressed {
		payloadLen = frame.CompressedSize
	}
	lr := &io.LimitedReader{R: br, N: payloadLen}

	if !frame.Compressed {
		n, copyErr := io.CopyBuffer(tmp, lr, buf)
		received = payloadLen - lr.N
		if copyErr != nil {
			cleanup()
			return n, received, copyErr
		}
		if lr.N != 0 {
			cleanup()
			return n, received, io.ErrUnexpectedEOF
		}
		written = n
	} else {
		var gz *gzip.Reader
		if pooled := gzipReaderPool.Get(); pooled != nil {
			gz = pooled.(*gzip.Reader)
			if resetErr := gz.Reset(lr); resetErr != nil {
				cleanup()
				return 0, payloadLen - lr.N, resetErr
			}
		} else {
			gz, err = gzip.NewReader(lr)
			if err != nil {
				cleanup()
				return 0, payloadLen - lr.N, err
			}
		}

		n, copyErr := io.CopyBuffer(tmp, io.LimitReader(gz, frame.Size+1), buf)
		closeErr := gz.Close()
		gzipReaderPool.Put(gz)
		received = payloadLen - lr.N

		if copyErr != nil {
			cleanup()
			return n, received, copyErr
		}
		if closeErr != nil {
			cleanup()
			return n, received, closeErr
		}
		if lr.N != 0 {
			cleanup()
			return n, received, io.ErrUnexpectedEOF
		}
		if n != frame.Size {
			cleanup()
			return n, received, fmt.Errorf("decompressed size mismatch for %s: got %d want %d", frame.Path, n, frame.Size)
		}
		written = n
	}

	if frame.Mode != 0 {
		_ = tmp.Chmod(os.FileMode(frame.Mode) & 0o777)
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpName)
		return written, received, err
	}
	if frame.MTime > 0 {
		mt := time.Unix(frame.MTime, 0)
		_ = os.Chtimes(tmpName, mt, mt)
	}
	if err := os.Rename(tmpName, target); err != nil {
		_ = os.Remove(tmpName)
		return written, received, err
	}
	return written, received, nil
}

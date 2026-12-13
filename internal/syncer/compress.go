package syncer

import (
	"compress/gzip"
	"io"
	"path/filepath"
	"strings"
	"sync"
)

const bufferSize = 64 * 1024

var bufPool = sync.Pool{
	New: func() any {
		b := make([]byte, bufferSize)
		return &b
	},
}

var gzipWriterPool = sync.Pool{
	New: func() any {
		w, _ := gzip.NewWriterLevel(io.Discard, gzip.BestSpeed)
		return w
	},
}

var gzipReaderPool = sync.Pool{}

var skipCompressExts = map[string]bool{
	".zip":         true,
	".gz":          true,
	".tgz":         true,
	".zst":         true,
	".xz":          true,
	".bz2":         true,
	".7z":          true,
	".rar":         true,
	".png":         true,
	".jpg":         true,
	".jpeg":        true,
	".webp":        true,
	".gif":         true,
	".mp4":         true,
	".webm":        true,
	".npz":         true,
	".npy":         true,
	".parquet":     true,
	".arrow":       true,
	".feather":     true,
	".h5":          true,
	".hdf5":        true,
	".pt":          true,
	".pth":         true,
	".ckpt":        true,
	".safetensors": true,
	".onnx":        true,
	".bin":         true,
	".whl":         true,
	".pdf":         true,
	".exe":         true,
	".dll":         true,
	".so":          true,
}

// GetBuffer borrows a reusable 64 KB buffer from the pool.
func GetBuffer() *[]byte {
	return bufPool.Get().(*[]byte)
}

// PutBuffer returns a 64 KB buffer to the pool.
func PutBuffer(b *[]byte) {
	if b != nil && len(*b) == bufferSize {
		bufPool.Put(b)
	}
}

// ShouldCompress enables fast gzip compression only for compressible files > 1 KB.
func ShouldCompress(relPath string, size int64) bool {
	if size <= 1024 {
		return false
	}
	ext := strings.ToLower(filepath.Ext(relPath))
	if ext != "" && skipCompressExts[ext] {
		return false
	}
	return true
}

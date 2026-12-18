package file

import (
	"fmt"
	"io"

	"github.com/klauspost/compress/gzip"
	"github.com/klauspost/compress/zstd"
	"github.com/pierrec/lz4/v4"
)

type compressor interface {
	io.WriteCloser
	Reset(io.Writer)
}

const (
	compressionLevelFast    = "fast"
	compressionLevelDefault = "default"
	compressionLevelSlow    = "slow"
)

// Compression levels for each `compression_level`.
var (
	gzipLevels = map[string]int{
		compressionLevelFast:    gzip.BestSpeed,
		compressionLevelDefault: gzip.DefaultCompression,
		compressionLevelSlow:    gzip.BestCompression,
	}
	zstdLevels = map[string]zstd.EncoderLevel{
		compressionLevelFast:    zstd.SpeedFastest,
		compressionLevelDefault: zstd.SpeedDefault,
		compressionLevelSlow:    zstd.SpeedBestCompression,
	}
	lz4Levels = map[string]lz4.CompressionLevel{
		compressionLevelFast:    lz4.Fast,
		compressionLevelDefault: lz4.Level3,
		compressionLevelSlow:    lz4.Level9,
	}
)

func (p *Plugin) newCompressor(w io.Writer) (compressor, error) {
	switch p.config.Compression {
	case "none":
		return nil, nil
	case "gzip":
		return gzip.NewWriterLevel(w, gzipLevels[p.config.CompressionLevel])
	case "zstd":
		return zstd.NewWriter(w, zstd.WithEncoderLevel(zstdLevels[p.config.CompressionLevel]))
	case "lz4":
		w := lz4.NewWriter(w)
		if err := w.Apply(
			lz4.BlockSizeOption(lz4.Block256Kb),
			lz4.CompressionLevelOption(lz4Levels[p.config.CompressionLevel]),
		); err != nil {
			return nil, err
		}
		return w, nil
	default:
		return nil, fmt.Errorf("unsupported compression %s", p.config.Compression)
	}
}

func (p *Plugin) getCompressor(w io.Writer) (compressor, error) {
	if p.config.Compression == "none" {
		return nil, nil
	}

	if v := p.compressorPool.Get(); v != nil {
		c := v.(compressor)
		c.Reset(w)
		return c, nil
	}

	return p.newCompressor(w)
}

package file

import (
	"bufio"
	"errors"
	"io"

	"github.com/klauspost/compress/gzip"
)

type gzipStream struct {
	file             io.ReaderAt
	compressedOffset int64
	memberBytesRead  int64
	size             int64 // file size at the start of this pass

	readSection *io.SectionReader
	br          bufio.Reader
	gz          gzip.Reader
}

func (s *gzipStream) Read(readBuf []byte) (int, error) {
	if len(readBuf) == 0 {
		return 0, nil
	}

	for s.compressedOffset < s.size {
		if s.readSection == nil {
			readSection := io.NewSectionReader(s.file, s.compressedOffset, s.size-s.compressedOffset)
			s.br.Reset(readSection)
			if err := s.gz.Reset(&s.br); err != nil {
				return 0, err
			}

			s.gz.Multistream(false)
			// Skip bytes already returned from an unfinished member
			if s.memberBytesRead > 0 {
				if _, err := io.CopyN(io.Discard, &s.gz, s.memberBytesRead); err != nil {
					return 0, err
				}
			}
			s.readSection = readSection
		}

		n, err := s.gz.Read(readBuf)
		if err == nil {
			s.memberBytesRead += int64(n)
			return n, nil
		}
		if !errors.Is(err, io.EOF) {
			return 0, err
		}

		bytesRead, err := s.readSection.Seek(0, io.SeekCurrent)
		if err != nil {
			return 0, err
		}

		// Exclude bytes buffered from subsequent gzip members
		s.compressedOffset += bytesRead - int64(s.br.Buffered())
		s.memberBytesRead = 0
		s.readSection = nil

		// No data to return, try reading the next member
		if n == 0 {
			continue
		}

		// EOF marks the end of the current member only
		return n, nil
	}

	return 0, io.EOF
}

package s3

import (
	"archive/zip"
	"fmt"
	"io"
	"os"

	"github.com/minio/minio-go"
	"github.com/ozontech/file.d/pipeline"
	"go.uber.org/zap"
)

const (
	zipName = "zip"
)

type zipCompressor struct {
	logger  *zap.SugaredLogger
	options minio.PutObjectOptions

	criticalErrorHandler pipeline.CriticalErrorHandler
}

func newZipCompressor(logger *zap.SugaredLogger) compressor {
	z := zipCompressor{
		logger:               logger,
		criticalErrorHandler: pipeline.NoopCriticalErrorHandler,
	}
	z.options = z.getObjectOptions()
	return &z
}

func (z *zipCompressor) setCriticalErrorHandler(handler pipeline.CriticalErrorHandler) {
	z.criticalErrorHandler = handler
}

func (z *zipCompressor) getName(fileName string) string {
	return fmt.Sprintf("%s.%s", fileName, zipName)
}

func (z *zipCompressor) compress(archiveName, fileName string) error {
	newZipFile, err := os.Create(archiveName)
	if err != nil {
		z.criticalErrorHandler.OnCriticalError(fmt.Errorf("could not create zip file: %s, error: %s", archiveName, err.Error()))
		return err
	}
	defer func(newZipFile *os.File) {
		_ = newZipFile.Close()
	}(newZipFile)

	zipWriter := zip.NewWriter(newZipFile)
	defer func(zipWriter *zip.Writer) {
		_ = zipWriter.Close()
	}(zipWriter)

	fileToZip, err := os.Open(fileName)
	if err != nil {
		z.criticalErrorHandler.OnCriticalError(fmt.Errorf("could not open file: %s, error: %s", fileName, err.Error()))
		return err
	}
	defer func(fileToZip *os.File) {
		_ = fileToZip.Close()
	}(fileToZip)
	info, err := fileToZip.Stat()
	if err != nil {
		z.criticalErrorHandler.OnCriticalError(fmt.Errorf("could not get file information for file: %s, error: %s", fileName, err.Error()))
		return err
	}

	header, err := zip.FileInfoHeader(info)
	if err != nil {
		z.criticalErrorHandler.OnCriticalError(fmt.Errorf("could not set file info header for file: %s, error: %s", fileName, err.Error()))
		return err
	}
	header.Name = fileName

	// Change to deflate to gain better compression
	// see http://golang.org/pkg/archive/zip/#pkg-constants
	header.Method = zip.Deflate

	writer, err := zipWriter.CreateHeader(header)
	if err != nil {
		z.criticalErrorHandler.OnCriticalError(fmt.Errorf("could not create header for file: %s, error: %s", fileName, err.Error()))
		return err
	}
	if _, err = io.Copy(writer, fileToZip); err != nil {
		z.criticalErrorHandler.OnCriticalError(fmt.Errorf("could not add file: %s to archive, error: %s", fileName, err.Error()))
		return err
	}

	return nil
}

func (z *zipCompressor) getObjectOptions() minio.PutObjectOptions {
	return minio.PutObjectOptions{
		ContentType: "application/zip",
	}
}

func (z *zipCompressor) getExtension() string {
	return fmt.Sprintf(".%s", zipName)
}

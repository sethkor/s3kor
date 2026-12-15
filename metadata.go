package main

import (
	"github.com/aws/aws-sdk-go-v2/feature/s3/transfermanager"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

// objectHeaders is the metadata an S3 to S3 copy carries from the source object to the new one: its user metadata
// and the headers a browser or client reads. A server-side CopyObject copies these itself (MetadataDirective COPY);
// a copy that creates a new object (--dest-profile, or a multipart copy) sets them from this. Expires (deprecated in
// the SDK) and tags aren't carried. Content-Encoding is copied as stored: the S3 client sends Accept-Encoding:
// identity, so a gzip body is downloaded still encoded and uploaded the same.
type objectHeaders struct {
	Metadata           map[string]string
	CacheControl       *string
	ContentDisposition *string
	ContentEncoding    *string
	ContentLanguage    *string
	ContentType        *string
}

func headersFromHead(h *s3.HeadObjectOutput) objectHeaders {
	return objectHeaders{
		Metadata:           h.Metadata,
		CacheControl:       h.CacheControl,
		ContentDisposition: h.ContentDisposition,
		ContentEncoding:    h.ContentEncoding,
		ContentLanguage:    h.ContentLanguage,
		ContentType:        h.ContentType,
	}
}

func headersFromDownload(o *transfermanager.DownloadObjectOutput) objectHeaders {
	return objectHeaders{
		Metadata:           o.Metadata,
		CacheControl:       o.CacheControl,
		ContentDisposition: o.ContentDisposition,
		ContentEncoding:    o.ContentEncoding,
		ContentLanguage:    o.ContentLanguage,
		ContentType:        o.ContentType,
	}
}

func (h objectHeaders) toUpload(in *transfermanager.UploadObjectInput) {
	in.Metadata = h.Metadata
	in.CacheControl = h.CacheControl
	in.ContentDisposition = h.ContentDisposition
	in.ContentEncoding = h.ContentEncoding
	in.ContentLanguage = h.ContentLanguage
	in.ContentType = h.ContentType
}

func (h objectHeaders) toMultipart(in *s3.CreateMultipartUploadInput) {
	in.Metadata = h.Metadata
	in.CacheControl = h.CacheControl
	in.ContentDisposition = h.ContentDisposition
	in.ContentEncoding = h.ContentEncoding
	in.ContentLanguage = h.ContentLanguage
	in.ContentType = h.ContentType
}

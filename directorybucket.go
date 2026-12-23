package main

import (
	"errors"
	"fmt"

	"github.com/aws/aws-sdk-go-v2/feature/s3/transfermanager"
	tmtypes "github.com/aws/aws-sdk-go-v2/feature/s3/transfermanager/types"
)

// uploadFlagsGiven is which of the upload flags with a default were given on the command line, for a directory
// bucket, which can't take the defaults (directoryBucketTemplate).
type uploadFlagsGiven struct {
	acl, sse, storageClass bool
}

// withUploadFlagsGiven tells a copier which upload flags were given.
func withUploadFlagsGiven(given *uploadFlagsGiven) copierOption {
	return func(cp *BucketCopier) error {
		cp.given = *given
		return nil
	}
}

// directoryBucketTemplate fits the upload template t to bucket, a directory bucket (isDirectoryBucket), which takes no
// ACL, no tags and only its own storage class, and whose requests must match its default encryption: the defaults of
// --acl, --storage-class and --sse aren't sent, so the bucket's own apply, and a flag given that S3 would refuse for
// every object is an error, before anything is written (https://github.com/sethkor/s3kor/issues/337). ONEZONE_IA is
// left to S3: it is the class of a directory bucket in a Local Zone.
func directoryBucketTemplate(t *transfermanager.UploadObjectInput, bucket string, given uploadFlagsGiven) error {
	switch {
	case given.storageClass && t.StorageClass != tmtypes.StorageClassOnezoneIa:
		return fmt.Errorf("--storage-class %s: %s is a directory bucket, which has only its own storage class: "+
			"leave --storage-class out", t.StorageClass, bucket)
	case given.acl:
		return fmt.Errorf("--acl %s: %s is a directory bucket, which takes no ACLs: leave --acl out", t.ACL, bucket)
	case t.Tagging != nil:
		return errors.New("--tags: " + bucket + " is a directory bucket, which takes no object tags: leave --tags out")
	}
	t.ACL = ""
	if !given.storageClass {
		t.StorageClass = ""
	}
	if !given.sse && t.SSEKMSKeyID == nil { // --sse-kms-key-id implies --sse=aws:kms
		t.ServerSideEncryption = ""
	}
	return nil
}

package main

import (
	"errors"
	"fmt"
	"os"
)

// runObjectCommand runs mb, rb, head, presign and du, which print what they do on stdout themselves; rb --force reports
// its deletes through rep, as rm does.
func runObjectCommand(command string, sess *awsSession, rep reporter) error {
	switch command {
	case mbCmd.FullCommand():
		return makeBucket(sess, *mbPath, os.Stdout)
	case rbCmd.FullCommand():
		return removeBucket(sess, *pDetectRegion, *rbPath, *rbForce, *rbConcurrent, rep, os.Stdout)
	case headCmd.FullCommand():
		return headObject(sess, *pDetectRegion, *headPath, *headVersionID, os.Stdout, os.Stderr)
	case presignCmd.FullCommand():
		if err := presignSigns(*pNoSignRequest); err != nil {
			return err
		}
		return presignObject(sess, *pDetectRegion, *presignPath, *presignPut, *presignExpiresIn, os.Stdout)
	case duCmd.FullCommand():
		return diskUsage(sess, *pDetectRegion, *duPath, *duHumanize, *duByClass, *duAllVersions, os.Stdout)
	}
	return fmt.Errorf("unhandled command %q", command)
}

// presignSigns refuses presign with --no-sign-request: a presigned URL is its signature, and the SDK can't sign one
// with no credentials.
func presignSigns(noSignRequest bool) error {
	if noSignRequest {
		return asSetupError(errors.New("presign signs the URL with your credentials, so it can't take --no-sign-request"))
	}
	return nil
}

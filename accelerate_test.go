package main

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

func accelerated(svc *s3.Client) bool {
	return svc != nil && svc.Options().UseAccelerate
}

// sethkor/s3kor#38: --accelerate was only applied with --dest-profile. It now applies to the destination client of
// every upload, and never to the source client. These copiers are built with --detect-region off and a session with a
// region, so no AWS call is made.
func TestAccelerateAppliesToDestinationOnly(t *testing.T) {
	dir := t.TempDir()

	t.Run("local to s3", func(t *testing.T) {
		cp, err := NewBucketCopier(false, dir, "s3://dest/prefix", 2, nil, offlineSession(t), uploadTemplate(), "", true, true)
		if err != nil {
			t.Fatalf("NewBucketCopier: %v", err)
		}
		if !accelerated(cp.destSvc) {
			t.Error("destination client is not accelerated")
		}
	})

	t.Run("local to s3 without the flag", func(t *testing.T) {
		cp, err := NewBucketCopier(false, dir, "s3://dest/prefix", 2, nil, offlineSession(t), uploadTemplate(), "", true, false)
		if err != nil {
			t.Fatalf("NewBucketCopier: %v", err)
		}
		if accelerated(cp.destSvc) {
			t.Error("destination client is accelerated without --accelerate")
		}
	})

	t.Run("s3 to local", func(t *testing.T) {
		cp, err := NewBucketCopier(false, "s3://src/prefix", dir, 2, nil, offlineSession(t), uploadTemplate(), "", true, true)
		if err != nil {
			t.Fatalf("NewBucketCopier: %v", err)
		}
		if accelerated(cp.svc) {
			t.Error("source client is accelerated")
		}
	})

	// Same credentials: the copy runs server-side through the destination's client (only the source's HEAD and tagging
	// read use the source's), and neither is accelerated.
	t.Run("s3 to s3", func(t *testing.T) {
		cp, err := NewBucketCopier(false, "s3://src/prefix", "s3://dest/prefix", 2, nil, offlineSession(t), uploadTemplate(), "", true, true)
		if err != nil {
			t.Fatalf("NewBucketCopier: %v", err)
		}
		if accelerated(cp.svc) || accelerated(cp.destSvc) {
			t.Error("a client of a server-side copy is accelerated")
		}
		if !cp.serverSide {
			t.Error("same-credential S3 to S3 isn't a server-side copy")
		}
	})

	t.Run("sync local to s3", func(t *testing.T) {
		sy, err := NewSync(false, dir, "s3://dest/prefix", 2, nil, offlineSession(t), uploadTemplate(), "", true)
		if err != nil {
			t.Fatalf("NewSync: %v", err)
		}
		if !accelerated(sy.destSvc) {
			t.Error("sync's destination client is not accelerated")
		}
	})

	t.Run("s3 to s3 with dest-profile", func(t *testing.T) {
		destProfileEnv(t)
		cp, err := NewBucketCopier(false, "s3://src/prefix", "s3://dest/prefix", 2, nil, offlineSession(t), uploadTemplate(), "other", true, false)
		if err != nil {
			t.Fatalf("NewBucketCopier: %v", err)
		}
		if accelerated(cp.destSvc) || accelerated(cp.svc) {
			t.Error("a client is accelerated without --accelerate")
		}
		if cp.serverSide {
			t.Error("a --dest-profile copy is server-side: the destination's credentials can't read the source")
		}
	})

	t.Run("s3 to s3 with dest-profile and accelerate", func(t *testing.T) {
		destProfileEnv(t)
		cp, err := NewBucketCopier(false, "s3://src/prefix", "s3://dest/prefix", 2, nil, offlineSession(t), uploadTemplate(), "other", true, true)
		if err != nil {
			t.Fatalf("NewBucketCopier: %v", err)
		}
		if !accelerated(cp.destSvc) {
			t.Error("destination client is not accelerated")
		}
		if accelerated(cp.svc) {
			t.Error("source client is accelerated")
		}
		if got := cp.svc.Options().Region; got != "us-east-1" {
			t.Errorf("source client region %q, want the --profile session's us-east-1", got)
		}
		if got := cp.destSvc.Options().Region; got != "us-west-2" {
			t.Errorf("destination client region %q, want the dest profile's us-west-2", got)
		}
	})
}

// destProfileEnv points the shared config and credentials files at a temporary profile "other" in us-west-2.
func destProfileEnv(t *testing.T) {
	t.Helper()
	destProfileEnvWith(t, "region = us-west-2\n")
}

// destProfileEnvWith points the shared config and credentials files at a temporary profile "other" whose config
// section holds profileConfig.
func destProfileEnvWith(t *testing.T, profileConfig string) {
	t.Helper()
	cfgDir := t.TempDir()
	config := filepath.Join(cfgDir, "config")
	creds := filepath.Join(cfgDir, "credentials")
	if err := os.WriteFile(config, []byte("[profile other]\n"+profileConfig), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(creds, []byte("[other]\naws_access_key_id = AKID\naws_secret_access_key = SECRET\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("AWS_CONFIG_FILE", config)
	t.Setenv("AWS_SHARED_CREDENTIALS_FILE", creds)
	t.Setenv("AWS_REGION", "")
	t.Setenv("AWS_DEFAULT_REGION", "")
	// Both apply to the --dest-profile session too (docs/commands/cp.md), so a developer's own must not reach these tests.
	t.Setenv("AWS_ENDPOINT_URL", "")
	t.Setenv("AWS_ENDPOINT_URL_S3", "")
}

// aws-sdk-go-v2 refuses Transfer Acceleration with path-style addressing, which every custom endpoint uses.
func TestAccelerateRefusedWithCustomEndpoint(t *testing.T) {
	sess := &awsSession{
		cfg:        aws.Config{Region: "us-east-1"},
		endpoint:   aws.String("http://127.0.0.1:8333"),
		accelerate: true,
	}
	if err := checkAccelerate(sess); err == nil {
		t.Error("--accelerate with a custom endpoint: want an error, got nil")
	}
	sess.endpoint = nil
	if err := checkAccelerate(sess); err != nil {
		t.Errorf("--accelerate without a custom endpoint: %v", err)
	}
}

func TestRetries(t *testing.T) {
	var opts config.LoadOptions
	if err := withRetries()(&opts); err != nil {
		t.Fatal(err)
	}
	if got := opts.Retryer().MaxAttempts(); got != retryMaxAttempts {
		t.Errorf("max attempts %d, want %d", got, retryMaxAttempts)
	}
}

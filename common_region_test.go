package main

import (
	"net/http"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
)

// checkBucket finds the bucket's Region when none is set, or with --detect-region: from GetBucketLocation, or, where that
// is refused, from the header S3 sends even with its answer to an unsigned HeadBucket of a private bucket (403), or of
// one in another Region (301). It asks the session's Region, or us-east-1 where none is set.
func TestCheckBucketRegion(t *testing.T) {
	header := http.Header{"X-Amz-Bucket-Region": {"ap-southeast-2"}}
	for name, c := range map[string]struct {
		location   string // GetBucketLocation's answer; "" is AccessDenied
		headStatus int
		headHeader http.Header
		endpoint   string
		want       string // "" is an error
	}{
		"GetBucketLocation":             {location: "ap-southeast-2", want: "ap-southeast-2"},
		"HeadBucket allowed":            {headStatus: 200, headHeader: header, want: "ap-southeast-2"},
		"HeadBucket refused":            {headStatus: 403, headHeader: header, want: "ap-southeast-2"},
		"HeadBucket redirected":         {headStatus: 301, headHeader: header, want: "ap-southeast-2"},
		"HeadBucket refused, no Region": {headStatus: 403},
		"no such bucket":                {headStatus: 404},
		"HeadBucket refused, a custom endpoint": {headStatus: 403, headHeader: header, endpoint: "https://s3.example.com",
			want: "ap-southeast-2"},
		"no Region from a custom endpoint": {headStatus: 403, endpoint: "https://s3.example.com"},
		"HeadBucket allowed, no Region from a custom endpoint": {headStatus: 200, endpoint: "https://s3.example.com",
			want: "the one asked"},
	} {
		for region, asked := range map[string]string{"": "us-east-1", "eu-west-1": "eu-west-1"} {
			t.Run(name+", Region "+region, func(t *testing.T) {
				var hosts []string
				fake := &fakeS3{answer: func(r *http.Request) (int, http.Header, string) {
					hosts = append(hosts, r.URL.Host)
					switch {
					case r.Method == http.MethodHead:
						if r.Header.Get("Authorization") != "" {
							t.Error("HeadBucket was signed")
						}
						want := "my-bucket.s3." + asked + ".amazonaws.com"
						if c.endpoint != "" { // never AWS, where a bucket of that name is somebody else's (issue 391)
							want = strings.TrimPrefix(c.endpoint, "https://")
						}
						if r.URL.Host != want {
							t.Errorf("HeadBucket went to %s, want %s", r.URL.Host, want)
						}
						return c.headStatus, c.headHeader, ""
					case c.location == "":
						return 403, nil, s3Error("AccessDenied")
					}
					return 200, nil, "<LocationConstraint>" + c.location + "</LocationConstraint>"
				}}
				sess := offlineSessionWith(t, fake)
				sess.cfg.Region = region
				if c.endpoint != "" {
					sess.endpoint = aws.String(c.endpoint)
				}
				svc, err := checkBucket(sess, region != "", "my-bucket") // no flag needed with none set
				want := c.want
				if want == "the one asked" {
					want = asked
				}
				if want == "" {
					if err == nil {
						t.Errorf("found Region %q, want an error", svc.Options().Region)
					}
				} else if err != nil || svc.Options().Region != want {
					t.Errorf("Region %q, error %v; want %q", svc.Options().Region, err, want)
				}
				if len(hosts) == 0 {
					t.Fatal("no request was sent")
				}
				for _, h := range hosts {
					if !strings.Contains(h, "."+asked+".") && !strings.HasSuffix(h, "example.com") {
						t.Errorf("asked %s, want Region %s", h, asked)
					}
				}
			})
		}
	}

	t.Run("a Region set is taken as it is", func(t *testing.T) {
		fake := &fakeS3{answer: func(*http.Request) (int, http.Header, string) { return 500, nil, "" }}
		svc, err := checkBucket(offlineSessionWith(t, fake), false, "my-bucket")
		if err != nil || svc.Options().Region != "us-east-1" || len(fake.calls) != 0 {
			t.Errorf("Region %q, error %v, requests %q; want us-east-1 and no request", svc.Options().Region, err, fake.calls)
		}
	})
}

// A directory bucket's Region is in its name, as its zone's ID, and no other Region can be asked for it: S3 has no
// GetBucketLocation for one, and its host name holds the Region (issue 391).
func TestCheckBucketDirectoryBucket(t *testing.T) {
	for bucket, want := range map[string]string{
		"my-bucket--use1-az4--x-s3":        "us-east-1",
		"my-bucket--usw2-lax1-az1--x-s3":   "us-west-2", // a Local Zone
		"my-bucket--apse2-az1--x-s3":       "ap-southeast-2",
		"my-bucket--apne1-az4--x-s3":       "ap-northeast-1",
		"my-bucket--aps1-az1--x-s3":        "ap-south-1",
		"my-bucket--eun1-az1--x-s3":        "eu-north-1",
		"my-bucket--usgw1-az1--x-s3":       "us-gov-west-1",
		"my-access-point--euw1-az1--xa-s3": "eu-west-1",
	} {
		for _, region := range []string{"", "ca-central-1"} {
			t.Run(bucket+", Region "+region, func(t *testing.T) {
				defer func() { // the SDK's unsigned HeadBucket of a directory bucket is a nil dereference
					if r := recover(); r != nil {
						t.Errorf("checkBucket panicked: %v", r)
					}
				}()
				fake := &fakeS3{answer: func(*http.Request) (int, http.Header, string) { return 400, nil, s3Error("InvalidRequest") }}
				sess := offlineSessionWith(t, fake)
				sess.cfg.Region = region
				svc, err := checkBucket(sess, region != "", bucket)
				if err != nil || svc.Options().Region != want || len(fake.calls) != 0 {
					t.Errorf("Region %q, error %v, requests %q; want %s and no request", svc.Options().Region, err, fake.calls, want)
				}
			})
		}
	}
	t.Run("a zone that isn't known", func(t *testing.T) {
		sess := offlineSessionWith(t, &fakeS3{answer: func(*http.Request) (int, http.Header, string) {
			return 200, nil, "<LocationConstraint></LocationConstraint>"
		}})
		sess.cfg.Region = ""
		if svc, err := checkBucket(sess, false, "my-bucket--zone1--x-s3"); err == nil || !strings.Contains(err.Error(), "--region") {
			t.Errorf("found Region %q, error %v; want an error naming --region", svc.Options().Region, err)
		}
		sess.cfg.Region = "eu-west-1"
		if svc, err := checkBucket(sess, true, "my-bucket--zone1--x-s3"); err != nil || svc.Options().Region != "eu-west-1" {
			t.Errorf("Region %q, error %v; want the session's", svc.Options().Region, err)
		}
	})
	t.Run("a Region set is taken as it is", func(t *testing.T) {
		svc, err := checkBucket(offlineSession(t), false, "my-bucket--apse2-az1--x-s3")
		if err != nil || svc.Options().Region != "us-east-1" {
			t.Errorf("Region %q, error %v; want us-east-1", svc.Options().Region, err)
		}
	})
}

// With no Region set, an access key that us-east-1 doesn't know, as one of GovCloud or China is, ends the lookup: a
// bucket of that name there would be somebody else's. With a Region set and --detect-region, HeadBucket is still asked.
func TestCheckBucketUnknownKey(t *testing.T) {
	for _, c := range []struct {
		region, code string
		wantErr      bool
	}{
		{"", "InvalidAccessKeyId", true},
		{"", "InvalidToken", true}, // of temporary credentials
		{"", "AccessDenied", false},
		{"eu-west-1", "InvalidAccessKeyId", false},
	} {
		t.Run(c.code+", Region "+c.region, func(t *testing.T) {
			fake := &fakeS3{answer: func(r *http.Request) (int, http.Header, string) {
				if r.Method == http.MethodHead {
					return 403, http.Header{"X-Amz-Bucket-Region": {"ap-southeast-2"}}, ""
				}
				return 403, nil, s3Error(c.code)
			}}
			sess := offlineSessionWith(t, fake)
			sess.cfg.Region = c.region
			// The SDK retries InvalidToken, which would take minutes here.
			sess.cfg.RetryMaxAttempts = 0
			sess.cfg.Retryer = func() aws.Retryer { return aws.NopRetryer{} }
			_, err := checkBucket(sess, c.region != "", "my-bucket")
			if c.wantErr && (err == nil || !strings.Contains(err.Error(), "--region") || len(fake.calls) != 1) {
				t.Errorf("error %v, requests %q; want one naming --region, and no HeadBucket", err, fake.calls)
			}
			if !c.wantErr && err != nil {
				t.Error(err)
			}
		})
	}
}

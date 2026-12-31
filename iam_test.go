package main

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/feature/s3/transfermanager"
	"github.com/aws/aws-sdk-go-v2/service/pricing"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

// Keeping docs/permissions.md's "IAM permissions" true to the code (https://github.com/sethkor/s3kor/issues/223).
//
// iamActions is every AWS API operation s3kor calls, with the IAM actions it can need, including those that only a
// flag or the bucket brings (a version ID, tags, an ACL, SSE-KMS). TestIAMActionsCoverCalls fails when the code calls
// an operation this table lacks, and TestIAMActionsInDocs when an action here is missing from the docs' IAM
// permissions section, or that section names one that isn't here. So a new SDK call fails the tests until it is
// added here, and its actions to the docs' table (which says which command and flag needs each).
var iamActions = map[string][]string{
	// s3kor's own calls.
	"AbortMultipartUpload":    {"s3:AbortMultipartUpload"},
	"CompleteMultipartUpload": {"s3:PutObject"},
	"CopyObject": {"s3:GetObject", "s3:GetObjectVersion", "s3:GetObjectTagging", "s3:PutObject", "s3:PutObjectAcl",
		"s3:PutObjectTagging", "kms:Decrypt", "kms:GenerateDataKey"},
	"CreateBucket":          {"s3:CreateBucket"},
	"CreateMultipartUpload": {"s3:PutObject", "s3:PutObjectAcl", "s3:PutObjectTagging", "kms:GenerateDataKey", "kms:Decrypt"},
	"DeleteBucket":          {"s3:DeleteBucket"},
	"DeleteObject":          {"s3:DeleteObject", "s3:DeleteObjectVersion"},
	"DeleteObjects":         {"s3:DeleteObject", "s3:DeleteObjectVersion"},
	"GetBucketLocation":     {"s3:GetBucketLocation"},
	"GetBucketVersioning":   {"s3:GetBucketVersioning"},
	"GetObject":             {"s3:GetObject", "s3:GetObjectVersion", "kms:Decrypt"},
	"GetObjectTagging":      {"s3:GetObjectTagging", "s3:GetObjectVersionTagging"},
	"HeadBucket":            {}, // unsigned, to find a bucket's Region (common.go): no permission
	// s3:ListBucket too: without it S3 answers a missing key with 403, not 404 (docs/permissions.md).
	"HeadObject":           {"s3:GetObject", "s3:GetObjectVersion", "s3:ListBucket"},
	"ListBuckets":          {"s3:ListAllMyBuckets"},
	"ListMultipartUploads": {"s3:ListBucketMultipartUploads"},
	"ListObjectVersions":   {"s3:ListBucketVersions"},
	"ListObjectsV2":        {"s3:ListBucket"},
	"ListParts":            {"s3:ListMultipartUploadParts"},
	"PutObject":            {"s3:PutObject", "s3:PutObjectAcl", "s3:PutObjectTagging", "kms:GenerateDataKey"},
	"RestoreObject":        {"s3:RestoreObject"},
	"UploadPart":           {"s3:PutObject"},
	"UploadPartCopy":       {"s3:GetObject", "s3:GetObjectVersion", "s3:PutObject", "kms:Decrypt", "kms:GenerateDataKey"},
	// The AWS Price List, for restore --estimate (internal/pricing).
	"GetProducts": {"pricing:GetProducts"},
}

// apiOperations is the names of t's API operations: its methods that take a context and an *…Input. t is a client
// type (whose methods' first parameter is the receiver) or an interface type (whose aren't).
func apiOperations(t reflect.Type) map[string]bool {
	in := 2 // the receiver, the context, the input
	if t.Kind() == reflect.Interface {
		in = 1
	}
	ops := map[string]bool{}
	for i := range t.NumMethod() {
		m := t.Method(i)
		if m.Type.NumIn() > in && strings.HasSuffix(m.Type.In(in).String(), "Input") {
			ops[m.Name] = true
		}
	}
	return ops
}

// waiterOperations is the operation each of the S3 waiters (s3.New…Waiter) polls with.
var waiterOperations = map[string]string{"BucketExists": "HeadBucket", "BucketNotExists": "HeadBucket",
	"ObjectExists": "HeadObject", "ObjectNotExists": "HeadObject"}

// calledOperations is the S3 and Price List operations s3kor's own (non-test) Go files name, by method
// (svc.HeadObject(…), or svc.HeadObject passed as a value) or through a paginator (s3.NewListObjectsV2Paginator) or a
// waiter (s3.NewObjectExistsWaiter), with the files that name each. The main package and internal/'s; not
// internal/stagingset or tools/, which are for the tests and the maintainer: their permissions aren't s3kor's.
// Presigning (s3.PresignClient's Presign…) is left out on purpose: making a URL needs no permission.
func calledOperations(t *testing.T, ops map[string]bool) map[string][]string {
	t.Helper()
	files, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	internal, err := filepath.Glob("internal/*/*.go")
	if err != nil {
		t.Fatal(err)
	}
	files = append(files, slices.DeleteFunc(internal, func(f string) bool {
		return filepath.Base(filepath.Dir(f)) == "stagingset"
	})...)
	paginator := regexp.MustCompile(`^New(\w+)Paginator$`)
	waiter := regexp.MustCompile(`^New(\w+)Waiter$`)
	called := map[string][]string{}
	fset := token.NewFileSet()
	for _, name := range files {
		if strings.HasSuffix(name, "_test.go") {
			continue
		}
		f, err := parser.ParseFile(fset, name, nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		ast.Inspect(f, func(n ast.Node) bool {
			sel, ok := n.(*ast.SelectorExpr)
			if !ok {
				return true
			}
			op := sel.Sel.Name
			if m := paginator.FindStringSubmatch(op); m != nil {
				op = m[1]
			}
			if m := waiter.FindStringSubmatch(op); m != nil {
				op = waiterOperations[m[1]]
				if op == "" {
					t.Errorf("%s: %s: add its operation to waiterOperations", name, sel.Sel.Name)
				}
			}
			if ops[op] && !slices.Contains(called[op], name) {
				called[op] = append(called[op], name)
			}
			return true
		})
	}
	return called
}

// Every S3 or Price List operation the code calls, and every one the transfer manager makes for it, has its IAM
// actions in iamActions; and every operation there is a real one (no typo, none renamed).
func TestIAMActionsCoverCalls(t *testing.T) {
	ops := apiOperations(reflect.TypeOf(&s3.Client{}))
	for op := range apiOperations(reflect.TypeOf(&pricing.Client{})) {
		ops[op] = true
	}
	called := calledOperations(t, ops)
	if len(called) < 10 {
		t.Fatalf("the source scan found only %v: it no longer sees the calls", called)
	}
	for op, files := range called {
		if _, ok := iamActions[op]; !ok {
			t.Errorf("%s (called in %s) isn't in iamActions: add its IAM actions there, and to the IAM "+
				"permissions table", op, strings.Join(files, ", "))
		}
	}
	// The transfer manager's calls for s3kor's uploads and downloads: no call in s3kor's code names them.
	tm := apiOperations(reflect.TypeOf((*transfermanager.S3APIClient)(nil)).Elem())
	if len(tm) < 5 {
		t.Fatalf("the transfer manager's client interface has only %v", tm)
	}
	for op := range tm {
		if _, ok := iamActions[op]; !ok {
			t.Errorf("%s, which the transfer manager can call, isn't in iamActions", op)
		}
	}
	for op := range iamActions {
		if !ops[op] {
			t.Errorf("iamActions has %s, which is no S3 or Price List operation", op)
		}
	}
}

// iamAction is an IAM action as docs/permissions.md writes it: s3:GetObject, kms:Decrypt, pricing:GetProducts. An ARN's s3::: and
// a wildcard's *Version don't match.
var iamAction = regexp.MustCompile(`\b(?:s3|kms|pricing):[A-Z][A-Za-z]*`)

// iamDocs is the page that has the IAM permissions.
const iamDocs = "docs/permissions.md"

// iamSection is iamDocs' "IAM permissions" section: from its heading to the next.
func iamSection(t *testing.T) string {
	t.Helper()
	b, err := os.ReadFile(iamDocs)
	if err != nil {
		t.Fatal(err)
	}
	// A Windows checkout may have CRLF line ends.
	_, rest, ok := strings.Cut(strings.ReplaceAll(string(b), "\r\n", "\n"), "\n## IAM permissions\n")
	if !ok {
		t.Fatalf(`%s has no "## IAM permissions" section`, iamDocs)
	}
	section, _, _ := strings.Cut(rest, "\n#")
	return section
}

// The docs' IAM permissions section names every IAM action iamActions has, and no other: an action the code needs is
// documented, and one the docs ask for is one the code can need.
func TestIAMActionsInDocs(t *testing.T) {
	section := iamSection(t)
	documented := map[string]bool{}
	for _, a := range iamAction.FindAllString(section, -1) {
		documented[a] = true
	}
	needed := map[string][]string{}
	for op, actions := range iamActions {
		for _, a := range actions {
			needed[a] = append(needed[a], op)
		}
	}
	for a, ops := range needed {
		if !documented[a] {
			slices.Sort(ops)
			t.Errorf("%s's IAM permissions don't mention %s, which %s can need", iamDocs, a, strings.Join(ops, ", "))
		}
	}
	for a := range documented {
		if _, ok := needed[a]; !ok {
			t.Errorf("%s's IAM permissions name %s, which no operation in iamActions needs", iamDocs, a)
		}
	}
}

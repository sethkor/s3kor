package main

import (
	"errors"

	"github.com/alecthomas/kingpin/v2"
)

// The commands, in the order --help lists them. kingpin lists commands in the order they are made, so they are all
// made here, together; each command's file adds its flags and arguments (in the order --help lists them) and registers
// its run function in commands from init. A new command adds its line here and everything else in its own file.
var (
	rm         = app.Command("rm", "remove")
	undelCmd   = app.Command("undelete", "Bring back deleted objects in a versioned bucket, by removing the delete markers on top of their newest version")
	ls         = app.Command("ls", "list")
	cp         = app.Command("cp", "copy")
	catCmd     = app.Command("cat", "Write an object to stdout, fetched in ranges of --part-size, several at once")
	syncOp     = app.Command("sync", "sync")
	compareCmd = app.Command("compare", "Report what differs between two locations, S3 or local, copying nothing: exit 0 if they match, 1 if they differ")
	mbCmd      = app.Command("mb", "Make a bucket, in --region (or the profile's region)")
	rbCmd      = app.Command("rb", "Remove a bucket. It must be empty, unless --force is given")
	duCmd      = app.Command("du", "Print the total size and number of the objects under a prefix")
	headCmd    = app.Command("head", "Print an object's metadata, size, ETag, checksums, storage class and tags as JSON")
	mvCmd      = app.Command("mv", "move: copy, then delete each source once its copy is checked, if the source hasn't changed since")
	presignCmd = app.Command("presign", "Print a presigned URL that downloads (GET) the object, or uploads it with --put")
	restoreCmd = app.Command("restore", "Ask S3 to restore archived objects (GLACIER, DEEP_ARCHIVE, Intelligent-Tiering archive tiers) so they can be read; it doesn't wait")
)

// command is how switchCommand runs a command: run does the work, and quiet is the command's -q flag (nil without
// one), for the reporter's output mode.
type command struct {
	run    func(sess *awsSession, rep reporter) error
	quiet  *bool
	noJSON bool // the command refuses --output=json (noJSON)
	silent bool // the command prints nothing but errors unless --output asks (cat, whose stdout is the object)
}

// commands is every command, by its FullCommand. Each command's file adds its own from init, with addCommand.
var commands = map[string]command{}

// addCommand registers the command made as clause.
func addCommand(clause *kingpin.CmdClause, c command) {
	commands[clause.FullCommand()] = c
}

// presignSigns refuses presign with --no-sign-request: a presigned URL is its signature, and the SDK can't sign one
// with no credentials.
func presignSigns(noSignRequest bool) error {
	if noSignRequest {
		return asSetupError(errors.New("presign signs the URL with your credentials, so it can't take --no-sign-request"))
	}
	return nil
}

# The README's Output demo (docs/output-demo.gif), recorded with vhs (https://github.com/charmbracelet/vhs):
#
#   vhs docs/output-demo.tape
#
# It needs s3kor on PATH and an S3 server with a bucket named demo: a local SeaweedFS (`weed mini -ip=127.0.0.1
# -ip.bind=127.0.0.1`, keys from AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY) with AWS_ENDPOINT_URL pointing at it.
# DEMO_DIR is a folder holding photos/2026/ (60 small files and four 600 MB ones, so the size bar moves).
# Its last step deletes s3://demo/photos (rm -r), so its shell exits at once unless AWS_ENDPOINT_URL is set: point it
# at the local server, not at a bucket named demo that the credentials reach on AWS.

Output docs/output-demo.gif
Set Shell "bash"
Set FontSize 15
Set Width 1100
Set Height 560
Set Padding 16
Set Framerate 15
Set TypingSpeed 35ms
Set Theme "Dracula"

Hide
Type `[ -n "$AWS_ENDPOINT_URL" ] || exit 1; export PS1='$ '; cd "$DEMO_DIR"; clear`
Enter
Sleep 500ms
Show

Type "# pretty: progress bars on a terminal (the default)"
Enter
Type "s3kor cp -r photos s3://demo/photos"
Enter
Wait@60s /\$$/
Sleep 2.5s

Type "# chatty: a line per object (-v)"
Enter
Type "s3kor cp -r -v s3://demo/photos restore"
Enter
Wait@60s /\$$/
Sleep 2.5s

Type "# summary: the default when stdout isn't a terminal"
Enter
Type "s3kor sync photos s3://demo/photos > sync.log; cat sync.log"
Enter
Wait@60s /\$$/
Sleep 2.5s

Type "# silent: nothing but errors (-q)"
Enter
Type "s3kor rm -r -q s3://demo/photos; echo exit $?"
Enter
Wait@60s /\$$/
Sleep 3s

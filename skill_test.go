package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/alecthomas/kingpin/v2"
)

// skillFile is the skill AI tools read to use s3kor (README, "Using s3kor with AI tools").
const skillFile = "skills/s3kor/SKILL.md"

// awsOnlyFlags are the aws s3 flags the skill says s3kor doesn't have.
var awsOnlyFlags = map[string]bool{
	"dryrun": true, "only-show-errors": true, "endpoint-url": true, "human-readable": true, "summarize": true,
}

func readSkill(t *testing.T) string {
	t.Helper()
	b, err := os.ReadFile(skillFile)
	if err != nil {
		t.Fatal(err)
	}
	return strings.ReplaceAll(string(b), "\r\n", "\n")
}

// skillCommands is every s3kor command line in the skill: its code spans and code block lines that start with s3kor.
func skillCommands(skill string) []string {
	span := regexp.MustCompile("`(s3kor [^`]+)`")
	var cmds []string
	fenced := false
	for _, line := range strings.Split(skill, "\n") {
		line = strings.TrimSpace(line)
		if strings.HasPrefix(line, "```") {
			fenced = !fenced
			continue
		}
		if fenced {
			if strings.HasPrefix(line, "s3kor ") {
				cmds = append(cmds, line)
			}
			continue
		}
		for _, m := range span.FindAllStringSubmatch(line, -1) {
			cmds = append(cmds, m[1])
		}
	}
	return cmds
}

// Every command line in the skill names a command that exists and only flags that command has. ParseContext goes no
// further: it doesn't check a flag's value (--tier bulk) or a missing argument, so those are for review.
func TestSkillCommandsParse(t *testing.T) {
	cmds := skillCommands(readSkill(t))
	if len(cmds) < 20 {
		t.Fatalf("found only %d s3kor commands in %s: %q", len(cmds), skillFile, cmds)
	}
	for _, cmd := range cmds {
		// The placeholder in "s3kor COMMAND --help", and --version, which only main adds (app.Version).
		if strings.Contains(cmd, "COMMAND") || cmd == "s3kor --version" {
			continue
		}
		// None of them has a space inside quotes, so splitting at spaces is enough.
		args := strings.Fields(strings.ReplaceAll(cmd, "'", ""))[1:]
		if _, err := app.ParseContext(args); err != nil {
			t.Errorf("%s: %q: %v", skillFile, cmd, err)
		}
	}
}

// Every long flag the skill names, in a command or on its own, is one of s3kor's, but for the aws s3 flags it says
// s3kor doesn't have, which mustn't be.
func TestSkillFlagsExist(t *testing.T) {
	_, _ = app.ParseContext(nil)             // kingpin adds --help on the first parse
	have := map[string]bool{"version": true} // only main adds it (app.Version)
	add := func(flags []*kingpin.FlagModel) {
		for _, f := range flags {
			have[f.Name] = true
			if f.IsBoolFlag() {
				have["no-"+f.Name] = true
			}
		}
	}
	model := app.Model()
	add(model.Flags)
	for _, c := range model.Commands {
		add(c.Flags)
	}
	named := map[string]bool{}
	for _, m := range regexp.MustCompile(`--([a-z][a-z0-9-]*)`).FindAllStringSubmatch(readSkill(t), -1) {
		named[m[1]] = true
	}
	for f := range named {
		if !have[f] && !awsOnlyFlags[f] {
			t.Errorf("%s names --%s, which s3kor doesn't have", skillFile, f)
		}
	}
	for f := range awsOnlyFlags {
		if have[f] {
			t.Errorf("s3kor has --%s now: %s says it doesn't", f, skillFile)
		}
		if !named[f] {
			t.Errorf("%s no longer names --%s: take it out of awsOnlyFlags", skillFile, f)
		}
	}
}

// The skill's header is what the Agent Skills format asks for (https://agentskills.io/specification), and the Claude
// Code marketplace file points at the skill's folder.
func TestSkillPackaging(t *testing.T) {
	header, _, ok := strings.Cut(strings.TrimPrefix(readSkill(t), "---\n"), "\n---\n")
	if !ok {
		t.Fatalf("%s has no header between --- lines", skillFile)
	}
	fields := map[string]string{}
	for _, line := range strings.Split(header, "\n") {
		k, v, ok := strings.Cut(line, ": ")
		if !ok || strings.Contains(v, ": ") {
			t.Errorf("header line %q isn't a plain KEY: VALUE", line)
		}
		fields[k] = v
	}
	if dir := filepath.Base(filepath.Dir(skillFile)); fields["name"] != dir {
		t.Errorf("the skill's name is %q, not its folder's, %q", fields["name"], dir)
	}
	if n := len(fields["description"]); n == 0 || n > 1024 {
		t.Errorf("the description is %d bytes, not 1 to 1024", n)
	}

	b, err := os.ReadFile(".claude-plugin/marketplace.json")
	if err != nil {
		t.Fatal(err)
	}
	var market struct {
		Plugins []struct{ Name, Source string }
	}
	if err := json.Unmarshal(b, &market); err != nil {
		t.Fatal(err)
	}
	if len(market.Plugins) != 1 || market.Plugins[0].Source != "./"+filepath.ToSlash(filepath.Dir(skillFile)) {
		t.Errorf("marketplace.json's plugins are %+v, not the skill's folder alone", market.Plugins)
	}
}

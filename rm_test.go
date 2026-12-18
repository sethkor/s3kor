package main

func init() {
	wantFlags["rm"] = append([]string{"quiet q false", "recursive r false", "all-versions  false", "multi-part  false", "concurrent c 30", "version-id  "}, selectFlagNames...)
}

package main

func init() {
	wantFlags["rm"] = []string{"quiet q false", "recursive r false", "all-versions  false", "multi-part  false", "concurrent c 30", "version-id  "}
}

package main

func init() {
	wantFlags["ls"] = append([]string{"all-versions  false", "concurrent c 30"}, selectFlagNames...)
}

package cli

import "fmt"

// bannerLMB spells "LMB" in block letters. Printed once, at REPL
// startup only — one-shot CLI commands never show it, so scripting
// against the CLI output stays unaffected.
var bannerLMB = []string{
	`  _      __  __ ____   `,
	` | |    |  \/  |  _ \  `,
	` | |    | \  / | |_) | `,
	` | |    | |\/| |  _ <  `,
	` | |____| |  | | |_) | `,
	` |______|_|  |_|____/  `,
}

// bannerPalette rotates a green -> amber -> indigo gradient down the
// banner, echoing this project's landing-page accent colors.
var bannerPalette = []func(string) string{green, green, yellow, yellow, blue, blue}

func printBanner() {
	for i, line := range bannerLMB {
		fmt.Println(bannerPalette[i%len(bannerPalette)](bold(line)))
	}
	fmt.Println()
}

package chain

// Mainnet is BSV's main network.
func Mainnet() *Params {
	return &Params{
		Name:      "main",
		Genesis:   mustHeader("0100000000000000000000000000000000000000000000000000000000000000000000003ba3edfd7a7b12b27ac72c3e67768f617fc81bc3888a51323a9fb8aa4b1e5e4a29ab5f49ffff001d1dac2b7c"),
		PowLimit:  0x1d00ffff,
		Retarget:  true,
		DAAHeight: 504031,
		// Height 940,000, as the chain this release was built against has
		// it; the work is that chain's cumulative work at the checkpoint.
		Checkpoint: &Checkpoint{Height: 940000, Hash: mustHash("000000000000000015ab789000b9ef7f8db9745b2dd2b7df0647acffe1dd63e7")},
		MinWork:    mustWork("016ba6fde9228b5481d0b5ee"),
	}
}

// Testnet is BSV's public test network.
func Testnet() *Params {
	return &Params{
		Name:             "test",
		Genesis:          mustHeader("0100000000000000000000000000000000000000000000000000000000000000000000003ba3edfd7a7b12b27ac72c3e67768f617fc81bc3888a51323a9fb8aa4b1e5e4adae5494dffff001d1aa4ae18"),
		PowLimit:         0x1d00ffff,
		Retarget:         true,
		DAAHeight:        1188697,
		MinDifficultyGap: 2 * spacing,
		Checkpoint:       &Checkpoint{Height: 1700000, Hash: mustHash("000000000004862daef0df15508b0a88efb75faa5be0c521409a29832e23d07c")},
		MinWork:          mustWork("015814b9c9e084535b47"),
	}
}

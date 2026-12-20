package chain

// Mainnet is BSV's main network.
func Mainnet() *Params {
	return &Params{
		Name:      "main",
		Genesis:   mustHeader("0100000000000000000000000000000000000000000000000000000000000000000000003ba3edfd7a7b12b27ac72c3e67768f617fc81bc3888a51323a9fb8aa4b1e5e4a29ab5f49ffff001d1dac2b7c"),
		PowLimit:  0x1d00ffff,
		Retarget:  true,
		DAAHeight: 504031,
		// Every 100,000th height, the first header of each of the two forks
		// BSV's chain came through (478,559 and 556,767: the heights where a
		// source that follows another chain gives a different header), and
		// height 940,000, as the chain this release was built against has
		// them. The work is that chain's cumulative work at the last.
		Checkpoints: []Checkpoint{
			{Height: 100000, Hash: mustHash("000000000003ba27aa200b1cecaad478d2b00432346c3f1f3986da1afd33e506")},
			{Height: 200000, Hash: mustHash("000000000000034a7dedef4a161fa058a2d67a173a90155f3a2fe6fc132e0ebf")},
			{Height: 300000, Hash: mustHash("000000000000000082ccf8f1557c5d40b21edabb18d2d691cfbf87118bac7254")},
			{Height: 400000, Hash: mustHash("000000000000000004ec466ce4732fe6f1ed1cddc2ed4b328fff5224276e3f6f")},
			{Height: 478559, Hash: mustHash("000000000000000000651ef99cb9fcbe0dadde1d424bd9f15ff20136191a5eec")},
			{Height: 500000, Hash: mustHash("000000000000000005e14d3f9fdfb70745308706615cfa9edca4f4558332b201")},
			{Height: 556767, Hash: mustHash("000000000000000001d956714215d96ffc00e0afda4cd0a96c96f8d802b1662b")},
			{Height: 600000, Hash: mustHash("00000000000000000866448ef293f900812d4af8e08cbe7ef62888eee9d29c4c")},
			{Height: 700000, Hash: mustHash("00000000000000000e155235fd83a8757c44c6299e63104fb12632368f3f0cc9")},
			{Height: 800000, Hash: mustHash("000000000000000000ad9056924410005d91b57f100bce345944e5caf56e8565")},
			{Height: 900000, Hash: mustHash("000000000000000002feb6a36e1b8bf81409d0252e285449e3d0ef2388c5506a")},
			{Height: 940000, Hash: mustHash("000000000000000015ab789000b9ef7f8db9745b2dd2b7df0647acffe1dd63e7")},
		},
		MinWork: mustWork("016ba6fde9228b5481d0b5ee"),
		Magic:   [4]byte{0xe3, 0xe1, 0xf3, 0xe8},
		Port:    8333,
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
		Checkpoints: []Checkpoint{
			{Height: 100000, Hash: mustHash("00000000009e2958c15ff9290d571bf9459e93b19765c6801ddeccadbb160a1e")},
			{Height: 200000, Hash: mustHash("0000000000287bffd321963ef05feab753ebe274e1d78b2fd4e2bfe9ad3aa6f2")},
			{Height: 300000, Hash: mustHash("000000000000226f7618566e70a2b5e020e29579b46743f05348427239bf41a1")},
			{Height: 400000, Hash: mustHash("000000000598cbbb1e79057b79eef828c495d4fc31050e6b179c57d07d00367c")},
			{Height: 500000, Hash: mustHash("000000000001a7c0aaa2630fbb2c0e476aafffc60f82177375b2aaa22209f606")},
			{Height: 600000, Hash: mustHash("000000000000624f06c69d3a9fe8d25e0a9030569128d63ad1b704bbb3059a16")},
			{Height: 700000, Hash: mustHash("000000000000406178b12a4dea3b27e13b3c4fe4510994fd667d7c1e6a3f4dc1")},
			{Height: 800000, Hash: mustHash("0000000000209b091d6519187be7c2ee205293f25f9f503f90027e25abf8b503")},
			{Height: 900000, Hash: mustHash("0000000000356f8d8924556e765b7a94aaebc6b5c8685dcfa2b1ee8b41acd89b")},
			{Height: 1000000, Hash: mustHash("0000000000478e259a3eda2fafbeeb0106626f946347955e99278fe6cc848414")},
			{Height: 1100000, Hash: mustHash("00000000001c2fb9880485b1f3d7b0ffa9fabdfd0cf16e29b122bb6275c73db0")},
			{Height: 1200000, Hash: mustHash("00000000d91bdbb5394bcf457c0f0b7a7e43eb978e2d881b6c2a4c2756abc558")},
			{Height: 1300000, Hash: mustHash("00000000000000f7569d4d0af19d8d0b59bb0b1a989caf0f552afb5c00d38fbf")},
			{Height: 1400000, Hash: mustHash("000000000000008f84faa5afa3e30bce81599108f932eabdf9ee3d39bb225e5b")},
			{Height: 1500000, Hash: mustHash("00000000000005a00d805e3555e53f18c6276cb5ddc90a3ceeaeaf03bb2fdbea")},
			{Height: 1600000, Hash: mustHash("000000000000133137efc60aab38163c0d032d651826ccbda90b169f3bcec6dd")},
			{Height: 1700000, Hash: mustHash("000000000004862daef0df15508b0a88efb75faa5be0c521409a29832e23d07c")},
		},
		MinWork: mustWork("015814b9c9e084535b47"),
		Magic:   [4]byte{0xf4, 0xe5, 0xf3, 0xf4},
		Port:    18333,
	}
}
